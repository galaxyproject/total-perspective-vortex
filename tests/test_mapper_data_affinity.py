import os
import unittest
import uuid

from galaxy import model

from tpv.commands.test import mock_galaxy
from tpv.core import helpers
from tpv.rules import gateway

GIGABYTE = 1024**3


def _app(create_model=False):
    job_conf = os.path.join(os.path.dirname(__file__), "fixtures/job_conf.yml")
    return mock_galaxy.App(job_conf=job_conf, create_model=create_model)


def _map_to_destination(inputs=(), tool="bwa", workflow_invocation_uuid=None, app=None, job_id=None):
    """Map a job whose ``inputs`` are (destination the producing job ran at, size in GB) pairs."""
    galaxy_app = app or _app()
    job = mock_galaxy.Job(id=job_id)
    for i, (produced_at, size) in enumerate(inputs):
        creating_job = mock_galaxy.Job(destination_id=produced_at) if produced_at else None
        dataset = mock_galaxy.Dataset(f"input{i}", file_size=size * GIGABYTE)
        job.add_input_dataset(mock_galaxy.DatasetAssociation(f"input{i}", dataset, creating_job=creating_job))
    tpv_config = os.path.join(os.path.dirname(__file__), "fixtures/mapping-data-affinity.yml")
    gateway.ACTIVE_DESTINATION_MAPPERS = {}
    user = mock_galaxy.User("ford", "prefect@vortex.org")
    return gateway.map_tool_to_destination(
        galaxy_app,
        job,
        mock_galaxy.Tool(tool),
        user,
        tpv_config_files=[tpv_config],
        workflow_invocation_uuid=workflow_invocation_uuid,
    ).id


class TestMapperDataAffinity(unittest.TestCase):
    """``helpers.rank_by_data_affinity`` as the rank function, with sites ``site_a`` and ``site_b``."""

    def test_job_without_a_preference_keeps_the_order_of_the_destinations(self):
        assert _map_to_destination() == "site_a_small"
        # An input that was uploaded has no producing job.
        assert _map_to_destination(inputs=[(None, 5)]) == "site_a_small"

    def test_job_runs_where_its_input_was_produced(self):
        # The producing job's destination is recorded under the name Galaxy knows it by.
        assert _map_to_destination(inputs=[("site_b_k8s", 1)]) == "site_b_k8s"

    def test_job_runs_where_most_of_its_input_was_produced(self):
        assert _map_to_destination(inputs=[("site_a_small", 2), ("site_b_k8s", 3)]) == "site_b_k8s"
        assert _map_to_destination(inputs=[("site_a_small", 2), ("site_b_k8s", 1), ("site_a_small", 2)]) == (
            "site_a_small"
        )

    def test_job_runs_at_the_site_of_a_destination_that_cannot_take_it(self):
        # site_a_large only takes jobs with 8 cores or more, and shares its site with site_a_small.
        assert _map_to_destination(inputs=[("site_b_k8s", 1), ("site_a_large", 2)]) == "site_a_small"

    def test_input_produced_at_no_site_counts_for_none(self):
        assert _map_to_destination(inputs=[("elsewhere", 9), ("site_b_k8s", 1)]) == "site_b_k8s"
        assert _map_to_destination(inputs=[("elsewhere", 9)]) == "site_a_small"
        # A destination that is not configured any more.
        assert _map_to_destination(inputs=[("retired", 9), ("site_b_k8s", 1)]) == "site_b_k8s"

    def test_scheduling_tags_outrank_where_the_input_was_produced(self):
        assert _map_to_destination(inputs=[("site_a_small", 9)], tool="prefers_fast_storage") == "site_b_fast"
        # Of the destinations of the site the input was produced at, the one whose tags match best.
        assert _map_to_destination(inputs=[("site_b_fast", 9)]) == "site_b_k8s"

    def test_jobs_of_a_workflow_invocation_prefer_the_same_destination(self):
        chosen = {
            invocation: _map_to_destination(workflow_invocation_uuid=invocation)
            for invocation in (f"invocation-{i}" for i in range(40))
        }
        # Invocations are spread over the sites and the destination at no site...
        assert set(chosen.values()) == {"site_a_small", "site_b_k8s", "elsewhere"}
        # ...and each has every job go the same way, whatever its inputs are, unless they were produced at a site.
        for invocation, destination in chosen.items():
            assert _map_to_destination(workflow_invocation_uuid=invocation) == destination
            assert _map_to_destination(inputs=[(None, 3)], workflow_invocation_uuid=invocation) == destination

    def test_where_the_input_was_produced_outranks_the_workflow_invocation(self):
        for invocation in (f"invocation-{i}" for i in range(10)):
            destination = _map_to_destination(inputs=[("site_b_k8s", 1)], workflow_invocation_uuid=invocation)
            assert destination == "site_b_k8s"


class TestMapperDataAffinityOfSubworkflows(unittest.TestCase):
    """With Galaxy's database, which knows the invocation a subworkflow invocation runs in."""

    def setUp(self):
        helpers._OUTERMOST_INVOCATION_IDS.clear()
        self.app = _app(create_model=True)
        self.session = self.app.model.context
        self.history = model.History()
        self.workflow = model.Workflow()
        self.step = model.WorkflowStep()
        self.step.order_index = 0
        self.workflow.steps = [self.step]
        self.session.add_all([self.history, self.workflow])
        self.session.flush()

    def _invocation(self, parent=None):
        invocation = model.WorkflowInvocation()
        invocation.uuid = uuid.uuid4()
        invocation.workflow = self.workflow
        invocation.history = self.history
        self.session.add(invocation)
        if parent is not None:
            association = model.WorkflowInvocationToSubworkflowInvocationAssociation()
            association.parent_workflow_invocation = parent
            association.subworkflow_invocation = invocation
            association.workflow_step = self.step
            self.session.add(association)
        self.session.flush()
        return invocation

    def _destination_of_a_job_of(self, invocation, mapped_over=False):
        """Map a job of a step of ``invocation``, as Galaxy does: with the uuid of that invocation."""
        job = model.Job()
        invocation_step = model.WorkflowInvocationStep()
        invocation_step.workflow_invocation = invocation
        invocation_step.workflow_step = self.step
        if mapped_over:
            group = model.ImplicitCollectionJobs()
            association = model.ImplicitCollectionJobsJobAssociation()
            association.order_index = 0
            association.job = job
            association.implicit_collection_jobs = group
            invocation_step.implicit_collection_jobs = group
        else:
            invocation_step.job = job
        self.session.add_all([job, invocation_step])
        self.session.flush()
        return _map_to_destination(workflow_invocation_uuid=invocation.uuid.hex, app=self.app, job_id=job.id)

    def test_jobs_of_a_subworkflow_prefer_the_destination_of_the_invocation_that_runs_it(self):
        chosen = set()
        for _ in range(20):
            invocation = self._invocation()
            subworkflow_invocation = self._invocation(parent=invocation)
            nested_invocation = self._invocation(parent=subworkflow_invocation)
            destination = self._destination_of_a_job_of(invocation)
            assert self._destination_of_a_job_of(subworkflow_invocation) == destination
            assert self._destination_of_a_job_of(subworkflow_invocation, mapped_over=True) == destination
            assert self._destination_of_a_job_of(nested_invocation) == destination
            chosen.add(destination)
        # Not because every invocation goes the same way.
        assert len(chosen) > 1

    def test_subworkflow_is_resolved_from_a_job_that_is_mapped_over_a_collection(self):
        # The first job seen of each subworkflow invocation is one of a mapped-over step.
        for _ in range(10):
            invocation = self._invocation()
            subworkflow_invocation = self._invocation(parent=invocation)
            destination = self._destination_of_a_job_of(subworkflow_invocation, mapped_over=True)
            assert self._destination_of_a_job_of(invocation) == destination

    def test_job_that_is_not_linked_to_a_step_falls_back_to_its_own_invocation(self):
        invocation = self._invocation()
        job = model.Job()
        self.session.add(job)
        self.session.flush()
        invocation_uuid = invocation.uuid.hex
        destination = _map_to_destination(workflow_invocation_uuid=invocation_uuid, app=self.app, job_id=job.id)
        # As a job mapped without a database is.
        assert _map_to_destination(workflow_invocation_uuid=invocation_uuid) == destination

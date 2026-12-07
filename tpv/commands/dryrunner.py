import functools
import os
import tempfile
from typing import cast

from galaxy.app_unittest_utils.galaxy_mock import MockApp
from galaxy.jobs import JobDestination
from galaxy.tool_util.parser import get_tool_source
from galaxy.tools import Tool as GalaxyTool
from galaxy.tools import create_tool_from_source
from galaxy.util import (
    Element,
    ElementTree,
    SubElement,
)

from tpv.core.explain import ExplainCollector
from tpv.core.resource_pool import InMemoryAllocationStore
from tpv.rules import gateway

from .test import mock_galaxy


@functools.cache
def _galaxy_tool_app_root() -> "tempfile.TemporaryDirectory[str]":
    # One directory for the life of the dry run, removed when it exits
    return tempfile.TemporaryDirectory(prefix="tpv-dry-run-")


def galaxy_tool(tool_id: str) -> GalaxyTool:
    """
    Build a Galaxy tool with the given id, so that rules can use any attribute of Galaxy's Tool, as they can when
    Galaxy maps a job. It is parsed from a minimal tool XML, so attributes that depend on a tool's XML or on how it
    was installed have the values Galaxy gives such a tool.
    """
    attributes = {"id": tool_id, "name": tool_id}
    guid = None
    if "/" in tool_id:
        # A Tool Shed guid ends with the tool's own id and its version
        guid = tool_id
        parts = tool_id.split("/")
        attributes["id"], attributes["version"] = parts[-2], parts[-1]
    tool_xml = Element("tool", attributes)
    SubElement(tool_xml, "command").text = "true"
    tool_source = get_tool_source(xml_tree=ElementTree(tool_xml))
    app = MockApp(root=_galaxy_tool_app_root().name)
    return cast(GalaxyTool, create_tool_from_source(app, tool_source, guid=guid))


class TPVDryRunner:

    def __init__(
        self,
        job_conf: str,
        tpv_confs: list[str] | None = None,
        user: mock_galaxy.User | None = None,
        tool: GalaxyTool | None = None,
        job: mock_galaxy.Job | None = None,
    ):
        self.galaxy_app = mock_galaxy.App(job_conf=job_conf, create_model=True)
        self.user = user
        self.tool = tool
        self.job = job
        if tpv_confs:
            self.tpv_config_files = tpv_confs
        else:
            tpv_config_list: list[str] = self.galaxy_app.job_config.get_destination("tpv_dispatcher").params[
                "tpv_config_files"
            ]
            self.tpv_config_files = self.resolve_relative_config_paths(tpv_config_list, job_conf)

    @staticmethod
    def resolve_relative_config_paths(config_files: list[str], job_conf: str) -> list[str]:
        """Resolve relative tpv_config_files paths relative to the job_conf's directory."""
        job_conf_dir = os.path.dirname(os.path.abspath(job_conf))
        resolved: list[str] = []
        for path in config_files:
            if not os.path.isabs(path) and "://" not in path:
                resolved.append(os.path.join(job_conf_dir, path))
            else:
                resolved.append(path)
        return resolved

    def run(self, explain: bool = False) -> tuple[JobDestination | None, ExplainCollector | None]:
        # A dry run must never read from or write to the deployment's resource pool accounting:
        # an admin checking a config change must not defer or admit real jobs, nor leave ledger
        # entries behind. Build the mapper with a private in-memory store and pre-seed the
        # gateway's registry so map_tool_to_destination uses it. (Deferral is a runtime question
        # about live usage; a dry run answers the config questions: which pools govern the job,
        # what budget applies, and whether the request is normal, oversize, or unschedulable.)
        gateway.ACTIVE_DESTINATION_MAPPERS = {
            "tpv_dispatcher": gateway.load_destination_mapper(
                self.tpv_config_files, resource_pool_store=InMemoryAllocationStore()
            )
        }
        collector = ExplainCollector() if explain else None
        try:
            destination = gateway.map_tool_to_destination(
                self.galaxy_app,  # type: ignore[arg-type]
                self.job,  # type: ignore[arg-type]
                self.tool,  # type: ignore[arg-type]
                self.user,  # type: ignore[arg-type]
                tpv_config_files=self.tpv_config_files,
                explain_collector=collector,
            )
        except Exception:
            if not explain:
                raise
            return None, collector
        return destination, collector

    @staticmethod
    def from_params(
        job_conf: str,
        user_email: str | None = None,
        tool_id: str | None = None,
        roles: list[str] | None = None,
        history_tags: list[str] | None = None,
        tpv_confs: list[str] | None = None,
        input_size: int | None = None,
        job_state: str | None = None,
    ) -> "TPVDryRunner":
        if user_email is not None:
            user = mock_galaxy.User(username="gargravarr", email=user_email)
        else:
            user = None

        if roles:
            if not user:
                user = mock_galaxy.User("gargravarr", "gargravarr@vortex.org")
            user.roles = [mock_galaxy.Role(role_name) for role_name in roles]

        tool = galaxy_tool(tool_id) if tool_id else None

        job = mock_galaxy.Job()
        if job_state is not None:
            job.state = job_state
        if input_size:
            dataset = mock_galaxy.DatasetAssociation(
                "test", mock_galaxy.Dataset("test.txt", file_size=input_size * 1024**3)
            )
            job.add_input_dataset(dataset)
        job.history = mock_galaxy.History()
        if history_tags:
            job.history.tags = [mock_galaxy.HistoryTag(tag_name) for tag_name in history_tags]
        return TPVDryRunner(job_conf=job_conf, tpv_confs=tpv_confs, user=user, tool=tool, job=job)

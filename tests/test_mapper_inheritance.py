import os
import unittest

from tpv.commands.test import mock_galaxy
from tpv.core.loader import (
    InvalidParentException,
    MissingRuleConditionException,
    TPVConfigLoader,
)
from tpv.rules import gateway


class TestMapperInheritance(unittest.TestCase):

    @staticmethod
    def _map_to_destination(
        tool,
        user,
        datasets,
        tpv_config_path=None,
        tpv_config_files=[],
        tpv_configs=None,
    ):
        galaxy_app = mock_galaxy.App(job_conf=os.path.join(os.path.dirname(__file__), "fixtures/job_conf.yml"))
        job = mock_galaxy.Job()
        for d in datasets:
            job.add_input_dataset(d)
        if not tpv_config_files:
            tpv_config = tpv_config_path or os.path.join(os.path.dirname(__file__), "fixtures/mapping-inheritance.yml")
            tpv_config_files = [tpv_config]
        gateway.ACTIVE_DESTINATION_MAPPERS = {}
        if tpv_configs:
            return gateway.map_tool_to_destination(galaxy_app, job, tool, user, tpv_configs=tpv_configs)
        else:
            return gateway.map_tool_to_destination(galaxy_app, job, tool, user, tpv_config_files=tpv_config_files)

    def test_map_inherit_twice(self):
        tool = mock_galaxy.Tool("trinity")
        user = mock_galaxy.User("gargravarr", "fairycake@vortex.org")
        datasets = [mock_galaxy.DatasetAssociation("test", mock_galaxy.Dataset("test.txt", file_size=5 * 1024**3))]

        destination = self._map_to_destination(tool, user, datasets)
        self.assertEqual(destination.id, "k8s_environment")
        self.assertEqual(
            [env["value"] for env in destination.env if env["name"] == "TEST_JOB_SLOTS"],
            ["4"],
        )
        self.assertEqual(destination.params["native_spec"], "--mem 16 --cores 4 --gpus 3")

    def test_map_inherit_thrice(self):
        tool = mock_galaxy.Tool("hisat")
        user = mock_galaxy.User("gargravarr", "fairycake@vortex.org")
        datasets = [mock_galaxy.DatasetAssociation("test", mock_galaxy.Dataset("test.txt", file_size=5 * 1024**3))]

        destination = self._map_to_destination(tool, user, datasets)
        self.assertEqual(destination.id, "local")
        self.assertEqual(
            [env["value"] for env in destination.env if env["name"] == "TEST_JOB_SLOTS"],
            ["4"],
        )
        self.assertEqual(destination.params["native_spec"], "--mem 16 --cores 4 --gpus 4")

    def test_map_inherit_invalid(self):
        tool = mock_galaxy.Tool("tophat")
        user = mock_galaxy.User("gargravarr", "fairycake@vortex.org")
        datasets = [mock_galaxy.DatasetAssociation("test", mock_galaxy.Dataset("test.txt", file_size=5 * 1024**3))]
        tpv_config_path = os.path.join(os.path.dirname(__file__), "fixtures/mapping-inheritance-invalid.yml")

        with self.assertRaises(InvalidParentException):
            self._map_to_destination(tool, user, datasets, tpv_config_path=tpv_config_path)

    def test_map_inherit_no_default(self):
        tool = mock_galaxy.Tool("hisat")
        user = mock_galaxy.User("gargravarr", "fairycake@vortex.org")
        datasets = [mock_galaxy.DatasetAssociation("test", mock_galaxy.Dataset("test.txt", file_size=5 * 1024**3))]
        tpv_config_path = os.path.join(os.path.dirname(__file__), "fixtures/mapping-inheritance-no-default.yml")

        destination = self._map_to_destination(tool, user, datasets, tpv_config_path=tpv_config_path)
        self.assertEqual(destination.id, "local")
        self.assertFalse([env["value"] for env in destination.env if env["name"] == "TEST_JOB_SLOTS"])
        self.assertEqual(destination.params["another_spec"], "--gpus 4")

    def test_map_inherit_no_default_no_tool_def(self):
        tool = mock_galaxy.Tool("some_random_tool")
        user = mock_galaxy.User("gargravarr", "fairycake@vortex.org")
        tpv_config_path = os.path.join(os.path.dirname(__file__), "fixtures/mapping-inheritance-no-default.yml")

        destination = self._map_to_destination(tool, user, datasets=[], tpv_config_path=tpv_config_path)
        self.assertEqual(destination.id, "local")

    # ref: https://github.com/galaxyproject/total-perspective-vortex/pull/68
    def test_map_with_default_tool_in_same_file(self):
        tool_id = "toolshed.g2.bx.psu.edu/repos/bgruening/bionano_scaffold/bionano_scaffold/1.23a"
        user = mock_galaxy.User("majikthise", "majikthise@vortex.org")
        tool = mock_galaxy.Tool(tool_id)
        tpv_config_files = [
            os.path.join(
                os.path.dirname(__file__),
                "fixtures/default_tool/scenario-shared-rules.yml",
            ),
            os.path.join(
                os.path.dirname(__file__),
                "fixtures/default_tool/scenario-local-config-default-tool.yml",
            ),
            os.path.join(
                os.path.dirname(__file__),
                "fixtures/default_tool/scenario-local-config-tools.yml",
            ),
            os.path.join(
                os.path.dirname(__file__),
                "fixtures/default_tool/scenario-local-config-destinations.yml",
            ),
        ]
        destination = self._map_to_destination(tool, user, datasets=[], tpv_config_files=tpv_config_files)
        self.assertEqual("--cores=8 --mem=250", destination.params.get("submit_native_specification"))

    # ref: https://github.com/galaxyproject/total-perspective-vortex/pull/68
    def test_map_with_default_rules_in_dedicated_file(self):
        tool_id = "toolshed.g2.bx.psu.edu/repos/bgruening/bionano_scaffold/bionano_scaffold/1.23a"
        user = mock_galaxy.User("majikthise", "majikthise@vortex.org")
        tool = mock_galaxy.Tool(tool_id)
        tpv_config_files = [
            os.path.join(
                os.path.dirname(__file__),
                "fixtures/default_tool/scenario-shared-rules.yml",
            ),
            os.path.join(
                os.path.dirname(__file__),
                "fixtures/default_tool/scenario-local-config-tools-with-default.yml",
            ),
            os.path.join(
                os.path.dirname(__file__),
                "fixtures/default_tool/scenario-local-config-destinations.yml",
            ),
        ]
        destination = self._map_to_destination(tool, user, datasets=[], tpv_config_files=tpv_config_files)
        self.assertEqual("--cores=8 --mem=250", destination.params.get("submit_native_specification"))

    def test_destination_inherits_runner_from_default(self):
        tool_id = "kraken2"
        user = mock_galaxy.User("benjy", "benjymouse@vortex.org")
        tool = mock_galaxy.Tool(tool_id)
        datasets = [mock_galaxy.DatasetAssociation("test", mock_galaxy.Dataset("test.txt", file_size=5 * 1024**3))]
        destination = self._map_to_destination(tool, user, datasets)
        self.assertEqual("destination_that_inherits_runner_from_default", destination.id)
        self.assertEqual("local", destination.runner)

    def test_general_destination_inheritance(self):
        tool_id = "kraken5"
        user = mock_galaxy.User("frankie", "frankiemouse@vortex.org")
        tool = mock_galaxy.Tool(tool_id)
        datasets = [mock_galaxy.DatasetAssociation("test", mock_galaxy.Dataset("test.txt", file_size=5 * 1024**3))]
        destination = self._map_to_destination(tool, user, datasets)
        self.assertEqual("destination_that_inherits_everything_from_k8s", destination.id)
        self.assertTrue("ABC" in [e.get("name") for e in destination.env])
        self.assertEqual("extra-args", destination.params.get("docker_extra"))
        self.assertEqual("k8s", destination.runner)

    def test_dest_inheritance_between_files(self):
        tool = mock_galaxy.Tool("some_random_tool")
        user = mock_galaxy.User("gargravarr", "fairycake@vortex.org")
        tpv_configs = [
            "https://raw.githubusercontent.com/galaxyproject/tpv-shared-database"
            "/d4b86a2f854ec93dcee295b621e8c4c539a935c4/tools.yml",
            {"destinations": {"local": {"inherits": "tpvdb_local"}}},
        ]

        destination = self._map_to_destination(tool, user, datasets=[], tpv_configs=tpv_configs)
        self.assertEqual(destination.id, "local")

    def _map_with_rule_inherit_if(self, tool_id, input_gb, later_configs=()):
        tool = mock_galaxy.Tool(tool_id)
        user = mock_galaxy.User("gargravarr", "fairycake@vortex.org")
        datasets = [
            mock_galaxy.DatasetAssociation("test", mock_galaxy.Dataset("test.txt", file_size=int(input_gb * 1024**3)))
        ]
        tpv_config = os.path.join(os.path.dirname(__file__), "fixtures/mapping-rule-inherit-if.yml")
        return self._map_to_destination(tool, user, datasets, tpv_configs=[tpv_config, *later_configs])

    def test_rule_without_if_uses_condition_of_rule_inherited_from_parent(self):
        # ref: https://github.com/galaxyproject/total-perspective-vortex/issues/159
        destination = self._map_with_rule_inherit_if("bwa", input_gb=5)
        self.assertEqual(destination.id, "pulsar-azure-gpu")
        self.assertEqual(destination.params["docker_set_user"], "1000")
        self.assertEqual(destination.params["docker_volumes"], "$job_directory:ro")

        destination = self._map_with_rule_inherit_if("hisat", input_gb=5)
        self.assertEqual(destination.id, "pulsar-azure-gpu")
        self.assertNotIn("docker_set_user", destination.params)
        self.assertNotIn("docker_volumes", destination.params)

    def test_rule_without_if_uses_condition_of_rule_inherited_from_default(self):
        destination = self._map_with_rule_inherit_if("bwa", input_gb=12)
        self.assertEqual(destination.params["native_spec"], "--cores 4 --mem 32")

        destination = self._map_with_rule_inherit_if("bwa", input_gb=5)
        self.assertEqual(destination.params["native_spec"], "--cores 1 --mem 4")

    def test_rule_without_if_uses_condition_of_rule_from_earlier_config_file(self):
        later_config = {"tools": {"hisat2": {"rules": [{"id": "small_input", "mem": 2}]}}}

        destination = self._map_with_rule_inherit_if("hisat2", input_gb=0.5, later_configs=[later_config])
        self.assertEqual(destination.params["native_spec"], "--cores 2 --mem 2")

        destination = self._map_with_rule_inherit_if("hisat2", input_gb=5, later_configs=[later_config])
        self.assertEqual(destination.params["native_spec"], "--cores 1 --mem 4")

    def test_rule_without_if_and_no_inherited_condition_is_rejected(self):
        tpv_config = os.path.join(os.path.dirname(__file__), "fixtures/linter/linter-rule-without-if.yml")

        with self.assertRaises(MissingRuleConditionException) as context:
            TPVConfigLoader.from_url_or_path(tpv_config)
        self.assertIn("small_input", str(context.exception))
        self.assertIn("bwa", str(context.exception))

    def test_rule_without_if_on_default_entity_is_rejected(self):
        # Tools with no rule of their own use the default entity's rules as they are
        tpv_config = {
            "global": {"default_inherits": "default"},
            "tools": {"default": {"abstract": True, "rules": [{"id": "large_input", "cores": 4}]}},
        }

        with self.assertRaises(MissingRuleConditionException) as context:
            TPVConfigLoader(tpv_config)
        self.assertIn("large_input", str(context.exception))

    def test_entity_inherit_none(self):
        tpv_config = os.path.join(os.path.dirname(__file__), "fixtures/mapping-rule-argument-based.yml")
        loader = TPVConfigLoader.from_url_or_path(tpv_config)

        # create a destination
        destination = loader.config.destinations["k8s_environment"]
        assert destination.inherit(None) == destination

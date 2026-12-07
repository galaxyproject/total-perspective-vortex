import os
import unittest
from typing import Any

from galaxy.jobs.runners.util.env import env_to_statement
from pydantic import ValidationError

from tpv.commands.test import mock_galaxy
from tpv.core.loader import TPVConfigLoader
from tpv.rules import gateway


def map_env_fields_tool() -> list[dict[str, Any]]:
    galaxy_app = mock_galaxy.App(job_conf=os.path.join(os.path.dirname(__file__), "fixtures/job_conf.yml"))
    job = mock_galaxy.Job()
    user = mock_galaxy.User("gargravarr", "fairycake@vortex.org")
    tool = mock_galaxy.Tool("env_fields_tool")
    tpv_config = os.path.join(os.path.dirname(__file__), "fixtures/mapping-env.yml")
    gateway.ACTIVE_DESTINATION_MAPPERS = {}
    destination = gateway.map_tool_to_destination(galaxy_app, job, tool, user, tpv_config_files=[tpv_config])
    return destination.env


def entry_named(env: list[dict[str, Any]], name: str) -> dict[str, Any]:
    return next(entry for entry in env if entry.get("name") == name)


class TestMapperEnv(unittest.TestCase):

    def test_raw_env_value_reaches_galaxy_unquoted(self):
        entry = entry_named(map_env_fields_tool(), "RAW_ENV")
        self.assertEqual(entry, {"name": "RAW_ENV", "value": "$(nproc --ignore=2)", "raw": True})
        self.assertEqual(env_to_statement(entry), "RAW_ENV=$(nproc --ignore=2); export RAW_ENV")

    def test_raw_given_as_string_is_read_as_boolean(self):
        entry = entry_named(map_env_fields_tool(), "QUOTED_ENV")
        self.assertIs(entry["raw"], False)
        self.assertEqual(env_to_statement(entry), 'QUOTED_ENV="a b"; export QUOTED_ENV')

    def test_numeric_env_value_is_converted_to_string(self):
        env = map_env_fields_tool()
        self.assertEqual(entry_named(env, "INT_ENV")["value"], "10")
        self.assertEqual(entry_named(env, "FLOAT_ENV")["value"], "0.5")

    def test_file_and_execute_env_entries_reach_galaxy(self):
        env = map_env_fields_tool()
        self.assertIn({"file": "/galaxy/tools/env.sh"}, env)
        self.assertIn({"execute": "module load java"}, env)

    def test_unknown_env_keys_are_not_passed_to_galaxy(self):
        entry = entry_named(map_env_fields_tool(), "UNKNOWN_KEY_ENV")
        self.assertEqual(entry, {"name": "UNKNOWN_KEY_ENV", "value": "kept"})

    def test_env_raw_that_is_not_a_boolean_is_rejected(self):
        with self.assertRaisesRegex(ValidationError, r"env\.0\.raw"):
            TPVConfigLoader({"tools": {"some_tool": {"env": [{"name": "X", "value": "v", "raw": "maybe"}]}}})

    def test_null_env_value_is_rejected(self):
        with self.assertRaisesRegex(ValidationError, r"env\.0\.value"):
            TPVConfigLoader({"tools": {"some_tool": {"env": [{"name": "X", "value": None}]}}})

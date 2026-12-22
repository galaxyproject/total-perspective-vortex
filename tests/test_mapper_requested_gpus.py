import math
import os
import unittest
from typing import Any

from tpv.commands.test import mock_galaxy
from tpv.core.mapper import REQUESTED_GPUS_VARIABLE, format_requested_gpus
from tpv.rules import gateway


def map_tool(tool_entity: dict[str, Any], destinations: dict[str, Any] | None = None):
    config = {
        "tools": {"gpu_tool": tool_entity},
        "destinations": destinations or {"local": {"runner": "local", "max_accepted_gpus": 4}},
    }
    galaxy_app = mock_galaxy.App(job_conf=os.path.join(os.path.dirname(__file__), "fixtures/job_conf.yml"))
    job = mock_galaxy.Job()
    user = mock_galaxy.User("gargravarr", "fairycake@vortex.org")
    gateway.ACTIVE_DESTINATION_MAPPERS = {}
    return gateway.map_tool_to_destination(galaxy_app, job, mock_galaxy.Tool("gpu_tool"), user, tpv_configs=[config])


def requested_gpus(destination) -> list[str]:
    return [entry["value"] for entry in destination.env if entry.get("name") == REQUESTED_GPUS_VARIABLE]


class TestRequestedGpusEnv(unittest.TestCase):

    def test_fractional_request(self):
        self.assertEqual(requested_gpus(map_tool({"gpus": 0.25})), ["0.25"])

    def test_whole_request_has_no_decimal_point(self):
        self.assertEqual(requested_gpus(map_tool({"gpus": 2.0})), ["2"])

    def test_zero_request(self):
        self.assertEqual(requested_gpus(map_tool({"gpus": 0})), ["0"])

    def test_no_request(self):
        self.assertEqual(requested_gpus(map_tool({"cores": 2})), [])

    def test_expression_is_evaluated(self):
        self.assertEqual(requested_gpus(map_tool({"gpus": "1 / 4"})), ["0.25"])

    def test_max_gpus_clamps_request(self):
        self.assertEqual(requested_gpus(map_tool({"gpus": 3, "max_gpus": 1})), ["1"])

    def test_destination_rule_changing_context_keeps_request(self):
        destinations = {
            "gpu_partition": {
                "runner": "local",
                "max_accepted_gpus": 1,
                "rules": [{"id": "medium", "if": "gpus <= 0.25", "context": {"partition": "gpu-medium"}}],
                "params": {"native_spec": "--partition={partition}"},
            }
        }
        destination = map_tool({"gpus": 0.25}, destinations)
        self.assertEqual(destination.params["native_spec"], "--partition=gpu-medium")
        self.assertEqual(requested_gpus(destination), ["0.25"])

    def test_destination_rule_overriding_gpus_sets_request(self):
        destinations = {
            "whole_gpu": {
                "runner": "local",
                "max_accepted_gpus": 1,
                "rules": [{"id": "whole", "if": "True", "gpus": 1}],
            }
        }
        self.assertEqual(requested_gpus(map_tool({"gpus": 0.25}, destinations)), ["1"])

    def test_explicit_entry_is_kept(self):
        destinations = {
            "whole_node": {
                "runner": "local",
                "max_accepted_gpus": 1,
                "env": {REQUESTED_GPUS_VARIABLE: "0"},
            }
        }
        self.assertEqual(requested_gpus(map_tool({"gpus": 0.5}, destinations)), ["0"])

    def test_min_gpus_clamps_request(self):
        self.assertEqual(requested_gpus(map_tool({"gpus": 0.1, "min_gpus": 0.25})), ["0.25"])

    def test_explicit_entry_on_tool_is_kept(self):
        tool = {"gpus": 0.5, "env": [{"name": REQUESTED_GPUS_VARIABLE, "value": "1"}]}
        self.assertEqual(requested_gpus(map_tool(tool)), ["1"])

    def test_request_precedes_other_env_entries(self):
        tool = {
            "gpus": 0.5,
            "env": [{"execute": "echo setup"}, {"name": "OTHER", "value": "x"}],
        }
        env = map_tool(tool).env
        self.assertEqual(env[0], {"name": REQUESTED_GPUS_VARIABLE, "value": "0.5"})
        self.assertIn({"execute": "echo setup"}, env)
        self.assertIn({"name": "OTHER", "value": "x"}, env)

    def test_invalid_request_is_omitted(self):
        with self.assertLogs("tpv.core.mapper", level="WARNING"):
            destination = map_tool({"gpus": "-1"})
        self.assertEqual(requested_gpus(destination), [])

    def test_request_follows_acceptance_filters(self):
        destinations = {
            "large_gpu": {"runner": "local", "min_accepted_gpus": 1, "max_accepted_gpus": 4},
            "small_gpu": {"runner": "local", "min_accepted_gpus": 0.1, "max_accepted_gpus": 0.5},
        }
        destination = map_tool({"gpus": 0.25}, destinations)
        self.assertEqual(destination.id, "small_gpu")
        self.assertEqual(requested_gpus(destination), ["0.25"])


class TestFormatRequestedGpus(unittest.TestCase):

    def test_valid_values(self):
        self.assertEqual(format_requested_gpus(0), "0")
        self.assertEqual(format_requested_gpus(1), "1")
        self.assertEqual(format_requested_gpus(0.5), "0.5")
        self.assertEqual(format_requested_gpus("0.25"), "0.25")
        self.assertEqual(format_requested_gpus(-0.0), "0")

    def test_invalid_values(self):
        for value in (None, -1, math.nan, math.inf, -math.inf, True, False, "lots", [1]):
            with self.subTest(value=value):
                self.assertIsNone(format_requested_gpus(value))

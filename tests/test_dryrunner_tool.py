import os
import unittest

from tpv.commands.dryrunner import TPVDryRunner

JOB_CONF = os.path.join(os.path.dirname(__file__), "fixtures/job_conf_dry_run.yml")


class TestDryRunTool(unittest.TestCase):
    @staticmethod
    def _tool(tool_id):
        return TPVDryRunner.from_params(job_conf=JOB_CONF, tool_id=tool_id).tool

    def test_toolshed_tool_id_is_parsed_like_galaxy_does(self):
        tool = self._tool("toolshed.g2.bx.psu.edu/repos/iuc/bwameth/bwameth/42")
        self.assertEqual(tool.id, "toolshed.g2.bx.psu.edu/repos/iuc/bwameth/bwameth/42")
        self.assertEqual(tool.old_id, "bwameth")
        self.assertEqual(tool.version, "42")

    def test_tool_id_with_special_characters_is_kept(self):
        for tool_id in ('quote"amp&angle<>', "ünïcode_🧬"):
            with self.subTest(tool_id=tool_id):
                self.assertEqual(self._tool(tool_id).id, tool_id)

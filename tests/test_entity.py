import os
import unittest

from galaxy.jobs import JobDestination

from tpv.commands.test import mock_galaxy
from tpv.core.entities import Destination, SchedulingTags, Tag, TagType, Tool
from tpv.core.loader import TPVConfigLoader
from tpv.rules import gateway


class TestEntity(unittest.TestCase):

    def test_rule_context_uses_local_copy_and_keeps_self_alias(self):
        loader = TPVConfigLoader(
            {
                "tools": {
                    "test": {
                        "cores": 1,
                        "params": {},
                        "rules": [
                            {
                                "if": "self is entity and entity.cores == 1",
                                "execute": "entity.params['local_change'] = 'preserved'",
                            },
                            {"if": True, "cores": 4},
                            {
                                "if": "self is entity and entity.cores == 4",
                                "execute": "entity.mem = 8",
                            },
                        ],
                    }
                }
            }
        )
        original = loader.config.tools["test"]
        context = {"entity": original, "self": original}
        evaluated = original.evaluate_rules(context)
        self.assertEqual(evaluated.cores, 4)
        self.assertEqual(evaluated.mem, 8)
        self.assertEqual(evaluated.params, {"local_change": "preserved"})
        self.assertEqual(original.cores, 1)
        self.assertIsNone(original.mem)
        self.assertEqual(original.params, {})
        self.assertIs(context["entity"], evaluated)
        self.assertIs(context["self"], evaluated)
        self.assertIsNot(evaluated, original)

    def test_rule_context_initialized_when_no_rules_match(self):
        for rules in ([], [{"if": False, "cores": 4}]):
            with self.subTest(rules=rules):
                loader = TPVConfigLoader({"tools": {"test": {"cores": 1, "rules": rules}}})
                original = loader.config.tools["test"]
                context = {}
                evaluated = original.evaluate_rules(context)
                self.assertIs(context["entity"], evaluated)
                self.assertIs(context["self"], evaluated)
                self.assertIsNot(evaluated, original)
                self.assertEqual(evaluated.cores, 1)

    @staticmethod
    def _map_to_destination(app, job, tool, user, referrer=None):
        tpv_config = os.path.join(os.path.dirname(__file__), "fixtures/mapping-rule-argument-based.yml")
        return gateway.map_tool_to_destination(
            app,
            job,
            tool,
            user,
            tpv_config_files=[tpv_config],
            referrer=referrer or JobDestination(id="tpv_dispatcher"),
        )

    # issue: https://github.com/galaxyproject/total-perspective-vortex/issues/53
    def test_all_entities_refer_to_same_loader(self):
        app = mock_galaxy.App(job_conf=os.path.join(os.path.dirname(__file__), "fixtures/job_conf.yml"))
        job = mock_galaxy.Job()

        tool = mock_galaxy.Tool("bwa")
        user = mock_galaxy.User("ford", "prefect@vortex.org")

        # just map something so the ACTIVE_DESTINATION_MAPPERS is populated
        self._map_to_destination(app, job, tool, user)

        # get the original loader
        original_evaluator = gateway.ACTIVE_DESTINATION_MAPPERS["tpv_dispatcher"].loader

        context = {"app": app, "job": job}
        # make sure we are still referring to the same loader after evaluation
        evaluated_entity = gateway.ACTIVE_DESTINATION_MAPPERS["tpv_dispatcher"].match_combine_evaluate_entities(
            context, tool, user
        )
        assert evaluated_entity.evaluator == original_evaluator
        for rule in evaluated_entity.rules:
            assert rule.evaluator == original_evaluator

    def test_each_referrer_has_unique_mapper(self):
        app = mock_galaxy.App(job_conf=os.path.join(os.path.dirname(__file__), "fixtures/job_conf.yml"))
        job = mock_galaxy.Job()

        tool = mock_galaxy.Tool("bwa")
        user = mock_galaxy.User("ford", "prefect@vortex.org")

        # just map something so the ACTIVE_DESTINATION_MAPPERS is populated
        self._map_to_destination(app, job, tool, user, referrer=JobDestination(id="tpv_dispatcher1"))
        self._map_to_destination(app, job, tool, user, referrer=JobDestination(id="tpv_dispatcher2"))

        # make sure loaders are unique
        assert (
            gateway.ACTIVE_DESTINATION_MAPPERS["tpv_dispatcher1"].loader
            != gateway.ACTIVE_DESTINATION_MAPPERS["tpv_dispatcher2"].loader
        )

    def test_destination_to_dict(self):
        tpv_config = os.path.join(os.path.dirname(__file__), "fixtures/mapping-rule-argument-based.yml")
        loader = TPVConfigLoader.from_url_or_path(tpv_config)

        # create a destination
        destination = loader.config.destinations["k8s_environment"]
        # serialize the destination
        serialized_destination = destination.model_dump()
        # deserialize the same destination
        deserialized_destination = Destination(evaluator=loader, **serialized_destination)
        # make sure the deserialized destination is the same as the original
        self.assertEqual(deserialized_destination, destination)

    def test_tool_to_dict(self):
        tpv_config = os.path.join(os.path.dirname(__file__), "fixtures/mapping-rule-argument-based.yml")
        loader = TPVConfigLoader.from_url_or_path(tpv_config)

        # create a tool
        tool = loader.config.tools["limbo"]
        # serialize the tool
        serialized_tool = tool.model_dump()
        # deserialize the same tool
        deserialized_tool = Tool(evaluator=loader, **serialized_tool)
        # make sure the deserialized tool is the same as the original
        self.assertEqual(deserialized_tool, tool)

    def test_tag_equivalence(self):
        tag1 = Tag(value="tag_value", tag_type=TagType.REQUIRE)
        tag2 = Tag(value="tag_value1", tag_type=TagType.REQUIRE)
        tag3 = Tag(value="tag_value1", tag_type=TagType.PREFER)
        same_as_tag1 = Tag(value="tag_value", tag_type=TagType.REQUIRE)

        self.assertEqual(tag1, tag1)
        self.assertEqual(tag1, same_as_tag1)
        self.assertNotEqual(tag1, tag2)
        self.assertNotEqual(tag1, tag3)
        self.assertNotEqual(tag1, "hello")

    def test_tag_filter(self):
        tpv_config = os.path.join(os.path.dirname(__file__), "fixtures/mapping-rule-argument-based.yml")
        loader = TPVConfigLoader.from_url_or_path(tpv_config)

        # create a destination
        destination = loader.config.destinations["k8s_environment"]

        # a non-existent tag should not be returned
        assert not list(destination.tpv_dest_tags.filter(tag_type=TagType.PREFER))

        # an existing tag should match
        tag = list(destination.tpv_dest_tags.filter(tag_type=TagType.REQUIRE))[0]
        assert tag.tag_type == TagType.REQUIRE
        assert tag.value == "pulsar"

        # tags should also be matchable by a list of tag types
        tag = list(destination.tpv_dest_tags.filter(tag_type=[TagType.ACCEPT, TagType.REQUIRE]))[0]
        assert tag.tag_type == TagType.REQUIRE
        assert tag.value == "pulsar"

        # tags should also be matchable by tag value
        tag = list(destination.tpv_dest_tags.filter(tag_value="pulsar"))[0]
        assert tag.tag_type == TagType.REQUIRE
        assert tag.value == "pulsar"

        # tags should also be matchable by both tag type and tag value
        tag = list(destination.tpv_dest_tags.filter(tag_type=[TagType.REQUIRE], tag_value="pulsar"))[0]
        assert tag.tag_type == TagType.REQUIRE
        assert tag.value == "pulsar"

        # tag should not match if either tag_type or tag_value mismatches
        assert not list(destination.tpv_dest_tags.filter(tag_type=[TagType.ACCEPT], tag_value="pulsar"))

    def test_tag_filter_with_scalar_accept_tag_type(self):
        tags = SchedulingTags(require=["req"], accept=["acc"])

        matched = list(tags.filter(tag_type=TagType.ACCEPT))

        assert len(matched) == 1
        assert matched[0].tag_type == TagType.ACCEPT
        assert matched[0].value == "acc"

    def test_tag_filter_with_empty_string_tag_value(self):
        tags = SchedulingTags(accept=["", "acc"])

        matched = list(tags.filter(tag_value=""))

        assert len(matched) == 1
        assert matched[0].tag_type == TagType.ACCEPT
        assert matched[0].value == ""

    def test_scheduling_score_explicit_accept_outscores_implicit_default_reject(self):
        entity_tags = SchedulingTags(accept=["tool_type_expression"])
        local_tags = SchedulingTags(reject=["tool_type_user_defined"])
        expression_tags = SchedulingTags(accept=["tool_type_expression"], reject=["tool_type_user_defined"])

        assert expression_tags.score(entity_tags) > local_tags.score(entity_tags)

    def test_scheduling_score_prefer_is_weighted_higher_than_accept(self):
        entity_tags = SchedulingTags(accept=["x"])
        accept_tags = SchedulingTags(accept=["x"])
        prefer_tags = SchedulingTags(prefer=["x"])

        assert prefer_tags.score(entity_tags) > accept_tags.score(entity_tags)

    def test_scheduling_score_symmetric_empty_tags(self):
        assert SchedulingTags().score(SchedulingTags()) == 0

    def test_scheduling_score_penalizes_entity_tags_missing_from_dest(self):
        dest_tags = SchedulingTags()
        entity_tags = SchedulingTags(prefer=["x"])

        assert dest_tags.score(entity_tags) < 0

    def test_scheduling_score_mutual_coverage_beats_partial(self):
        entity_tags = SchedulingTags(prefer=["gpu", "fast"])
        full_dest = SchedulingTags(prefer=["gpu", "fast"])
        partial_dest = SchedulingTags(prefer=["gpu"])

        assert full_dest.score(entity_tags) > partial_dest.score(entity_tags)

    def test_scheduling_score_require_equals_accept_weight(self):
        entity_tags = SchedulingTags(accept=["x"])
        dest_require = SchedulingTags(require=["x"])
        dest_accept = SchedulingTags(accept=["x"])

        assert dest_require.score(entity_tags) == dest_accept.score(entity_tags)

    def test_scheduling_score_symmetric_require_treatment(self):
        # entity require + dest accept should score same as dest require + entity accept
        assert SchedulingTags(accept=["x"]).score(SchedulingTags(require=["x"])) == SchedulingTags(require=["x"]).score(
            SchedulingTags(accept=["x"])
        )

    def test_scheduling_score_prefer_differentiates_over_require(self):
        entity_tags = SchedulingTags(accept=["x"])
        dest_prefer = SchedulingTags(prefer=["x"])
        dest_require = SchedulingTags(require=["x"])

        assert dest_prefer.score(entity_tags) > dest_require.score(entity_tags)

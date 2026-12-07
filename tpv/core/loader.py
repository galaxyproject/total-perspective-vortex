from __future__ import annotations

import ast
import functools
import logging
from collections.abc import Callable
from types import CodeType
from typing import Any, TypeVar, cast

from . import helpers, util
from .entities import Entity, EntityWithRules, GlobalConfig, TPVConfig
from .evaluator import TPVCodeEvaluator

log = logging.getLogger(__name__)


EntityType = TypeVar("EntityType", bound=Entity)

# The entity maps in a TPVConfig
ENTITY_FIELDS = ("tools", "users", "roles", "destinations", "pools")


class InvalidParentException(Exception):
    pass


class MissingRuleConditionException(Exception):
    pass


class TPVConfigLoader(TPVCodeEvaluator):

    def __init__(self, tpv_config: dict[Any, Any], parent: TPVConfigLoader | None = None):
        self._cached_compile_code_block: Callable[[str, bool, bool], tuple[CodeType, CodeType | None]] = (
            functools.lru_cache(maxsize=None)(self.__compile_code_block)
        )
        tpv_config["evaluator"] = self
        self.config = TPVConfig.model_validate(tpv_config)
        # Every definition of each entity, one per config file that defines it, earliest first and before
        # inheritance is applied. Inheritance is always resolved from these, never from entities that are
        # already resolved, because inheriting again from a resolved entity can reorder its rules.
        self.definitions: dict[str, dict[str, list[Entity]]] = {
            field: {key: [entity] for key, entity in getattr(self.config, field).items()} for field in ENTITY_FIELDS
        }
        if parent:
            self.merge_config(parent)
        self.process_entities(self.config)
        self.check_rule_conditions()

    def compile_code_block(
        self, code: str, as_f_string: bool = False, exec_only: bool = False
    ) -> tuple[CodeType, CodeType | None]:
        return self._cached_compile_code_block(code, as_f_string, exec_only)

    def __compile_code_block(
        self, code: str, as_f_string: bool = False, exec_only: bool = False
    ) -> tuple[CodeType, CodeType | None]:
        if as_f_string:
            code_str = "f'''" + str(code) + "'''"
        else:
            code_str = str(code)
        block = ast.parse(code_str, mode="exec")
        if exec_only:
            return compile(block, "<string>", mode="exec"), None
        else:
            # assumes last node is an expression
            last_stmt = block.body.pop()
            assert isinstance(last_stmt, ast.Expr)
            last = ast.Expression(last_stmt.value)
            return compile(block, "<string>", mode="exec"), compile(last, "<string>", mode="eval")

    # https://stackoverflow.com/a/39381428
    def eval_code_block(
        self,
        code: str,
        context: dict[str, Any],
        as_f_string: bool = False,
        exec_only: bool = False,
    ) -> Any:
        exec_block, eval_block = self.compile_code_block(code, as_f_string=as_f_string, exec_only=exec_only)
        locals = dict(globals())
        locals.update(context)
        locals.update(
            {
                "helpers": helpers,
                # Don't unnecessarily compute input_size unless it's referred to
                "input_size": (helpers.input_size(context["job"]) if "input_size" in str(code) else 0),
            }
        )
        exec(exec_block, locals)
        if eval_block:
            return eval(eval_block, locals)
        else:
            return None

    @staticmethod
    def resolve_inheritance(definitions: dict[str, list[EntityType]]) -> dict[str, EntityType]:
        """
        Resolve each entity once from all of its definitions. Each definition is combined with the entity it
        `inherits`, and a later config file's definition overrides an earlier one's, so an entity's own values
        come first, then those of its parents, then those from earlier config files.
        """
        resolved: dict[str, EntityType] = {}

        def with_parent(definition: EntityType, visited: set[str]) -> EntityType:
            # do not process default inheritance here, only at runtime, as multiple can cause default inheritance
            # to override later matches.
            if not definition.inherits:
                return definition
            if definition.inherits in visited:
                raise InvalidParentException(f"Cycle detected in inheritance chain for entity: {definition.id}")
            if definition.inherits not in definitions:
                raise InvalidParentException(
                    f"The specified parent: {definition.inherits} for entity: {definition.id} does not exist"
                )
            return definition.inherit(resolve(definition.inherits, visited | {definition.inherits}))

        def resolve(key: str, visited: set[str]) -> EntityType:
            if key not in resolved:
                earliest, *later = definitions[key]
                entity = with_parent(earliest, visited)
                for definition in later:
                    entity = with_parent(definition, visited).inherit(entity)
                resolved[key] = entity
            return resolved[key]

        return {key: resolve(key, set()) for key in definitions}

    def process_entities(self, tpv_config: TPVConfig) -> None:
        for field in ENTITY_FIELDS:
            definitions = self.definitions[field]
            # An entity added to the config after it was loaded has no recorded definitions yet
            for key, entity in getattr(tpv_config, field).items():
                definitions.setdefault(key, [entity])
            setattr(tpv_config, field, self.resolve_inheritance(definitions))

    def check_rule_conditions(self) -> None:
        """
        A rule can leave out `if` to keep the condition of the inherited rule with the same id. Explicit inheritance
        is already resolved here, but the default entity is only inherited at runtime, so look up its rules directly.
        """
        default_id = self.config.global_config.default_inherits
        for field in ENTITY_FIELDS:
            entities: dict[str, EntityWithRules] = getattr(self.config, field)
            default = entities.get(default_id) if default_id else None
            default_rules = default.rules if default else {}
            for entity in entities.values():
                for rule in entity.rules.values():
                    inherited = default_rules.get(rule.id)
                    if rule.if_condition is None and (inherited is None or inherited.if_condition is None):
                        raise MissingRuleConditionException(
                            f"Rule '{rule.id}' of {field[:-1]} '{entity.id}' has no 'if' condition, and inherits no"
                            " rule with the same id that has one"
                        )

    def inherit_globals(self, parent_globals: GlobalConfig) -> None:
        if parent_globals:
            self.config.global_config.default_inherits = (
                self.config.global_config.default_inherits or parent_globals.default_inherits
            )
            merged_context = dict(parent_globals.context or {})
            merged_context.update(self.config.global_config.context)
            self.config.global_config.context = merged_context
            self.config.global_config.resource_pool_store = (
                self.config.global_config.resource_pool_store or parent_globals.resource_pool_store
            )

    def merge_config(self, parent: TPVConfigLoader) -> None:
        self.inherit_globals(parent.config.global_config)
        for field in ENTITY_FIELDS:
            merged = dict(parent.definitions[field])
            for key, definitions in self.definitions[field].items():
                # An entity this config redefines moves last, preserving "last config wins" when dict order matters
                merged[key] = merged.pop(key, []) + definitions
            self.definitions[field] = merged

    @staticmethod
    def from_url_or_path(url_or_path: str, parent: TPVConfigLoader | None = None) -> TPVConfigLoader:
        tpv_config = util.load_yaml_from_url_or_path(url_or_path)
        try:
            return TPVConfigLoader(tpv_config, parent=parent)
        except Exception as e:
            log.exception(f"Error loading TPV config: {url_or_path}")
            raise e

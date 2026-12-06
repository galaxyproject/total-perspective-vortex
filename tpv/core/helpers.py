try:
    from galaxy.tool_util.version import parse_version
except ImportError:
    # Fallback to an older `packaging` version when Galaxy < 23.1.
    # If Galaxy is < 23.1 you need to have `packaging` in <= 21.3
    from packaging.version import parse as parse_version

import hashlib
import logging
import operator
import random
import re
import threading
from collections.abc import Callable, Iterable, Mapping
from functools import reduce
from typing import TYPE_CHECKING, Any, TypeVar

T = TypeVar("T")
WeightedT = TypeVar("WeightedT", bound=Mapping[str, Any])

from cachetools import LRUCache
from galaxy import model
from galaxy.app import UniverseApplication
from galaxy.model import Dataset, HistoryDatasetAssociation, Job, JobToInputDatasetAssociation
from galaxy.model import User as GalaxyUser
from galaxy.tools import Tool as GalaxyTool
from sqlalchemy import select

from tpv.core.entities import Destination, Entity
from tpv.core.resource_requirements import TPVResourceFieldName, extract_resource_requirements_from_tool

if TYPE_CHECKING:
    # tpv.core.mapper imports tpv.core.loader, which imports this module.
    from tpv.core.mapper import EntityToDestinationMapper

log = logging.getLogger(__name__)

# Bytes per GiB; retain the historical name for existing TPV rules.
GIGABYTES = 1024.0**3

# Datatype extension suffixes that indicate a compressed dataset, e.g. `fastqsanger.gz`
COMPRESSED_EXTENSION_SUFFIXES = (".gz", ".bz2")

# Default multiplier applied to compressed input sizes to approximate their decompressed size
DEFAULT_COMPRESSION_FACTOR = 3.4


def get_dataset_size(dataset: Dataset) -> float:
    # calculate_size would mark file_size column as dirty
    # and may have unintended consequences
    return float(dataset.get_size(nice_size=False, calculate_size=False))


def sum_total(prev: float, current: float) -> float:
    return prev + current


def calculate_dataset_total(
    datasets: list[JobToInputDatasetAssociation] | None,
) -> float:
    if datasets:
        unique_datasets = {
            inp_ds.dataset.dataset.id: inp_ds.dataset.dataset
            for inp_ds in datasets
            if inp_ds.dataset and inp_ds.dataset.dataset
        }
        return reduce(sum_total, map(get_dataset_size, unique_datasets.values()), 0.0)
    else:
        return 0.0


def input_size(job: Job) -> float:
    return calculate_dataset_total(job.input_datasets) / GIGABYTES


def __unique_input_datasets(
    datasets: list[JobToInputDatasetAssociation] | None,
) -> dict[int, HistoryDatasetAssociation]:
    # Galaxy records a `multiple="true"` data param under both `name` and `name1`, so the same
    # dataset can be associated with a job more than once. Key on the underlying dataset to
    # count each file only once, preserving the order the inputs were recorded in.
    unique_datasets: dict[int, HistoryDatasetAssociation] = {}
    for inp_ds in datasets or []:
        if inp_ds.dataset and inp_ds.dataset.dataset:
            unique_datasets.setdefault(inp_ds.dataset.dataset.id, inp_ds.dataset)
    return unique_datasets


def get_input_datasets(job: Job, param_name: str | None = None) -> list[HistoryDatasetAssociation]:
    """
    Return a job's input datasets, optionally restricted to a single tool parameter.

    Galaxy flattens data params into `job.input_datasets` by name: a single data param is
    recorded as `name`, a `multiple="true"` data param as `name`, `name1`..`nameN` (where
    `name` is an alias for `name1`), and a collection param as `name1`..`nameN`, one entry per
    dataset in the collection. Matching all of those, then deduplicating, yields each dataset
    of the parameter exactly once regardless of how it was supplied.

    Note that `param_name` is the fully prefixed parameter name, so a data param nested in a
    conditional is addressed as e.g. `cond|input`.
    """
    datasets = job.input_datasets
    if param_name is not None:
        pattern = re.compile(rf"^{re.escape(param_name)}\d*$")
        datasets = [inp_ds for inp_ds in datasets or [] if pattern.match(inp_ds.name or "")]
    return list(__unique_input_datasets(datasets).values())


def get_input_dataset(job: Job, param_name: str) -> HistoryDatasetAssociation | None:
    """
    Return the first input dataset recorded for a tool parameter, or None if the parameter has
    no input dataset (an unset optional param, for example).
    """
    datasets = get_input_datasets(job, param_name)
    return datasets[0] if datasets else None


def get_input_size(
    job: Job,
    param_name: str | None = None,
    estimate_uncompressed_size: bool = True,
    compression_factor: float = DEFAULT_COMPRESSION_FACTOR,
) -> float:
    """
    Return the total size in gibibytes of a job's input datasets.

    If `param_name` is given, only the datasets recorded for that tool parameter are totalled,
    otherwise all of the job's input datasets are. Compressed inputs are multiplied by
    `compression_factor` to estimate their uncompressed size, unless
    `estimate_uncompressed_size` is False.
    """
    total = 0.0
    for dataset in get_input_datasets(job, param_name):
        # get_input_datasets already drops associations without a dataset; this narrows the
        # Optional type for mypy and cannot run.
        if not dataset.dataset:  # pragma: no cover
            continue
        multiplier = 1.0
        if estimate_uncompressed_size and (dataset.extension or "").endswith(COMPRESSED_EXTENSION_SUFFIXES):
            multiplier = compression_factor
        total += get_dataset_size(dataset.dataset) * multiplier
    return total / GIGABYTES


def _weighted_draw(items: list[T], weights: list[float], k: int) -> list[T]:
    """Draw *k* items from *items*, biased by *weights*.

    Negative weights are clamped to zero. If no weight deviates from the default
    of 1, or every weight is zero, the draw is unweighted so a fully drained pool
    still resolves instead of raising.
    """
    weights = [max(w, 0) for w in weights]
    if any(w != 1 for w in weights) and any(w > 0 for w in weights):
        return random.choices(items, weights=weights, k=k)
    return random.sample(items, k=k)


def weighted_random_sampling(destinations: list[Destination]) -> list[Destination]:
    if not destinations:
        return []
    weights = [(d.params or {}).get("weight", 1) for d in destinations]
    return _weighted_draw(destinations, weights, k=len(destinations))


# The id of the outermost workflow invocation, by the uuid of an invocation it runs. It never changes.
_OUTERMOST_INVOCATION_IDS: LRUCache[str, int] = LRUCache(maxsize=10000)
_OUTERMOST_INVOCATION_IDS_LOCK = threading.Lock()
# Deeper nesting than this is taken to be a cycle in the database.
_MAX_SUBWORKFLOW_DEPTH = 100


def _outermost_workflow_invocation_key(app: UniverseApplication, job: Job, workflow_invocation_uuid: str) -> str:
    """Name the workflow invocation the user started, for a job of it or of one of its subworkflows.

    ``workflow_invocation_uuid`` is the invocation the job's step belongs to, which for a step
    of a subworkflow is the subworkflow's invocation. It is what names the invocation if the
    database cannot say more: in a dry run, or for a job that is not linked to a step.
    """
    if not hasattr(app, "model"):
        return workflow_invocation_uuid
    with _OUTERMOST_INVOCATION_IDS_LOCK:
        invocation_id = _OUTERMOST_INVOCATION_IDS.get(workflow_invocation_uuid)
    if invocation_id is None:
        session = app.model.context
        step = model.WorkflowInvocationStep
        invocation_id = session.scalar(select(step.workflow_invocation_id).where(step.job_id == job.id).limit(1))
        if invocation_id is None:
            # A step that is mapped over a collection is linked to its jobs as a group.
            group = model.ImplicitCollectionJobsJobAssociation
            invocation_id = session.scalar(
                select(step.workflow_invocation_id)
                .join(group, group.implicit_collection_jobs_id == step.implicit_collection_jobs_id)
                .where(group.job_id == job.id)
                .limit(1)
            )
        if invocation_id is None:
            return workflow_invocation_uuid
        parent = model.WorkflowInvocationToSubworkflowInvocationAssociation
        for _ in range(_MAX_SUBWORKFLOW_DEPTH):
            parent_id = session.scalar(
                select(parent.workflow_invocation_id).where(parent.subworkflow_invocation_id == invocation_id).limit(1)
            )
            if parent_id is None:
                break
            invocation_id = parent_id
        with _OUTERMOST_INVOCATION_IDS_LOCK:
            _OUTERMOST_INVOCATION_IDS[workflow_invocation_uuid] = invocation_id
    return f"workflow_invocation:{invocation_id}"


def _destination_site(destination: Destination, site_tags: Iterable[str]) -> str | None:
    """The first of ``site_tags`` that ``destination`` carries, as a ``tags`` or a scheduling tag."""
    dest_tags = destination.tpv_dest_tags
    tags = {
        *(destination.handler_tags or []),
        *(dest_tags.require or []),
        *(dest_tags.prefer or []),
        *(dest_tags.accept or []),
    }
    return next((tag for tag in site_tags if tag in tags), None)


def rank_by_data_affinity(
    app: UniverseApplication,
    destinations: list[Destination],
    entity: Entity,
    job: Job,
    mapper: "EntityToDestinationMapper",
    site_tags: Iterable[str],
    workflow_invocation_uuid: str | None = None,
    max_inputs: int = 100,
) -> list[Destination]:
    """Rank destinations so that a job runs where its inputs were produced.

    For sites that keep the data their jobs produce, such as a Pulsar server with a dataset
    cache, where a job that reads that data needs no transfer. A site is the set of
    destinations that carry one of ``site_tags``.

    Destinations are sorted by, in this order:

    1. how well their scheduling tags match the job, as the default rank function does,
    2. the size of the job's inputs that were produced by a job at their site,
    3. for a job of a workflow invocation, a hash of the invocation and the site, so that
       the jobs of one invocation prefer the same site before any of them has produced data.
       The jobs of its subworkflows count as jobs of the invocation the user started.

    Destinations that are equal in all three keep the order they were passed in, so the
    result of another rank function can be passed in to decide the rest.

    Only the ``max_inputs`` largest inputs are looked at. An input counts for no site if the
    job that produced it ran at a destination that is not in the configuration under that
    name any more, or whose name is a template.
    """
    site_tags = list(site_tags)
    site_by_destination_name: dict[str, str] = {}
    for destination in mapper.get_destinations():
        site = _destination_site(destination, site_tags)
        if site is not None:
            site_by_destination_name[destination.id] = site
            site_by_destination_name[destination.dest_name or destination.id] = site

    input_bytes_by_site: dict[str, float] = {}
    inputs = [(get_dataset_size(hda.dataset), hda) for hda in get_input_datasets(job) if hda.dataset]
    inputs.sort(key=lambda sized: sized[0], reverse=True)
    for size, hda in inputs[:max_inputs]:
        creating_job = hda.creating_job
        site = site_by_destination_name.get(creating_job.destination_id or "") if creating_job else None
        if site is not None:
            input_bytes_by_site[site] = input_bytes_by_site.get(site, 0.0) + size

    invocation = None
    if workflow_invocation_uuid:
        invocation = _outermost_workflow_invocation_key(app, job, workflow_invocation_uuid)

    def sort_key(destination: Destination) -> tuple[int, float, str]:
        site = _destination_site(destination, site_tags)
        invocation_hash = ""
        if invocation:
            # A destination that is at no site is ordered for the invocation on its own.
            invocation_hash = hashlib.sha256(f"{invocation}:{site or destination.id}".encode()).hexdigest()
        return (-destination.score(entity), -input_bytes_by_site.get(site or "", 0.0), invocation_hash)

    return sorted(destinations, key=sort_key)


def weighted_choice(items: list[WeightedT]) -> WeightedT:
    """Select one item from *items*, biased by each item's optional ``weight``.

    Returns the item itself, mirroring ``random.choice``. Subscript it for the
    field you need, e.g. ``weighted_choice(jwd_pool)["value"]``.

    Raises:
        ValueError: If *items* is empty.
    """
    if not items:
        raise ValueError("weighted_choice requires a non-empty list of items")
    return _weighted_draw(items, [item.get("weight", 1) for item in items], k=1)[0]


def __args_match(args: Any, params: Any) -> bool:
    # Every key in `args` must be present in `params`, recursing through nested dicts. Anything
    # that is not a dict -- scalars and lists alike -- is a leaf and must compare equal, so a
    # list-valued parameter (a repeat or multi-select) is matched as a whole.
    if isinstance(args, dict):
        if not isinstance(params, dict):
            return False
        return all(key in params and __args_match(value, params[key]) for key, value in args.items())
    return bool(args == params)


def job_args_match(job: Job, app: UniverseApplication, args: dict[str, Any] | None) -> bool:
    """Whether every argument in ``args`` matches the job's parameters, e.g.
    ``{'input_opts': {'db_selector': 'db'}}`` matches a job whose ``input_opts|db_selector`` is
    ``db``. Nested dicts are matched key by key; lists and scalars must be equal."""
    if not args or not isinstance(args, dict):
        return False
    return __args_match(args, job.get_param_values(app))  # type: ignore[no-untyped-call]


def concurrent_job_count_for_tool(
    app: UniverseApplication, tool: GalaxyTool, user: GalaxyUser | None = None
) -> int:  # requires galaxy version >= 21.09
    # Match all tools, regardless of version. For example, a tool id such as "toolshed/repos/iuc/fastqc/0.1.0+galaxy1"
    # is turned into "toolshed/repos/iuc/fastqc/" and a LIKE query is performed on the tool_id column.
    tool_id = tool.id or "unknown_tool_id"
    tool_id_base = "/".join(tool_id.split("/")[:-1]) + "/" if "/" in tool_id else tool_id
    query = app.model.context.query(model.Job.id)
    if user:
        query = query.filter(model.Job.table.c.user_id == user.id)
    query = query.filter(model.Job.table.c.state.in_(["queued", "running"]))
    if "/" in tool_id_base:
        query = query.filter(model.Job.table.c.tool_id.like(f"{tool_id_base}%"))
    else:
        query = query.filter(model.Job.table.c.tool_id == tool.id)
    return query.count()


def tag_values_match(
    entity: Entity, match_tag_values: list[str] | None = None, exclude_tag_values: list[str] | None = None
) -> bool:
    # Return true if an entity has require/prefer/accept tags in the match_tags_values list
    # and no require/prefer/accept tags in the exclude_tag_values list
    match_tag_values = match_tag_values or []
    exclude_tag_values = exclude_tag_values or []
    return all([any(entity.tpv_tags.filter(tag_value=tag_value)) for tag_value in match_tag_values]) and not any(
        [any(entity.tpv_tags.filter(tag_value=tag_value)) for tag_value in exclude_tag_values]
    )


def __compare_tool_versions(
    versionA: str | None,
    versionB: str | None,
    comparator: Callable[[Any, Any], bool],
) -> bool | None:
    if versionA is None or versionB is None:
        return None
    return comparator(parse_version(versionA), parse_version(versionB))


def tool_version_eq(tool: GalaxyTool, version: str | None) -> bool | None:
    return __compare_tool_versions(tool.version, version, operator.eq)


def tool_version_lte(tool: GalaxyTool, version: str | None) -> bool | None:
    return __compare_tool_versions(tool.version, version, operator.le)


def tool_version_lt(tool: GalaxyTool, version: str | None) -> bool | None:
    return __compare_tool_versions(tool.version, version, operator.lt)


def tool_version_gte(tool: GalaxyTool, version: str | None) -> bool | None:
    return __compare_tool_versions(tool.version, version, operator.ge)


def tool_version_gt(tool: GalaxyTool, version: str | None) -> bool | None:
    return __compare_tool_versions(tool.version, version, operator.gt)


def get_tool_resource_field(tool: GalaxyTool, field_name: TPVResourceFieldName) -> int | float | None:
    resource_fields = extract_resource_requirements_from_tool(tool)
    return resource_fields.get(field_name)


def get_dataset_attributes(
    datasets: list[JobToInputDatasetAssociation] | None,
) -> dict[int, dict[str, Any]]:
    # Return a dictionary of dataset ids and their object store ids
    # and file sizes in bytes for all input datasets in a job
    return {
        i.dataset.dataset.id: {
            "object_store_id": i.dataset.dataset.object_store_id,
            "size": get_dataset_size(i.dataset.dataset),
        }
        for i in datasets or {}
        if i.dataset and i.dataset.dataset
    }

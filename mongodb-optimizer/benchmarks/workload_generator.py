"""Reproducible deterministic benchmark workload generator and BSON bundle I/O (Phase 3.4B).

Aligns with Document 08 §§17-19, §22 and Document 10 §§4, 10, 14.3, 19:
- Supports methodology workload families A-H plus K1/K2 structural controls.
- Orthogonalizes dataset generation (`dataset_seed`) from SCO script generation
  (`workload_seed`) for standard parametric specs while preserving full typed BSON
  fidelity (`Int32` vs `Int64`, `-0.0`, `ObjectId`, `Decimal128`, ordered maps, arrays).
- Distinguishes requested vs. actual parameters, operation counts, field widths, and
  conflict-graph dependency density (computed via `build_dependency_graph` strictly outside
  benchmark timing windows).
- Classifies workloads exceeding local server bounds transparently rather than silently
  discarding or re-rolling until a preferred result appears.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass, field, fields
from enum import Enum
import hashlib
import json
import math
from pathlib import Path
import random
import re
from typing import Any, Literal, Mapping, Sequence

from bson import BSON, Decimal128, Int64, ObjectId, Timestamp
from pymongo.errors import InvalidDocument

from src.bson_equivalence import decode_raw_bson_document
from src.dependency import build_dependency_graph
from src.execution_plans import (
    MigrationConfig,
    P1Representation,
    build_execution_plan,
)
from src.occurrences import _guard_frozen_dataclass_reinit
from src.operations import (
    OMITTED,
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from src.schema import LogicalCollection, LogicalField, LogicalSchema, LogicalSchemaValidator
from src.types import DataType, resolve_add_default, thaw_bson_value

_OID_HEX_RE = re.compile(r"^[0-9a-fA-F]{24}$")
MONGO_MAX_BSON_SIZE = 16_777_216
MONGO_MAX_MESSAGE_BYTES = 48_000_000
MONGO_MAX_WRITE_BATCH_SIZE = 100_000
MONGO_STAGE_LIMIT = 1_000
PIPELINE_INTERMEDIATE_UNCERTAIN_BYTES = 64_000_000
CANONICAL_DEPENDENCY_DENSITY_DEFINITION = "full_direct_conflict_dag_2e_over_n_n_minus_1"
FEASIBILITY_POLICY_VERSION = "persistence_boundary_v1"
DEFAULT_LOCAL_SERVER_LIMITS: dict[str, int] = {
    "maxBsonObjectSize": MONGO_MAX_BSON_SIZE,
    "maxMessageSizeBytes": MONGO_MAX_MESSAGE_BYTES,
    "maxWriteBatchSize": MONGO_MAX_WRITE_BATCH_SIZE,
    "pipelineStageLimit": MONGO_STAGE_LIMIT,
}


class WorkloadFamily(str, Enum):
    """Principal methodology workload families (Document 08 §17) plus structural controls."""

    INDEPENDENT = "workload_a_independent"
    DEPENDENCY_CHAINS = "workload_b_dependency_chains"
    MIXED_DEPENDENCIES = "workload_c_mixed"
    MULTI_COLLECTION_INTERLEAVED = "workload_d_multi_collection"
    ADJACENT_FRIENDLY = "workload_e_adjacent_friendly"
    LIMITED_CONSOLIDATION = "workload_f_limited_consolidation"
    SMALL_OVERHEAD = "workload_g_small"
    SCALABLE_POPULATION = "workload_h_scalability"
    K1_CONTROL = "control_k1"
    K2_CONTROL = "control_k2"


ALL_WORKLOAD_FAMILIES: tuple[WorkloadFamily, ...] = tuple(WorkloadFamily)

_DEFAULT_OP_MIX: tuple[tuple[str, float], ...] = (
    ("add", 0.30),
    ("delete", 0.20),
    ("rename", 0.25),
    ("cast", 0.25),
)


def _normalize_op_mix(op_mix: Mapping[str, float] | Sequence[tuple[str, float]] | None) -> tuple[tuple[str, float], ...]:
    items = dict(op_mix) if op_mix is not None else dict(_DEFAULT_OP_MIX)
    valid_keys = ("add", "delete", "rename", "cast")
    out: list[tuple[str, float]] = []
    for k in valid_keys:
        w = float(items.get(k, 0.0))
        if not math.isfinite(w) or w < 0.0:
            raise ValueError(f"Operation weight for {k!r} must be finite and non-negative, got {w!r}.")
        out.append((k, w))
    total = sum(w for _, w in out)
    if total <= 0.0:
        raise ValueError("Operation mixture must contain at least one positive weight.")
    return tuple((k, round(w / total, 6)) for k, w in out)


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class WorkloadSpec:
    """Deeply immutable serializable specification for one deterministic benchmark workload."""

    workload_id: str
    family: WorkloadFamily
    dataset_seed: int
    workload_seed: int
    doc_count_mode: Literal["per_collection", "total"] = "per_collection"
    requested_doc_count: int = 20
    requested_collection_count: int = 2
    requested_sco_count: int = 12
    requested_op_mix: tuple[tuple[str, float], ...] = _DEFAULT_OP_MIX
    requested_dependency_density: float | None = None
    requested_multi_attr_width: int = 1
    requested_initial_field_count: int = 8
    requested_extra_payload_fields: int = 2
    requested_payload_string_bytes: int = 16
    missing_field_proportion: float = 0.1
    null_field_proportion: float = 0.1
    include_untouched_collection: bool = False
    database_name: str = "sco_research_dev"
    boundary_mode: str | None = None
    description: str = ""

    def __post_init__(self) -> None:
        if type(self.workload_id) is not str or not self.workload_id:
            raise ValueError("workload_id must be a non-empty string.")
        if not isinstance(self.family, WorkloadFamily):
            raise ValueError(f"family must be WorkloadFamily, got {self.family!r}.")
        if type(self.dataset_seed) is not int or type(self.workload_seed) is not int:
            raise ValueError("dataset_seed and workload_seed must be exact ints.")
        if self.doc_count_mode not in ("per_collection", "total"):
            raise ValueError(f"doc_count_mode must be 'per_collection' or 'total', got {self.doc_count_mode!r}.")
        allow_zero_docs = self.boundary_mode == "empty_collection"
        if type(self.requested_doc_count) is not int or (self.requested_doc_count < 0 or (self.requested_doc_count == 0 and not allow_zero_docs)):
            raise ValueError("requested_doc_count must be positive (or 0 under boundary_mode='empty_collection').")
        if type(self.requested_collection_count) is not int or self.requested_collection_count < 1:
            raise ValueError("requested_collection_count must be >= 1.")
        if type(self.requested_sco_count) is not int or self.requested_sco_count < 0:
            raise ValueError("requested_sco_count must be >= 0.")
        if type(self.requested_multi_attr_width) is not int or self.requested_multi_attr_width < 1:
            raise ValueError("requested_multi_attr_width must be >= 1.")
        if type(self.requested_initial_field_count) is not int or self.requested_initial_field_count < 2:
            raise ValueError("requested_initial_field_count must be >= 2.")
        if type(self.requested_extra_payload_fields) is not int or self.requested_extra_payload_fields < 0:
            raise ValueError("requested_extra_payload_fields must be >= 0.")
        if type(self.requested_payload_string_bytes) is not int or self.requested_payload_string_bytes < 0:
            raise ValueError("requested_payload_string_bytes must be >= 0.")
        if type(self.include_untouched_collection) is not bool:
            raise ValueError("include_untouched_collection must be a bool.")
        if type(self.database_name) is not str or not self.database_name:
            raise ValueError("database_name must be a non-empty string.")
        if self.boundary_mode is not None and type(self.boundary_mode) is not str:
            raise ValueError("boundary_mode must be a str or None.")
        if type(self.description) is not str:
            raise ValueError("description must be a str.")
        if not (0.0 <= self.missing_field_proportion < 1.0):
            raise ValueError("missing_field_proportion must lie in [0.0, 1.0).")
        if not (0.0 <= self.null_field_proportion < 1.0):
            raise ValueError("null_field_proportion must lie in [0.0, 1.0).")
        if self.missing_field_proportion + self.null_field_proportion > 0.85:
            raise ValueError("missing_field_proportion + null_field_proportion must be <= 0.85.")
        if self.requested_dependency_density is not None and not (0.0 <= self.requested_dependency_density <= 1.0):
            raise ValueError("requested_dependency_density must lie in [0.0, 1.0].")
        object.__setattr__(self, "requested_op_mix", _normalize_op_mix(self.requested_op_mix))

    def clone(self) -> "WorkloadSpec":
        """Return a freshly constructed detached immutable copy of this specification."""
        return WorkloadSpec(
            workload_id=str(self.workload_id),
            family=WorkloadFamily(self.family.value),
            dataset_seed=int(self.dataset_seed),
            workload_seed=int(self.workload_seed),
            doc_count_mode=self.doc_count_mode,
            requested_doc_count=int(self.requested_doc_count),
            requested_collection_count=int(self.requested_collection_count),
            requested_sco_count=int(self.requested_sco_count),
            requested_op_mix=tuple((str(k), float(v)) for k, v in self.requested_op_mix),
            requested_dependency_density=(
                float(self.requested_dependency_density)
                if self.requested_dependency_density is not None
                else None
            ),
            requested_multi_attr_width=int(self.requested_multi_attr_width),
            requested_initial_field_count=int(self.requested_initial_field_count),
            requested_extra_payload_fields=int(self.requested_extra_payload_fields),
            requested_payload_string_bytes=int(self.requested_payload_string_bytes),
            missing_field_proportion=float(self.missing_field_proportion),
            null_field_proportion=float(self.null_field_proportion),
            include_untouched_collection=bool(self.include_untouched_collection),
            database_name=str(self.database_name),
            boundary_mode=str(self.boundary_mode) if self.boundary_mode is not None else None,
            description=str(self.description),
        )

    @classmethod
    def create(
        cls,
        *,
        workload_id: str,
        family: WorkloadFamily | str,
        dataset_seed: int,
        workload_seed: int,
        doc_count_mode: Literal["per_collection", "total"] = "per_collection",
        requested_doc_count: int = 20,
        requested_collection_count: int = 2,
        requested_sco_count: int = 12,
        requested_op_mix: Mapping[str, float] | Sequence[tuple[str, float]] | None = None,
        requested_dependency_density: float | None = None,
        requested_multi_attr_width: int = 1,
        requested_initial_field_count: int = 8,
        requested_extra_payload_fields: int = 2,
        requested_payload_string_bytes: int = 16,
        missing_field_proportion: float = 0.1,
        null_field_proportion: float = 0.1,
        include_untouched_collection: bool = False,
        database_name: str = "sco_research_dev",
        boundary_mode: str | None = None,
        description: str = "",
    ) -> "WorkloadSpec":
        fam = family if isinstance(family, WorkloadFamily) else WorkloadFamily(str(family))
        return cls(
            workload_id=workload_id,
            family=fam,
            dataset_seed=dataset_seed,
            workload_seed=workload_seed,
            doc_count_mode=doc_count_mode,
            requested_doc_count=requested_doc_count,
            requested_collection_count=requested_collection_count,
            requested_sco_count=requested_sco_count,
            requested_op_mix=_normalize_op_mix(requested_op_mix),
            requested_dependency_density=requested_dependency_density,
            requested_multi_attr_width=requested_multi_attr_width,
            requested_initial_field_count=requested_initial_field_count,
            requested_extra_payload_fields=requested_extra_payload_fields,
            requested_payload_string_bytes=requested_payload_string_bytes,
            missing_field_proportion=missing_field_proportion,
            null_field_proportion=null_field_proportion,
            include_untouched_collection=include_untouched_collection,
            database_name=database_name,
            boundary_mode=boundary_mode,
            description=description,
        )

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["family"] = self.family.value
        d["requested_op_mix"] = {k: v for k, v in self.requested_op_mix}
        return d


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class WorkloadActualMetrics:
    """Measured actual properties of a generated workload (distinct from requested hints)."""

    actual_collection_count: int
    actual_target_collection_count: int
    actual_doc_count_total: int
    actual_doc_counts_by_coll: dict[str, int]
    actual_sco_count: int
    actual_op_family_counts: dict[str, int]
    actual_multi_attr_op_count: int
    actual_max_multi_attr_width: int
    actual_initial_field_counts: dict[str, int]
    actual_avg_doc_field_count: float
    actual_missing_proportion: float
    actual_null_proportion: float
    actual_dag_node_count: int
    actual_dag_edge_count: int
    actual_dependency_denominator: int
    actual_dependency_density: float
    intra_collection_dependency_denominator: int
    intra_collection_dependency_density: float
    dependency_density_definition: str
    independent_oracle_supported: bool
    feasibility_status: str
    feasibility_notes: str
    matched_comparison_eligible: bool = True
    feasible_configs: tuple[str, ...] = ()
    infeasible_configs: dict[str, str] = field(default_factory=dict)
    uncertain_configs: dict[str, str] = field(default_factory=dict)
    max_single_doc_bytes: int = 0
    max_script_total_bytes: int = 0
    per_config_max_update_entry_bytes: dict[str, int] = field(default_factory=dict)
    per_config_max_pipeline_stages: dict[str, int] = field(default_factory=dict)
    feasibility_policy_version: str = FEASIBILITY_POLICY_VERSION
    recorded_server_limits: dict[str, int] = field(
        default_factory=lambda: dict(DEFAULT_LOCAL_SERVER_LIMITS)
    )

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["feasible_configs"] = list(self.feasible_configs)
        return d


def _clone_actual_metrics(metrics: WorkloadActualMetrics) -> WorkloadActualMetrics:
    return WorkloadActualMetrics(
        actual_collection_count=metrics.actual_collection_count,
        actual_target_collection_count=metrics.actual_target_collection_count,
        actual_doc_count_total=metrics.actual_doc_count_total,
        actual_doc_counts_by_coll=dict(metrics.actual_doc_counts_by_coll),
        actual_sco_count=metrics.actual_sco_count,
        actual_op_family_counts=dict(metrics.actual_op_family_counts),
        actual_multi_attr_op_count=metrics.actual_multi_attr_op_count,
        actual_max_multi_attr_width=metrics.actual_max_multi_attr_width,
        actual_initial_field_counts=dict(metrics.actual_initial_field_counts),
        actual_avg_doc_field_count=metrics.actual_avg_doc_field_count,
        actual_missing_proportion=metrics.actual_missing_proportion,
        actual_null_proportion=metrics.actual_null_proportion,
        actual_dag_node_count=metrics.actual_dag_node_count,
        actual_dag_edge_count=metrics.actual_dag_edge_count,
        actual_dependency_denominator=metrics.actual_dependency_denominator,
        actual_dependency_density=metrics.actual_dependency_density,
        intra_collection_dependency_denominator=metrics.intra_collection_dependency_denominator,
        intra_collection_dependency_density=metrics.intra_collection_dependency_density,
        dependency_density_definition=metrics.dependency_density_definition,
        independent_oracle_supported=metrics.independent_oracle_supported,
        feasibility_status=metrics.feasibility_status,
        feasibility_notes=metrics.feasibility_notes,
        matched_comparison_eligible=metrics.matched_comparison_eligible,
        feasible_configs=tuple(metrics.feasible_configs),
        infeasible_configs=dict(metrics.infeasible_configs),
        uncertain_configs=dict(metrics.uncertain_configs),
        max_single_doc_bytes=metrics.max_single_doc_bytes,
        max_script_total_bytes=metrics.max_script_total_bytes,
        per_config_max_update_entry_bytes=dict(metrics.per_config_max_update_entry_bytes),
        per_config_max_pipeline_stages=dict(metrics.per_config_max_pipeline_stages),
        feasibility_policy_version=metrics.feasibility_policy_version,
        recorded_server_limits=dict(metrics.recorded_server_limits),
    )


def compute_dependency_density(
    schema: LogicalSchema,
    operations: Sequence[SchemaChangeOperation],
) -> tuple[int, int, int, float, int, float]:
    """Compute exact full direct-conflict DAG edge count and density outside benchmark timing.

    Definition (Document 08 §22, Document 10 §10):
    - Directed edges connect same-collection pairs ``i < j`` whose field footprints intersect
      (``Touch(i) & Touch(j) != empty``).
    - Global density = ``2 * e / (n * (n - 1))`` for ``n >= 2``, else ``0.0``.
    - Intra-collection density divides ``e`` by ``sum_c n_c * (n_c - 1) // 2``.

    Returns:
        (node_count, edge_count, global_pair_denom, global_density, intra_denom, intra_density)
    """
    n = len(operations)
    if n == 0:
        return 0, 0, 0, 0.0, 0, 0.0
    graph = build_dependency_graph(list(operations), schema)
    e = graph.edge_count
    global_denom = n * (n - 1) // 2
    global_density = (2.0 * e / (n * (n - 1))) if global_denom > 0 else 0.0
    counts_by_coll = Counter(op.collection for op in operations)
    intra_denom = sum(c * (c - 1) // 2 for c in counts_by_coll.values())
    intra_density = (float(e) / intra_denom) if intra_denom > 0 else 0.0
    return (
        graph.node_count,
        e,
        global_denom,
        round(global_density, 6),
        intra_denom,
        round(intra_density, 6),
    )


def _deep_copy_doc(doc: Mapping[str, Any]) -> dict[str, Any]:
    return {k: thaw_bson_value(v) for k, v in doc.items()}


def _encode_op_typed(op: SchemaChangeOperation) -> dict[str, Any]:
    if isinstance(op, AddAttrOp):
        is_omitted = op.default_value is OMITTED
        encoded: dict[str, Any] = {
            "kind": "ADD",
            "collection": op.collection,
            "attribute": op.attribute,
            "data_type": op.data_type.value if op.data_type is not None else None,
            "default_omitted": is_omitted,
            "default_value": None if is_omitted else thaw_bson_value(op.default_value),
        }
    elif isinstance(op, DeleteFeatureOp):
        encoded = {
            "kind": "DELETE",
            "collection": op.collection,
            "attributes": list(op.attributes),
        }
    elif isinstance(op, RenameFeatureOp):
        encoded = {
            "kind": "RENAME",
            "collection": op.collection,
            "source_attribute": op.source_attribute,
            "target_attribute": op.target_attribute,
        }
    elif isinstance(op, CastAttrOp):
        encoded = {
            "kind": "CAST",
            "collection": op.collection,
            "attributes": list(op.attributes),
            "target_type": op.target_type.value,
        }
    else:
        raise TypeError(f"Unsupported SchemaChangeOperation: {type(op).__name__}")
    if getattr(op, "selector_variations", ()):
        encoded["selector_variations"] = list(op.selector_variations)
    if getattr(op, "for_all", False):
        encoded["for_all"] = True
    return encoded


def _decode_op_typed(raw: Mapping[str, Any]) -> SchemaChangeOperation:
    kind = str(raw["kind"])
    coll = str(raw["collection"])
    sel_vars = tuple(str(v) for v in raw.get("selector_variations", ()))
    for_all = bool(raw.get("for_all", False))
    if kind == "ADD":
        dt_val = raw.get("data_type")
        dt = DataType(str(dt_val)) if dt_val is not None else None
        dv = OMITTED if raw.get("default_omitted") else raw.get("default_value")
        return AddAttrOp(coll, str(raw["attribute"]), dt, dv, selector_variations=sel_vars, for_all=for_all)
    if kind == "DELETE":
        return DeleteFeatureOp(coll, tuple(str(a) for a in raw["attributes"]), selector_variations=sel_vars, for_all=for_all)
    if kind == "RENAME":
        return RenameFeatureOp(coll, str(raw["source_attribute"]), str(raw["target_attribute"]), selector_variations=sel_vars, for_all=for_all)
    if kind == "CAST":
        return CastAttrOp(coll, tuple(str(a) for a in raw["attributes"]), DataType(str(raw["target_type"])), selector_variations=sel_vars, for_all=for_all)
    raise ValueError(f"Unknown encoded operation kind: {kind!r}")


def _compute_canonical_fingerprints(
    database_name: str,
    logical_schema: LogicalSchema,
    operations: Sequence[SchemaChangeOperation],
    initial_docs_by_coll: Mapping[str, Sequence[Mapping[str, Any]]],
    spec: WorkloadSpec,
) -> tuple[str, str, str]:
    """Compute SHA256 script, dataset, and combined workload fingerprints from raw BSON bytes."""
    schema_pairs = [
        [
            cname,
            [[fname, lf.data_type.value if lf.data_type is not None else None] for fname, lf in lcoll.fields.items()],
        ]
        for cname, lcoll in logical_schema.collections.items()
    ]
    script_payload = {
        "database_name": database_name,
        "schema": schema_pairs,
        "operations": [_encode_op_typed(op) for op in operations],
    }
    script_fp = hashlib.sha256(bytes(BSON.encode(script_payload))).hexdigest()

    dataset_docs = {
        cname: [dict(doc) for doc in initial_docs_by_coll[cname]]
        for cname in sorted(initial_docs_by_coll.keys())
    }
    dataset_fp = hashlib.sha256(
        bytes(BSON.encode({"schema": schema_pairs, "docs": dataset_docs}))
    ).hexdigest()

    combined_fp = hashlib.sha256(
        bytes(
            BSON.encode(
                {
                    "spec": spec.to_dict(),
                    "script_fingerprint": script_fp,
                    "dataset_fingerprint": dataset_fp,
                }
            )
        )
    ).hexdigest()
    return script_fp, dataset_fp, combined_fp


class GeneratedWorkload:
    """Deeply immutable generated benchmark workload backed by detached canonical BSON bytes."""

    def __init__(
        self,
        *,
        spec: WorkloadSpec,
        database_name: str,
        logical_schema: LogicalSchema,
        operations: Sequence[SchemaChangeOperation],
        initial_docs_by_coll: Mapping[str, Sequence[Mapping[str, Any]]],
        actual_metrics: WorkloadActualMetrics,
        script_fingerprint: str,
        dataset_fingerprint: str,
        workload_fingerprint: str,
    ) -> None:
        if getattr(self, "_initialized", False):
            raise AttributeError("GeneratedWorkload is immutable and cannot be re-initialized.")
        object.__setattr__(self, "_initialized", False)
        frozen_spec = spec.clone()
        frozen_schema = logical_schema.copy()
        ops_raw = tuple(bytes(BSON.encode(_encode_op_typed(op))) for op in operations)
        docs_raw = {
            str(c): tuple(bytes(BSON.encode(_deep_copy_doc(d))) for d in docs)
            for c, docs in initial_docs_by_coll.items()
        }
        detached_ops = tuple(_decode_op_typed(decode_raw_bson_document(raw)) for raw in ops_raw)
        detached_docs = {
            cname: [decode_raw_bson_document(raw) for raw in raw_tuple]
            for cname, raw_tuple in docs_raw.items()
        }
        exp_script_fp, exp_dataset_fp, exp_workload_fp = _compute_canonical_fingerprints(
            str(database_name),
            frozen_schema,
            detached_ops,
            detached_docs,
            frozen_spec,
        )
        if (
            script_fingerprint != exp_script_fp
            or dataset_fingerprint != exp_dataset_fp
            or workload_fingerprint != exp_workload_fp
        ):
            raise ValueError(
                "GeneratedWorkload fingerprint verification failed: stored SHA256 fingerprints "
                "do not match canonical workload contents."
            )

        object.__setattr__(self, "_spec", frozen_spec)
        object.__setattr__(self, "_database_name", str(database_name))
        object.__setattr__(self, "_logical_schema", frozen_schema)
        object.__setattr__(self, "_operations_raw", ops_raw)
        object.__setattr__(self, "_initial_docs_raw", docs_raw)
        object.__setattr__(self, "_actual_metrics", _clone_actual_metrics(actual_metrics))
        object.__setattr__(self, "_script_fingerprint", exp_script_fp)
        object.__setattr__(self, "_dataset_fingerprint", exp_dataset_fp)
        object.__setattr__(self, "_workload_fingerprint", exp_workload_fp)
        object.__setattr__(self, "_initialized", True)

    def __setattr__(self, name: str, value: Any) -> None:
        if getattr(self, "_initialized", False):
            raise AttributeError("GeneratedWorkload is immutable and cannot be modified.")
        object.__setattr__(self, name, value)

    def __delattr__(self, name: str) -> None:
        raise AttributeError("GeneratedWorkload is immutable and cannot be modified.")

    @property
    def spec(self) -> WorkloadSpec:
        return self._spec.clone()

    def copy_spec(self) -> WorkloadSpec:
        return self._spec.clone()

    @property
    def database_name(self) -> str:
        return self._database_name

    @property
    def operations(self) -> tuple[SchemaChangeOperation, ...]:
        return tuple(_decode_op_typed(decode_raw_bson_document(raw)) for raw in self._operations_raw)

    @property
    def actual_metrics(self) -> WorkloadActualMetrics:
        return _clone_actual_metrics(self._actual_metrics)

    @property
    def script_fingerprint(self) -> str:
        return self._script_fingerprint

    @property
    def dataset_fingerprint(self) -> str:
        return self._dataset_fingerprint

    @property
    def workload_fingerprint(self) -> str:
        return self._workload_fingerprint

    def copy_logical_schema(self) -> LogicalSchema:
        return self._logical_schema.copy()

    def copy_operations(self) -> list[SchemaChangeOperation]:
        return [_decode_op_typed(decode_raw_bson_document(raw)) for raw in self._operations_raw]

    def copy_initial_docs_by_coll(self) -> dict[str, list[dict[str, Any]]]:
        return {
            cname: [decode_raw_bson_document(raw) for raw in raw_tuple]
            for cname, raw_tuple in self._initial_docs_raw.items()
        }

    def copy_collection_names(self) -> tuple[str, ...]:
        return tuple(self._initial_docs_raw.keys())


def retarget_generated_workload(
    workload: GeneratedWorkload,
    database_name: str,
    collection_mapping: Mapping[str, str],
) -> tuple[LogicalSchema, list[SchemaChangeOperation], dict[str, list[dict[str, Any]]]]:
    """Retarget a generated workload onto isolated runner-owned physical collection names."""
    orig_schema = workload.copy_logical_schema()
    new_collections: dict[str, LogicalCollection] = {}
    for lc, lcoll in orig_schema.collections.items():
        pc = collection_mapping[lc]
        new_fields = {fname: LogicalField(fname, f.data_type) for fname, f in lcoll.fields.items()}
        new_collections[pc] = LogicalCollection(pc, new_fields)
    retargeted_schema = LogicalSchema(database_name, new_collections)

    retargeted_ops: list[SchemaChangeOperation] = []
    for op in workload.operations:
        pc = collection_mapping[op.collection]
        if isinstance(op, AddAttrOp):
            retargeted_ops.append(AddAttrOp(pc, op.attribute, op.data_type, op.default_value))
        elif isinstance(op, DeleteFeatureOp):
            retargeted_ops.append(DeleteFeatureOp(pc, op.attributes))
        elif isinstance(op, RenameFeatureOp):
            retargeted_ops.append(RenameFeatureOp(pc, op.source_attribute, op.target_attribute))
        elif isinstance(op, CastAttrOp):
            retargeted_ops.append(CastAttrOp(pc, op.attributes, op.target_type))
        else:  # pragma: no cover
            raise TypeError(f"Unsupported SCO: {type(op).__name__}")

    orig_docs = workload.copy_initial_docs_by_coll()
    retargeted_docs = {
        collection_mapping[lc]: docs for lc, docs in orig_docs.items()
    }
    return retargeted_schema, retargeted_ops, retargeted_docs


_INITIAL_SLOT_CATALOG: tuple[tuple[str, DataType, str], ...] = (
    ("f_intstr", DataType.STRING, "int_str"),
    ("f_flt", DataType.DOUBLE, "num_double"),
    ("f_bool", DataType.BOOL, "bool"),
    ("f_oidstr", DataType.STRING, "hex_oid"),
    ("f_i32", DataType.INT, "int32"),
    ("f_plain", DataType.STRING, "plain_str"),
    ("f_numstr", DataType.STRING, "int_str"),
    ("f_score", DataType.DOUBLE, "num_double"),
)


def _allocate_doc_counts(spec: WorkloadSpec, coll_names: Sequence[str]) -> dict[str, int]:
    if spec.boundary_mode == "empty_collection":
        counts = {c: spec.requested_doc_count for c in coll_names}
        counts[coll_names[-1]] = 0
        return counts
    if spec.doc_count_mode == "per_collection":
        return {c: spec.requested_doc_count for c in coll_names}
    k = len(coll_names)
    base, rem = divmod(spec.requested_doc_count, k)
    counts: dict[str, int] = {}
    for i, c in enumerate(coll_names):
        n = base + (1 if i < rem else 0)
        counts[c] = max(1, n)
    return counts


def _build_initial_schema_and_shapes(
    spec: WorkloadSpec,
    target_colls: Sequence[str],
) -> tuple[LogicalSchema, dict[str, dict[str, DataType | None]], dict[str, dict[str, str]]]:
    schema_dict: dict[str, dict[str, DataType | None]] = {}
    shape_dict: dict[str, dict[str, str]] = {}

    for cname in target_colls:
        f_types: dict[str, DataType | None] = {}
        f_shapes: dict[str, str] = {}
        if spec.family == WorkloadFamily.K1_CONTROL:
            f_types.update({"d1": DataType.INT, "a": DataType.STRING, "extra": DataType.STRING})
            f_shapes.update({"d1": "int32", "a": "int_str", "extra": "plain_str"})
        elif spec.family == WorkloadFamily.K2_CONTROL:
            f_types.update({"a": DataType.STRING, "c": DataType.STRING, "d0": DataType.INT})
            f_shapes.update({"a": "int_str", "c": "int_str", "d0": "int32"})
        slot_idx = 0
        while len(f_types) < spec.requested_initial_field_count:
            base_name, dt, shp = _INITIAL_SLOT_CATALOG[slot_idx % len(_INITIAL_SLOT_CATALOG)]
            fname = f"{base_name}_{slot_idx}" if slot_idx >= len(_INITIAL_SLOT_CATALOG) else base_name
            if fname not in f_types:
                f_types[fname] = dt
                f_shapes[fname] = shp
            slot_idx += 1
        schema_dict[cname] = f_types
        shape_dict[cname] = f_shapes

    if spec.include_untouched_collection:
        schema_dict["untouched_keep"] = {"keep_label": DataType.STRING}
        shape_dict["untouched_keep"] = {"keep_label": "plain_str"}

    return LogicalSchema.from_dict(spec.database_name, schema_dict), schema_dict, shape_dict


def _make_initial_field_value(
    shape: str,
    rng: random.Random,
    doc_index: int,
    sample_oids: Sequence[ObjectId],
) -> Any:
    if shape == "int_str":
        return str(rng.randint(-50, 150))
    if shape == "num_double":
        return -0.0 if (doc_index % 5 == 0) else float(rng.randint(-20, 40)) + 0.5
    if shape == "bool":
        return bool(rng.randint(0, 1))
    if shape == "hex_oid":
        return str(sample_oids[doc_index % len(sample_oids)])
    if shape == "int32":
        return rng.randint(-100, 500)
    return f"str_{doc_index}_{rng.randint(10, 99)}"


def _generate_initial_documents(
    spec: WorkloadSpec,
    target_colls: Sequence[str],
    doc_counts: Mapping[str, int],
    shape_dict: Mapping[str, Mapping[str, str]],
) -> tuple[dict[str, list[dict[str, Any]]], float, float, float]:
    """Generate deterministic BSON initial documents using strictly ``spec.dataset_seed``."""
    rng = random.Random(spec.dataset_seed)
    base_hex = spec.dataset_seed & 0xFFFF
    sample_oids = [ObjectId(f"66{base_hex:04x}" + f"{j:018x}") for j in range(1, 9)]
    pad_str = ("p" * spec.requested_payload_string_bytes) if spec.requested_payload_string_bytes > 0 else ""

    docs_by_coll: dict[str, list[dict[str, Any]]] = {}
    total_slots = 0
    missing_slots = 0
    null_slots = 0
    field_count_sum = 0
    doc_total = 0

    for cname in target_colls:
        n_docs = doc_counts[cname]
        cshapes = shape_dict[cname]
        cdocs: list[dict[str, Any]] = []
        for d_idx in range(n_docs):
            doc: dict[str, Any] = {
                "_id": f"{spec.workload_id}_{cname}_{d_idx:06d}",
            }
            if d_idx == 0 and spec.family in (WorkloadFamily.K1_CONTROL, WorkloadFamily.K2_CONTROL):
                doc["stray_dst"] = "preserve_stray"
            for f_pos, (fname, shp) in enumerate(cshapes.items()):
                total_slots += 1
                if spec.boundary_mode == "runtime_cast_failure" and d_idx == 0 and f_pos == 0 and shp == "int_str":
                    doc[fname] = "not_a_number_runtime_fail"
                    continue
                if d_idx == 0:
                    # Keep row 0 richly populated for predictable schema conversions unless miss=1.
                    doc[fname] = _make_initial_field_value(shp, rng, d_idx, sample_oids)
                    continue
                roll = rng.random()
                if roll < spec.missing_field_proportion:
                    missing_slots += 1
                elif roll < spec.missing_field_proportion + spec.null_field_proportion:
                    null_slots += 1
                    doc[fname] = None
                else:
                    doc[fname] = _make_initial_field_value(shp, rng, d_idx, sample_oids)

            # Untouched physical payload fields (rich BSON fidelity + byte width)
            for p_idx in range(spec.requested_extra_payload_fields):
                pkey = f"payload_{p_idx}"
                kind_mod = p_idx % 4
                if kind_mod == 0:
                    doc[pkey] = {
                        "tag": pad_str,
                        "nz": -0.0,
                        "i64": Int64(2**40 + d_idx),
                    }
                elif kind_mod == 1:
                    doc[pkey] = Decimal128(f"{(d_idx % 90) + 10}.25")
                elif kind_mod == 2:
                    doc[pkey] = [1, Int64(2**35 + p_idx), {"a": 1, "b": pad_str}]
                else:
                    doc[pkey] = f"{pad_str}_{d_idx}"

            field_count_sum += len(doc)
            doc_total += 1
            cdocs.append(doc)
        docs_by_coll[cname] = cdocs

    if spec.include_untouched_collection:
        docs_by_coll["untouched_keep"] = [
            {
                "_id": f"{spec.workload_id}_untouched_0",
                "keep_label": "preserved",
                "nz": -0.0,
                "ts": Timestamp(1700000100, 1),
                "dec": Decimal128("42.50"),
            }
        ]

    avg_fields = (field_count_sum / doc_total) if doc_total > 0 else 0.0
    miss_prop = (missing_slots / total_slots) if total_slots > 0 else 0.0
    null_prop = (null_slots / total_slots) if total_slots > 0 else 0.0
    return docs_by_coll, round(avg_fields, 4), round(miss_prop, 4), round(null_prop, 4)


def _update_sim_state(
    op: SchemaChangeOperation,
    cschema: dict[str, DataType | None],
    cshapes: dict[str, str],
) -> None:
    if isinstance(op, AddAttrOp):
        cschema[op.attribute] = op.data_type
        if op.data_type == DataType.STRING and _OID_HEX_RE.fullmatch(str(op.default_value)):
            cshapes[op.attribute] = "hex_oid"
        elif op.data_type == DataType.STRING:
            cshapes[op.attribute] = "int_str"
        elif op.data_type in (DataType.INT, DataType.INTEGER, DataType.NUMBER):
            cshapes[op.attribute] = "int32"
        elif op.data_type in (DataType.FLOAT, DataType.DOUBLE):
            cshapes[op.attribute] = "num_double"
        elif op.data_type in (DataType.BOOL, DataType.BOOLEAN):
            cshapes[op.attribute] = "bool"
        else:
            cshapes[op.attribute] = "compound"
    elif isinstance(op, DeleteFeatureOp):
        for a in op.attributes:
            cschema.pop(a, None)
            cshapes.pop(a, None)
    elif isinstance(op, RenameFeatureOp):
        cschema[op.target_attribute] = cschema.pop(op.source_attribute)
        cshapes[op.target_attribute] = cshapes.pop(op.source_attribute)
    elif isinstance(op, CastAttrOp):
        for a in op.attributes:
            cschema[a] = op.target_type
            grp = op.target_type.canonical_group
            if grp == "int32":
                cshapes[a] = "int32"
            elif grp == "double":
                cshapes[a] = "num_double"
            elif grp == "bool":
                cshapes[a] = "bool"
            elif grp == "identifier":
                cshapes[a] = "hex_oid"
            elif grp == "string":
                if cshapes[a] == "hex_oid":
                    cshapes[a] = "hex_oid"
                elif cshapes[a] in ("int32", "int_str"):
                    cshapes[a] = "int_str"
                else:
                    cshapes[a] = "plain_str"


def _pick_weighted_kind(
    rng: random.Random,
    weights: dict[str, float],
    allowed: Sequence[str],
) -> str:
    pool = [(k, max(0.0, weights.get(k, 0.0))) for k in allowed]
    total = sum(w for _, w in pool)
    if total <= 0.0:
        return rng.choice(list(allowed))
    r = rng.random() * total
    acc = 0.0
    for k, w in pool:
        acc += w
        if r <= acc:
            return k
    return pool[-1][0]


def _pick_cast_target(rng: random.Random, shapes: Sequence[str]) -> DataType:
    if all(s == "hex_oid" for s in shapes):
        return rng.choice([DataType.IDENTIFIER, DataType.STRING])
    if all(s in ("int_str", "num_double", "int32", "bool") for s in shapes):
        return rng.choice([DataType.INT, DataType.DOUBLE, DataType.BOOL, DataType.STRING])
    return DataType.STRING


def _generate_operations(
    spec: WorkloadSpec,
    target_colls: Sequence[str],
    schema_dict: Mapping[str, Mapping[str, DataType | None]],
    shape_dict: Mapping[str, Mapping[str, str]],
) -> list[SchemaChangeOperation]:
    """Generate valid typed SCO sequence strictly from ``spec.workload_seed`` + schema."""
    if spec.boundary_mode == "runtime_cast_failure":
        return [CastAttrOp(target_colls[0], ("f_intstr",), DataType.INT)]
    if spec.boundary_mode == "invalid_schema_op":
        first_field = next(iter(schema_dict[target_colls[0]].keys()))
        return [AddAttrOp(target_colls[0], first_field, DataType.INT, 999)]
    if spec.boundary_mode == "exceeds_stage_limit":
        c0 = target_colls[0]
        return [AddAttrOp(c0, f"lim_add_{i}", DataType.INT, i) if i % 2 == 0 else RenameFeatureOp(c0, f"lim_add_{i - 1}", f"lim_ren_{i}") for i in range(MONGO_STAGE_LIMIT + 10)]
    if spec.boundary_mode == "exceeds_bson_limit":
        c0 = target_colls[0]
        half_plus = "B" * (8_500_000)
        return [
            AddAttrOp(c0, "big_1", DataType.STRING, half_plus),
            AddAttrOp(c0, "big_2", DataType.STRING, half_plus),
        ]

    if spec.family == WorkloadFamily.K1_CONTROL:
        c0 = target_colls[0]
        return [
            DeleteFeatureOp(c0, "d1"),
            RenameFeatureOp(c0, "a", "b"),
            AddAttrOp(c0, "x", DataType.INT, 1),
            CastAttrOp(c0, ("b",), DataType.INT),
        ]
    if spec.family == WorkloadFamily.K2_CONTROL:
        c0 = target_colls[0]
        return [
            RenameFeatureOp(c0, "a", "b"),
            AddAttrOp(c0, "x", DataType.INT, 1),
            CastAttrOp(c0, ("b",), DataType.INT),
            RenameFeatureOp(c0, "c", "d"),
            AddAttrOp(c0, "y", DataType.INT, 2),
            CastAttrOp(c0, ("d",), DataType.INT),
        ]

    rng = random.Random(spec.workload_seed)
    weights = {k: v for k, v in spec.requested_op_mix}
    sim_schema = {c: dict(schema_dict[c]) for c in target_colls}
    sim_shapes = {c: dict(shape_dict[c]) for c in target_colls}
    base_hex = spec.workload_seed & 0xFFFF
    sample_oids = [ObjectId(f"77{base_hex:04x}" + f"{j:018x}") for j in range(1, 6)]

    used_names: dict[str, set[str]] = {c: set(sim_schema[c].keys()) for c in target_colls}
    touched_fields: dict[str, set[str]] = {c: set() for c in target_colls}
    last_target: dict[str, str | None] = {c: None for c in target_colls}

    ops: list[SchemaChangeOperation] = []
    add_seq = 0
    ren_seq = 0

    for step in range(spec.requested_sco_count):
        if spec.family == WorkloadFamily.MULTI_COLLECTION_INTERLEAVED:
            cname = target_colls[step % len(target_colls)]
        elif spec.family == WorkloadFamily.ADJACENT_FRIENDLY:
            # Grouped contiguous collection blocks so input starts consolidated-friendly.
            block = max(1, spec.requested_sco_count // len(target_colls))
            cname = target_colls[min(len(target_colls) - 1, step // block)]
        elif spec.family == WorkloadFamily.DEPENDENCY_CHAINS:
            cname = target_colls[(step // max(2, spec.requested_sco_count // len(target_colls))) % len(target_colls)]
        else:
            cname = target_colls[step % len(target_colls)] if len(target_colls) > 1 and rng.random() < 0.7 else rng.choice(target_colls)

        cschema = sim_schema[cname]
        cshapes = sim_shapes[cname]
        existing = sorted(cschema.keys())

        chosen: SchemaChangeOperation | None = None
        last_f = last_target[cname]

        if spec.family == WorkloadFamily.INDEPENDENT:
            # Disjoint fields so edges stay near 0.
            untouched_existing = [f for f in existing if f not in touched_fields[cname]]
            candidate_kinds = ["add"]
            if untouched_existing:
                candidate_kinds.extend(["delete", "rename", "cast"])
            pick_kind = _pick_weighted_kind(rng, weights, candidate_kinds)
            if pick_kind == "delete" and len(untouched_existing) >= 1:
                w = min(spec.requested_multi_attr_width, len(untouched_existing))
                attrs = tuple(rng.sample(untouched_existing, max(1, rng.randint(1, w))))
                chosen = DeleteFeatureOp(cname, attrs)
            elif pick_kind == "rename" and untouched_existing:
                src = rng.choice(untouched_existing)
                dst = f"ind_r_{ren_seq}"
                ren_seq += 1
                if dst not in used_names[cname]:
                    used_names[cname].add(dst)
                    chosen = RenameFeatureOp(cname, src, dst)
            elif pick_kind == "cast":
                castable = [
                    f for f in untouched_existing
                    if cshapes.get(f) in ("int_str", "num_double", "int32", "bool", "hex_oid")
                ]
                if castable:
                    f0 = rng.choice(castable)
                    shp0 = cshapes[f0]
                    compat = [
                        f for f in castable
                        if f != f0 and ((shp0 == "hex_oid" and cshapes[f] == "hex_oid") or (shp0 != "hex_oid" and cshapes[f] in ("int_str", "num_double", "int32", "bool")))
                    ]
                    w = min(spec.requested_multi_attr_width, 1 + len(compat))
                    chosen_attrs = [f0] + (rng.sample(compat, w - 1) if w > 1 else [])
                    tdt = _pick_cast_target(rng, [cshapes[a] for a in chosen_attrs])
                    chosen = CastAttrOp(cname, tuple(chosen_attrs), tdt)
            if chosen is None:
                fname = f"ind_a_{add_seq}"
                add_seq += 1
                used_names[cname].add(fname)
                dt, dv = rng.choice([
                    (DataType.INT, rng.randint(1, 99)),
                    (DataType.DOUBLE, -0.0 if rng.random() < 0.25 else 3.5),
                    (DataType.BOOL, rng.choice([True, False])),
                    (DataType.STRING, str(rng.randint(1, 99))),
                    (DataType.LIST, [1, Int64(2), "m"]),
                ])
                chosen = AddAttrOp(cname, fname, dt, dv)

        elif spec.family == WorkloadFamily.ADJACENT_FRIENDLY:
            # Alternate contiguous same-family phases (SET_ADD run -> UNSET run -> RENAME run) cleanly.
            phase = (step // 3) % 3
            if phase == 0:
                if rng.random() < 0.5 or not existing:
                    fname = f"adj_a_{add_seq}"
                    add_seq += 1
                    used_names[cname].add(fname)
                    chosen = AddAttrOp(cname, fname, DataType.STRING, str(rng.randint(10, 99)))
                else:
                    castable = [f for f in existing if cshapes.get(f) in ("int_str", "num_double", "int32", "bool") and f != last_f]
                    if castable:
                        pick = rng.choice(castable)
                        chosen = CastAttrOp(cname, (pick,), _pick_cast_target(rng, [cshapes[pick]]))
            elif phase == 1 and len(existing) >= 3:
                pool = [f for f in existing if f not in touched_fields[cname]] or existing[:1]
                w = min(spec.requested_multi_attr_width, max(1, len(pool) - 1))
                chosen = DeleteFeatureOp(cname, tuple(rng.sample(pool, max(1, w))))
            elif existing:
                src = rng.choice(existing)
                dst = f"adj_r_{ren_seq}"
                ren_seq += 1
                used_names[cname].add(dst)
                chosen = RenameFeatureOp(cname, src, dst)

        elif spec.family in (WorkloadFamily.DEPENDENCY_CHAINS, WorkloadFamily.LIMITED_CONSOLIDATION):
            # Force sequential dependencies on `last_f`, with frequent RENAME barriers in LIMITED_CONSOLIDATION.
            if last_f and last_f in cschema:
                shp = cshapes[last_f]
                if spec.family == WorkloadFamily.LIMITED_CONSOLIDATION and rng.random() < 0.55:
                    dst = f"lim_r_{ren_seq}"
                    ren_seq += 1
                    used_names[cname].add(dst)
                    chosen = RenameFeatureOp(cname, last_f, dst)
                elif shp in ("int_str", "num_double", "int32", "bool", "hex_oid") and rng.random() < 0.7:
                    chosen = CastAttrOp(cname, (last_f,), _pick_cast_target(rng, [shp]))
                else:
                    dst = f"chn_r_{ren_seq}"
                    ren_seq += 1
                    used_names[cname].add(dst)
                    chosen = RenameFeatureOp(cname, last_f, dst)
            if chosen is None and existing:
                pick = existing[0]
                dst = f"chn_r_{ren_seq}"
                ren_seq += 1
                used_names[cname].add(dst)
                chosen = RenameFeatureOp(cname, pick, dst)

        if chosen is None:
            # Mixed / Multi-collection / Small / Scalability balanced generator respecting dependency hint.
            dep_prob = (
                spec.requested_dependency_density
                if spec.requested_dependency_density is not None
                else 0.35
            )
            if last_f and last_f in cschema and rng.random() < dep_prob:
                shp = cshapes[last_f]
                if shp in ("int_str", "num_double", "int32", "bool", "hex_oid") and rng.random() < 0.65:
                    chosen = CastAttrOp(cname, (last_f,), _pick_cast_target(rng, [shp]))
                else:
                    dst = f"mix_r_{ren_seq}"
                    ren_seq += 1
                    used_names[cname].add(dst)
                    chosen = RenameFeatureOp(cname, last_f, dst)

            if chosen is None:
                allowed = ["add"]
                if len(existing) >= 2:
                    allowed.append("delete")
                if existing:
                    allowed.append("rename")
                castable = [
                    f for f in existing if cshapes.get(f) in ("int_str", "num_double", "int32", "bool", "hex_oid")
                ]
                if castable:
                    allowed.append("cast")
                pick_kind = _pick_weighted_kind(rng, weights, allowed)
                if pick_kind == "add":
                    fname = f"mix_a_{add_seq}"
                    add_seq += 1
                    used_names[cname].add(fname)
                    dt, dv = rng.choice([
                        (DataType.INT, rng.randint(-5, 50)),
                        (DataType.DOUBLE, -0.0 if rng.random() < 0.25 else 2.5),
                        (DataType.BOOL, rng.choice([True, False])),
                        (DataType.STRING, str(rng.randint(1, 99))),
                        (DataType.STRING, str(rng.choice(sample_oids))),
                        (DataType.MAP, {"k": "$lit", "nz": -0.0}),
                    ])
                    chosen = AddAttrOp(cname, fname, dt, dv)
                elif pick_kind == "delete" and len(existing) >= 2:
                    w = min(spec.requested_multi_attr_width, len(existing) - 1)
                    attrs = tuple(rng.sample(existing, max(1, rng.randint(1, w))))
                    chosen = DeleteFeatureOp(cname, attrs)
                elif pick_kind == "rename" and existing:
                    src = rng.choice(existing)
                    dst = f"mix_r_{ren_seq}"
                    ren_seq += 1
                    used_names[cname].add(dst)
                    chosen = RenameFeatureOp(cname, src, dst)
                elif pick_kind == "cast" and castable:
                    f0 = rng.choice(castable)
                    shp0 = cshapes[f0]
                    compat = [
                        f for f in castable
                        if f != f0 and ((shp0 == "hex_oid" and cshapes[f] == "hex_oid") or (shp0 != "hex_oid" and cshapes[f] in ("int_str", "num_double", "int32", "bool")))
                    ]
                    w = min(spec.requested_multi_attr_width, 1 + len(compat))
                    attrs = [f0] + (rng.sample(compat, rng.randint(0, w - 1)) if w > 1 else [])
                    chosen = CastAttrOp(cname, tuple(attrs), _pick_cast_target(rng, [cshapes[a] for a in attrs]))
                else:
                    fname = f"mix_a_{add_seq}"
                    add_seq += 1
                    used_names[cname].add(fname)
                    chosen = AddAttrOp(cname, fname, DataType.INT, add_seq)

        # Record field touches & update simulated schema state
        if isinstance(chosen, AddAttrOp):
            touched_fields[cname].add(chosen.attribute)
            last_target[cname] = chosen.attribute
        elif isinstance(chosen, DeleteFeatureOp):
            touched_fields[cname].update(chosen.attributes)
            last_target[cname] = None
        elif isinstance(chosen, RenameFeatureOp):
            touched_fields[cname].update((chosen.source_attribute, chosen.target_attribute))
            last_target[cname] = chosen.target_attribute
        elif isinstance(chosen, CastAttrOp):
            touched_fields[cname].update(chosen.attributes)
            last_target[cname] = chosen.attributes[0]

        _update_sim_state(chosen, cschema, cshapes)
        ops.append(chosen)

    return ops


_ALL_SEVEN_CONFIGS: tuple[MigrationConfig, ...] = (
    MigrationConfig.B1,
    MigrationConfig.B2,
    MigrationConfig.C1,
    MigrationConfig.C2,
    MigrationConfig.C3,
    MigrationConfig.C4,
    MigrationConfig.P1,
)


def _bson_field_entry_bytes(field_name: str, value: Any) -> int:
    return len(bytes(BSON.encode({field_name: thaw_bson_value(value)}))) - 5


def _evaluate_plan_persistence_boundaries(
    docs_by_coll: Mapping[str, Sequence[Mapping[str, Any]]],
    plan: Any,
    *,
    max_bson_size: int = MONGO_MAX_BSON_SIZE,
    pipeline_intermediate_warn_bytes: int = PIPELINE_INTERMEDIATE_UNCERTAIN_BYTES,
) -> tuple[str, str | None, int, int]:
    """Evaluate persisted-document size estimates at each FrozenUpdateEntry commit boundary.

    MongoDB enforces the ``maxBsonObjectSize`` (16 MiB = 16,777,216 bytes inclusive)
    cap against documents **persisted** by each write entry (`B1`/`B2` commit per SCO
    entry; `C1` commits per contiguous run; `C2..P1` commit at the end of each fused
    pipeline entry). For collections exceeding 64 documents, full per-document boundary
    simulation is only treated as definitely feasible when a monotonic non-deleting
    addition bound (`max_init_coll + sum(positive_deltas) <= max_bson_size`) rules out
    oversized unsampled documents; otherwise sampled collections classify as
    ``"uncertain"`` so live execution establishes the true outcome.

    Returns:
        ``(status, reason, max_persisted_bytes, max_intermediate_bytes)`` where ``status``
        is one of ``"feasible"``, ``"infeasible"``, or ``"uncertain"``.
    """
    max_persisted_seen = 0
    max_intermediate_seen = 0
    live_docs: dict[str, list[tuple[dict[str, int], dict[str, int]]]] = {}
    max_init_by_coll: dict[str, int] = {}
    sampled_colls: set[str] = set()

    for cname, cdocs in docs_by_coll.items():
        all_pairs: list[tuple[dict[str, int], dict[str, int]]] = []
        coll_max_sz = 0
        for d in cdocs:
            fmap = {str(k): _bson_field_entry_bytes(str(k), v) for k, v in d.items()}
            sz = 5 + sum(fmap.values())
            if sz > coll_max_sz:
                coll_max_sz = sz
            if sz > max_persisted_seen:
                max_persisted_seen = sz
            if sz > max_intermediate_seen:
                max_intermediate_seen = sz
            if sz > max_bson_size:
                return "infeasible", "exceeds_stored_doc_16mb", max_persisted_seen, max_intermediate_seen
            all_pairs.append((dict(fmap), dict(fmap)))
        max_init_by_coll[str(cname)] = coll_max_sz
        if len(all_pairs) > 64:
            # Sample subset for definite infeasibility checks only; never treat as feasibility proof
            # unless a monotonic non-deleting addition envelope stays <= max_bson_size.
            sampled_colls.add(str(cname))
            by_shape: dict[frozenset[str], tuple[dict[str, int], dict[str, int]]] = {}
            for pair in all_pairs:
                ks = frozenset(pair[1].keys())
                prev = by_shape.get(ks)
                if prev is None or sum(pair[1].values()) > sum(prev[1].values()):
                    by_shape[ks] = pair
            top_docs = sorted(all_pairs, key=lambda p: sum(p[1].values()), reverse=True)[:16]
            seen_ids = {id(p) for p in top_docs}
            selected = list(top_docs) + [p for p in by_shape.values() if id(p) not in seen_ids]
            live_docs[str(cname)] = selected
        else:
            live_docs[str(cname)] = all_pairs or [({}, {})]

    occ_by_idx = {occ.original_index: occ for occ in plan.original_occurrences}
    uncertain_reason: str | None = None
    positive_growth_by_coll: dict[str, int] = {}
    sampled_var_cast_colls: set[str] = set()

    for cg in plan.client_calls:
        cname = cg.collection
        doc_pairs = live_docs.setdefault(cname, [({}, {})])
        coll_growth = positive_growth_by_coll.get(cname, 0)
        for entry in cg.entries:
            # Apply every logical SCO inside this single persisted entry before checking stored limits.
            for orig_idx in entry.occurrence_indices:
                op = occ_by_idx[orig_idx].to_execution_operation()
                if isinstance(op, AddAttrOp):
                    dv = resolve_add_default(op.data_type, op.default_value)
                    sz = _bson_field_entry_bytes(op.attribute, dv)
                    coll_growth += sz
                    for min_m, max_m in doc_pairs:
                        if op.attribute not in min_m:
                            min_m[op.attribute] = sz
                            max_m[op.attribute] = sz
                elif isinstance(op, DeleteFeatureOp):
                    for min_m, max_m in doc_pairs:
                        for attr in op.attributes:
                            min_m.pop(attr, None)
                            max_m.pop(attr, None)
                elif isinstance(op, RenameFeatureOp):
                    delta_name = len(op.target_attribute.encode("utf-8")) - len(
                        op.source_attribute.encode("utf-8")
                    )
                    if delta_name > 0:
                        coll_growth += delta_name
                    for min_m, max_m in doc_pairs:
                        if op.source_attribute in min_m:
                            old_min = min_m.pop(op.source_attribute)
                            old_max = max_m.pop(op.source_attribute)
                            min_m[op.target_attribute] = max(1, old_min + delta_name)
                            max_m[op.target_attribute] = max(1, old_max + delta_name)
                elif isinstance(op, CastAttrOp):
                    grp = op.target_type.canonical_group
                    for attr in op.attributes:
                        key_len = len(attr.encode("utf-8"))
                        if grp == "int32":
                            coll_growth += 1 + key_len + 1 + 4
                        elif grp in ("double", "int64"):
                            coll_growth += 1 + key_len + 1 + 8
                        elif grp == "bool":
                            coll_growth += 1 + key_len + 1 + 1
                        elif grp == "identifier":
                            coll_growth += 1 + key_len + 1 + 12
                        else:
                            coll_growth += 1 + key_len + 1 + 64
                            sampled_var_cast_colls.add(cname)
                    for min_m, max_m in doc_pairs:
                        for attr in op.attributes:
                            if attr not in min_m:
                                continue
                            key_len = len(attr.encode("utf-8"))
                            if grp == "int32":
                                lo = hi = 1 + key_len + 1 + 4
                            elif grp in ("double", "int64"):
                                lo = hi = 1 + key_len + 1 + 8
                            elif grp == "bool":
                                lo = hi = 1 + key_len + 1 + 1
                            elif grp == "identifier":
                                lo = hi = 1 + key_len + 1 + 12
                            elif grp == "string":
                                # Stringified values vary in UTF-8 length unless already large/small.
                                lo = min(min_m[attr], 1 + key_len + 1 + 5)
                                hi = max(max_m[attr], 1 + key_len + 1 + 64)
                            else:
                                lo = min(min_m[attr], 1 + key_len + 1 + 1)
                                hi = max(max_m[attr], 1 + key_len + 1 + 64)
                            min_m[attr] = lo
                            max_m[attr] = hi

                for _, max_m in doc_pairs:
                    inter_sz = 5 + sum(max_m.values())
                    if inter_sz > max_intermediate_seen:
                        max_intermediate_seen = inter_sz

            # ACTUAL PERSISTENCE BOUNDARY: check persisted doc bytes at end of this entry.
            for min_m, max_m in doc_pairs:
                p_min = 5 + sum(min_m.values())
                p_max = 5 + sum(max_m.values())
                if p_max > max_persisted_seen:
                    max_persisted_seen = p_max
                if p_min > max_bson_size:
                    return (
                        "infeasible",
                        "exceeds_stored_doc_16mb",
                        max_persisted_seen,
                        max_intermediate_seen,
                    )
                if p_max > max_bson_size and uncertain_reason is None:
                    uncertain_reason = "persisted_doc_size_uncertain_near_16mb"
        positive_growth_by_coll[cname] = coll_growth

    if uncertain_reason is not None:
        return "uncertain", uncertain_reason, max_persisted_seen, max_intermediate_seen

    for sc in sampled_colls:
        if sc in positive_growth_by_coll:
            unsampled_upper = max_init_by_coll.get(sc, 0) + positive_growth_by_coll[sc]
            if unsampled_upper > max_bson_size or (
                sc in sampled_var_cast_colls and max_init_by_coll.get(sc, 0) + 65_536 > max_bson_size
            ):
                max_persisted_seen = max(max_persisted_seen, unsampled_upper)
                max_intermediate_seen = max(max_intermediate_seen, unsampled_upper)
                return (
                    "uncertain",
                    "sampled_collection_size_uncertain",
                    max_persisted_seen,
                    max_intermediate_seen,
                )

    if max_intermediate_seen >= pipeline_intermediate_warn_bytes:
        return (
            "uncertain",
            "intermediate_pipeline_memory_uncertain",
            max_persisted_seen,
            max_intermediate_seen,
        )
    return "feasible", None, max_persisted_seen, max_intermediate_seen


def _normalize_server_limits(server_limits: Mapping[str, Any] | None) -> dict[str, int]:
    merged = dict(DEFAULT_LOCAL_SERVER_LIMITS)
    if server_limits is not None:
        for k in DEFAULT_LOCAL_SERVER_LIMITS:
            if k in server_limits and server_limits[k] is not None:
                merged[k] = int(server_limits[k])
    return merged


def _classify_feasibility(
    spec: WorkloadSpec,
    logical_schema: LogicalSchema,
    operations: Sequence[SchemaChangeOperation],
    docs_by_coll: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    server_limits: Mapping[str, Any] | None = None,
) -> tuple[str, str, dict[str, Any]]:
    limits = _normalize_server_limits(server_limits)
    max_bson_size = limits["maxBsonObjectSize"]
    stage_limit = limits["pipelineStageLimit"]

    max_single_doc_bytes = 0
    doc_encode_error: str | None = None
    for cname, cdocs in docs_by_coll.items():
        for d in cdocs:
            try:
                sz = len(bytes(BSON.encode(dict(d))))
            except InvalidDocument as exc:
                doc_encode_error = f"Initial document in {cname!r} exceeds BSON encoding limits: {exc}"
                max_single_doc_bytes = max(max_single_doc_bytes, max_bson_size + 1)
                break
            if sz > max_single_doc_bytes:
                max_single_doc_bytes = sz
        if doc_encode_error is not None:
            break

    try:
        max_script_total_bytes = len(
            bytes(BSON.encode({"operations": [_encode_op_typed(op) for op in operations]}))
        )
    except InvalidDocument:
        max_script_total_bytes = max_bson_size + 1

    extra_base: dict[str, Any] = {
        "matched_comparison_eligible": False,
        "feasible_configs": (),
        "infeasible_configs": {},
        "uncertain_configs": {},
        "max_single_doc_bytes": max_single_doc_bytes,
        "max_script_total_bytes": max_script_total_bytes,
        "per_config_max_update_entry_bytes": {},
        "per_config_max_pipeline_stages": {},
        "feasibility_policy_version": FEASIBILITY_POLICY_VERSION,
        "recorded_server_limits": dict(limits),
    }

    if spec.boundary_mode == "empty_collection":
        extra_base["infeasible_configs"] = {c.value: "empty_collection_preflight" for c in _ALL_SEVEN_CONFIGS}
        return (
            "empty_collection_preflight",
            "Intentional empty target collection for preflight rejection verification.",
            extra_base,
        )
    if spec.boundary_mode == "runtime_cast_failure":
        extra_base["infeasible_configs"] = {c.value: "expected_runtime_failure" for c in _ALL_SEVEN_CONFIGS}
        return (
            "expected_runtime_failure",
            "Intentional unconvertible value for MongoDB runtime write error telemetry.",
            extra_base,
        )
    if spec.boundary_mode == "invalid_schema_op":
        extra_base["infeasible_configs"] = {c.value: "expected_invalid_input" for c in _ALL_SEVEN_CONFIGS}
        return (
            "expected_invalid_input",
            "Intentional logical schema precondition error (zero DB writes expected).",
            extra_base,
        )

    try:
        LogicalSchemaValidator().validate_and_snapshot_sequence(logical_schema, operations)
    except Exception as exc:
        extra_base["infeasible_configs"] = {c.value: "expected_invalid_input" for c in _ALL_SEVEN_CONFIGS}
        return "expected_invalid_input", f"LogicalSchemaValidator rejected script: {exc}", extra_base

    for cname, cdocs in docs_by_coll.items():
        if cname != "untouched_keep" and len(cdocs) == 0:
            extra_base["infeasible_configs"] = {c.value: "empty_collection_preflight" for c in _ALL_SEVEN_CONFIGS}
            return (
                "empty_collection_preflight",
                f"Target collection {cname!r} has 0 documents.",
                extra_base,
            )

    if doc_encode_error is not None or max_single_doc_bytes > max_bson_size:
        extra_base["infeasible_configs"] = {c.value: "exceeds_stored_doc_16mb" for c in _ALL_SEVEN_CONFIGS}
        msg = doc_encode_error or (
            f"Initial stored document size ({max_single_doc_bytes} bytes) exceeds 16 MiB maxBsonObjectSize ({max_bson_size})."
        )
        return "exceeds_server_limit", msg, extra_base

    feasible_list: list[str] = []
    infeasible_map: dict[str, str] = {}
    uncertain_map: dict[str, str] = {}
    per_cfg_bytes: dict[str, int] = {}
    per_cfg_stages: dict[str, int] = {}

    for mcfg in _ALL_SEVEN_CONFIGS:
        p1_rep = P1Representation.PREFIX_READY if mcfg == MigrationConfig.P1 else None
        try:
            plan = build_execution_plan(
                mcfg,
                operations,
                logical_schema,
                p1_representation=p1_rep,
            )
        except Exception as exc:
            infeasible_map[mcfg.value] = f"planning_failed:{type(exc).__name__}"
            continue

        cfg_max_stages = 0
        cfg_max_bytes = 0
        cfg_fail_reason: str | None = None

        for cg in plan.client_calls:
            for entry in cg.entries:
                if not entry.is_native_modifier:
                    st_count = len(entry.update_spec)
                    if st_count > cfg_max_stages:
                        cfg_max_stages = st_count
                    if st_count > stage_limit and cfg_fail_reason is None:
                        cfg_fail_reason = "exceeds_1000_pipeline_stages"

                entry_doc = {
                    "q": entry.filter_doc,
                    "u": entry.update_spec,
                    "multi": True,
                    "upsert": entry.upsert,
                }
                try:
                    if mcfg == MigrationConfig.B2:
                        # B2 transmits individual entries inside OP_MSG Document Sequence batches (up to 48 MiB wire batch)
                        sz = len(bytes(BSON.encode(entry_doc)))
                    else:
                        sz = len(
                            bytes(
                                BSON.encode(
                                    {
                                        "update": cg.collection,
                                        "updates": [entry_doc],
                                        "ordered": cg.ordered,
                                        "$db": logical_schema.name,
                                    }
                                )
                            )
                        )
                except InvalidDocument:
                    sz = max_bson_size + 1
                if sz > cfg_max_bytes:
                    cfg_max_bytes = sz
                if sz > max_bson_size and cfg_fail_reason is None:
                    cfg_fail_reason = "exceeds_single_update_spec_16mb"

        per_cfg_stages[mcfg.value] = cfg_max_stages
        per_cfg_bytes[mcfg.value] = cfg_max_bytes

        if cfg_fail_reason is not None:
            infeasible_map[mcfg.value] = cfg_fail_reason
            continue

        b_status, b_reason, _, _ = _evaluate_plan_persistence_boundaries(
            docs_by_coll,
            plan,
            max_bson_size=max_bson_size,
        )
        if b_status == "infeasible":
            infeasible_map[mcfg.value] = str(b_reason or "exceeds_stored_doc_16mb")
        elif b_status == "uncertain":
            uncertain_map[mcfg.value] = str(b_reason or "uncertain_requires_execution")
        else:
            feasible_list.append(mcfg.value)

    extra = {
        "matched_comparison_eligible": len(feasible_list) == len(_ALL_SEVEN_CONFIGS),
        "feasible_configs": tuple(feasible_list),
        "infeasible_configs": infeasible_map,
        "uncertain_configs": uncertain_map,
        "max_single_doc_bytes": max_single_doc_bytes,
        "max_script_total_bytes": max_script_total_bytes,
        "per_config_max_update_entry_bytes": per_cfg_bytes,
        "per_config_max_pipeline_stages": per_cfg_stages,
        "feasibility_policy_version": FEASIBILITY_POLICY_VERSION,
        "recorded_server_limits": dict(limits),
    }

    if len(feasible_list) == len(_ALL_SEVEN_CONFIGS):
        return (
            "feasible",
            "Valid top-level 4-SCO workload within documented MongoDB persistence limits across all 7 configs.",
            extra,
        )
    if len(feasible_list) + len(uncertain_map) == 0:
        return (
            "exceeds_server_limit",
            f"All 7 configurations exceed server limits: {infeasible_map}",
            extra,
        )
    if not infeasible_map and uncertain_map:
        return (
            "uncertain_requires_execution",
            f"Static bounds uncertain; requires live execution: feasible={feasible_list}, uncertain={uncertain_map}.",
            extra,
        )
    return (
        "partial_config_feasible",
        f"Configuration-specific feasibility: executable={feasible_list}, uncertain={uncertain_map}, exceeded={infeasible_map}.",
        extra,
    )


def _compute_workload_actual_metrics(
    spec: WorkloadSpec,
    logical_schema: LogicalSchema,
    operations: Sequence[SchemaChangeOperation],
    docs_by_coll: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    avg_fields: float | None = None,
    miss_prop: float | None = None,
    null_prop: float | None = None,
    server_limits: Mapping[str, Any] | None = None,
) -> WorkloadActualMetrics:
    target_colls = [c for c in docs_by_coll.keys() if c != "untouched_keep"]
    feasibility_status, feasibility_notes, feas_extra = _classify_feasibility(
        spec,
        logical_schema,
        operations,
        docs_by_coll,
        server_limits=server_limits,
    )

    if feasibility_status in (
        "feasible",
        "partial_config_feasible",
        "uncertain_requires_execution",
        "empty_collection_preflight",
        "expected_runtime_failure",
    ):
        dag_nodes, dag_edges, glob_denom, glob_dens, intra_denom, intra_dens = compute_dependency_density(
            logical_schema, operations
        )
    elif feasibility_status == "exceeds_server_limit":
        try:
            dag_nodes, dag_edges, glob_denom, glob_dens, intra_denom, intra_dens = compute_dependency_density(
                logical_schema, operations
            )
        except Exception:
            n = len(operations)
            dag_nodes, dag_edges, glob_denom, glob_dens, intra_denom, intra_dens = (
                n,
                0,
                n * (n - 1) // 2 if n > 1 else 0,
                0.0,
                0,
                0.0,
            )
    else:
        n = len(operations)
        dag_nodes, dag_edges, glob_denom, glob_dens, intra_denom, intra_dens = (
            n,
            0,
            n * (n - 1) // 2 if n > 1 else 0,
            0.0,
            0,
            0.0,
        )

    op_counts = {
        "ADD": sum(1 for o in operations if isinstance(o, AddAttrOp)),
        "DELETE": sum(1 for o in operations if isinstance(o, DeleteFeatureOp)),
        "RENAME": sum(1 for o in operations if isinstance(o, RenameFeatureOp)),
        "CAST": sum(1 for o in operations if isinstance(o, CastAttrOp)),
    }
    widths = [
        len(o.attributes) if isinstance(o, (DeleteFeatureOp, CastAttrOp)) else 1
        for o in operations
    ]
    multi_ops = sum(1 for w in widths if w > 1)
    max_width = max(widths) if widths else 0

    if avg_fields is None or miss_prop is None or null_prop is None:
        doc_total = sum(len(docs_by_coll.get(c, ())) for c in target_colls)
        avg_fields = (
            round(
                sum(len(d) for c in target_colls for d in docs_by_coll.get(c, ())) / doc_total,
                4,
            )
            if doc_total > 0
            else 0.0
        )
        total_slots = 0
        miss_slots = 0
        null_slots = 0
        for c in target_colls:
            cdocs = docs_by_coll.get(c, ())
            fnames = list(logical_schema.collections[c].fields.keys()) if c in logical_schema.collections else []
            for d in cdocs:
                for fn in fnames:
                    total_slots += 1
                    if fn not in d:
                        miss_slots += 1
                    elif d[fn] is None:
                        null_slots += 1
        miss_prop = round(miss_slots / total_slots, 4) if total_slots else 0.0
        null_prop = round(null_slots / total_slots, 4) if total_slots else 0.0

    indep_supported = (
        spec.boundary_mode in (None, "empty_collection", "runtime_cast_failure", "invalid_schema_op")
    )

    return WorkloadActualMetrics(
        actual_collection_count=len(docs_by_coll),
        actual_target_collection_count=len(target_colls),
        actual_doc_count_total=sum(len(v) for v in docs_by_coll.values()),
        actual_doc_counts_by_coll={c: len(docs) for c, docs in docs_by_coll.items()},
        actual_sco_count=len(operations),
        actual_op_family_counts=op_counts,
        actual_multi_attr_op_count=multi_ops,
        actual_max_multi_attr_width=max_width,
        actual_initial_field_counts={c: len(lc.fields) for c, lc in logical_schema.collections.items()},
        actual_avg_doc_field_count=avg_fields,
        actual_missing_proportion=miss_prop,
        actual_null_proportion=null_prop,
        actual_dag_node_count=dag_nodes,
        actual_dag_edge_count=dag_edges,
        actual_dependency_denominator=glob_denom,
        actual_dependency_density=glob_dens,
        intra_collection_dependency_denominator=intra_denom,
        intra_collection_dependency_density=intra_dens,
        dependency_density_definition=CANONICAL_DEPENDENCY_DENSITY_DEFINITION,
        independent_oracle_supported=indep_supported,
        feasibility_status=feasibility_status,
        feasibility_notes=feasibility_notes,
        matched_comparison_eligible=bool(feas_extra["matched_comparison_eligible"]),
        feasible_configs=tuple(feas_extra["feasible_configs"]),
        infeasible_configs=dict(feas_extra["infeasible_configs"]),
        uncertain_configs=dict(feas_extra["uncertain_configs"]),
        max_single_doc_bytes=int(feas_extra["max_single_doc_bytes"]),
        max_script_total_bytes=int(feas_extra["max_script_total_bytes"]),
        per_config_max_update_entry_bytes=dict(feas_extra["per_config_max_update_entry_bytes"]),
        per_config_max_pipeline_stages=dict(feas_extra["per_config_max_pipeline_stages"]),
        feasibility_policy_version=str(feas_extra["feasibility_policy_version"]),
        recorded_server_limits=dict(feas_extra["recorded_server_limits"]),
    )


def recompute_workload_feasibility_for_environment(
    workload: GeneratedWorkload,
    *,
    server_limits: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Recompute feasibility cleanly for current environment limits without mutating historical bundle metadata."""
    recorded = workload.actual_metrics
    re_status, re_notes, re_extra = _classify_feasibility(
        workload.spec,
        workload.copy_logical_schema(),
        workload.operations,
        workload.copy_initial_docs_by_coll(),
        server_limits=server_limits,
    )
    return {
        "historical_recorded_feasibility": {
            "feasibility_status": recorded.feasibility_status,
            "feasibility_notes": recorded.feasibility_notes,
            "matched_comparison_eligible": recorded.matched_comparison_eligible,
            "feasible_configs": list(recorded.feasible_configs),
            "infeasible_configs": dict(recorded.infeasible_configs),
            "uncertain_configs": dict(recorded.uncertain_configs),
            "recorded_server_limits": dict(recorded.recorded_server_limits),
            "feasibility_policy_version": recorded.feasibility_policy_version,
        },
        "current_environment_feasibility": {
            "feasibility_status": re_status,
            "feasibility_notes": re_notes,
            "matched_comparison_eligible": bool(re_extra["matched_comparison_eligible"]),
            "feasible_configs": list(re_extra["feasible_configs"]),
            "infeasible_configs": dict(re_extra["infeasible_configs"]),
            "uncertain_configs": dict(re_extra["uncertain_configs"]),
            "recorded_server_limits": dict(re_extra["recorded_server_limits"]),
            "feasibility_policy_version": str(re_extra["feasibility_policy_version"]),
        },
        "environment_matches_historical": (
            recorded.feasibility_status == re_status
            and recorded.feasible_configs == tuple(re_extra["feasible_configs"])
            and recorded.infeasible_configs == dict(re_extra["infeasible_configs"])
            and recorded.uncertain_configs == dict(re_extra["uncertain_configs"])
            and recorded.recorded_server_limits == dict(re_extra["recorded_server_limits"])
        ),
    }


def generate_benchmark_workload(spec: WorkloadSpec) -> GeneratedWorkload:
    """Deterministically generate a complete reproducible benchmark workload from ``spec``."""
    target_colls = [f"coll_{i}" for i in range(spec.requested_collection_count)]
    doc_counts = _allocate_doc_counts(spec, target_colls)
    logical_schema, schema_dict, shape_dict = _build_initial_schema_and_shapes(spec, target_colls)
    docs_by_coll, avg_fields, miss_prop, null_prop = _generate_initial_documents(
        spec, target_colls, doc_counts, shape_dict
    )
    operations = _generate_operations(spec, target_colls, schema_dict, shape_dict)
    actual = _compute_workload_actual_metrics(
        spec,
        logical_schema,
        operations,
        docs_by_coll,
        avg_fields=avg_fields,
        miss_prop=miss_prop,
        null_prop=null_prop,
    )
    script_fp, dataset_fp, combined_fp = _compute_canonical_fingerprints(
        spec.database_name, logical_schema, operations, docs_by_coll, spec
    )

    return GeneratedWorkload(
        spec=spec,
        database_name=spec.database_name,
        logical_schema=logical_schema,
        operations=operations,
        initial_docs_by_coll=docs_by_coll,
        actual_metrics=actual,
        script_fingerprint=script_fp,
        dataset_fingerprint=dataset_fp,
        workload_fingerprint=combined_fp,
    )


def save_workload_bson_bundle(workload: GeneratedWorkload, directory: Path | str) -> tuple[Path, Path]:
    """Persist a generated workload using exact type-preserving BSON bytes + manifest JSON."""
    out_dir = Path(directory)
    out_dir.mkdir(parents=True, exist_ok=True)
    bson_path = out_dir / f"{workload.spec.workload_id}.bson"
    manifest_path = out_dir / f"{workload.spec.workload_id}.manifest.json"

    schema = workload.copy_logical_schema()
    schema_pairs = [
        [
            cname,
            [[fname, lf.data_type.value if lf.data_type is not None else None] for fname, lf in lcoll.fields.items()],
        ]
        for cname, lcoll in schema.collections.items()
    ]
    bundle_doc = {
        "spec": workload.spec.to_dict(),
        "database_name": workload.database_name,
        "schema_pairs": schema_pairs,
        "operations": [_encode_op_typed(op) for op in workload.operations],
        "initial_docs_by_coll": workload.copy_initial_docs_by_coll(),
        "actual_metrics": workload.actual_metrics.to_dict(),
        "fingerprints": {
            "script_fingerprint": workload.script_fingerprint,
            "dataset_fingerprint": workload.dataset_fingerprint,
            "workload_fingerprint": workload.workload_fingerprint,
        },
    }
    bson_path.write_bytes(bytes(BSON.encode(bundle_doc)))

    manifest_doc = {
        "spec": workload.spec.to_dict(),
        "database_name": workload.database_name,
        "actual_metrics": workload.actual_metrics.to_dict(),
        "fingerprints": bundle_doc["fingerprints"],
        "bson_artifact": bson_path.name,
    }
    manifest_path.write_text(json.dumps(manifest_doc, indent=2), encoding="utf-8")
    return bson_path, manifest_path


_BUNDLE_TOP_KEYS = frozenset(
    {
        "spec",
        "database_name",
        "schema_pairs",
        "operations",
        "initial_docs_by_coll",
        "actual_metrics",
        "fingerprints",
    }
)
_BUNDLE_MANIFEST_KEYS = frozenset(
    {
        "spec",
        "database_name",
        "actual_metrics",
        "fingerprints",
        "bson_artifact",
    }
)
_BUNDLE_FINGERPRINT_KEYS = frozenset(
    {
        "script_fingerprint",
        "dataset_fingerprint",
        "workload_fingerprint",
    }
)


def _is_exact_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_finite_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value))


def load_workload_bson_bundle(
    bson_path: Path | str,
    *,
    server_limits: Mapping[str, Any] | None = None,
    allow_environment_drift: bool = False,
) -> GeneratedWorkload:
    """Load and rigorously verify a persisted ``.bson`` workload artifact with full metadata integrity."""
    raw = decode_raw_bson_document(Path(bson_path).read_bytes())
    if not isinstance(raw, Mapping) or set(raw.keys()) != _BUNDLE_TOP_KEYS:
        raise ValueError(
            "Workload BSON bundle has invalid top-level keys: "
            f"expected={sorted(_BUNDLE_TOP_KEYS)}, got={sorted(raw.keys()) if isinstance(raw, Mapping) else type(raw).__name__}"
        )

    raw_spec = raw["spec"]
    expected_spec_keys = frozenset(f.name for f in fields(WorkloadSpec))
    if not isinstance(raw_spec, Mapping) or set(raw_spec.keys()) != expected_spec_keys:
        raise ValueError(
            "Workload BSON bundle spec keys mismatch: "
            f"expected={sorted(expected_spec_keys)}, got={sorted(raw_spec.keys()) if isinstance(raw_spec, Mapping) else type(raw_spec).__name__}"
        )

    spec_int_keys = (
        "dataset_seed",
        "workload_seed",
        "requested_doc_count",
        "requested_collection_count",
        "requested_sco_count",
        "requested_multi_attr_width",
        "requested_initial_field_count",
        "requested_extra_payload_fields",
        "requested_payload_string_bytes",
    )
    for k in spec_int_keys:
        if not _is_exact_int(raw_spec[k]):
            raise ValueError(f"Workload bundle spec field {k!r} must be an exact int, got {raw_spec[k]!r}.")
    for k in ("workload_id", "family", "doc_count_mode", "database_name", "description"):
        if not isinstance(raw_spec[k], str):
            raise ValueError(f"Workload bundle spec field {k!r} must be str, got {raw_spec[k]!r}.")
    if raw_spec["boundary_mode"] is not None and not isinstance(raw_spec["boundary_mode"], str):
        raise ValueError(f"Workload bundle spec field 'boundary_mode' must be str or None.")
    if not isinstance(raw_spec["include_untouched_collection"], bool):
        raise ValueError("Workload bundle spec field 'include_untouched_collection' must be bool.")
    for k in ("missing_field_proportion", "null_field_proportion"):
        if not _is_finite_number(raw_spec[k]):
            raise ValueError(f"Workload bundle spec field {k!r} must be finite float.")
    if raw_spec["requested_dependency_density"] is not None and not _is_finite_number(
        raw_spec["requested_dependency_density"]
    ):
        raise ValueError("Workload bundle spec field 'requested_dependency_density' must be finite float or None.")
    if not isinstance(raw_spec["requested_op_mix"], Mapping):
        raise ValueError("Workload bundle spec field 'requested_op_mix' must be a mapping.")

    spec = WorkloadSpec.create(
        workload_id=str(raw_spec["workload_id"]),
        family=str(raw_spec["family"]),
        dataset_seed=int(raw_spec["dataset_seed"]),
        workload_seed=int(raw_spec["workload_seed"]),
        doc_count_mode=raw_spec["doc_count_mode"],
        requested_doc_count=int(raw_spec["requested_doc_count"]),
        requested_collection_count=int(raw_spec["requested_collection_count"]),
        requested_sco_count=int(raw_spec["requested_sco_count"]),
        requested_op_mix={str(k): float(v) for k, v in raw_spec["requested_op_mix"].items()},
        requested_dependency_density=(
            float(raw_spec["requested_dependency_density"])
            if raw_spec["requested_dependency_density"] is not None
            else None
        ),
        requested_multi_attr_width=int(raw_spec["requested_multi_attr_width"]),
        requested_initial_field_count=int(raw_spec["requested_initial_field_count"]),
        requested_extra_payload_fields=int(raw_spec["requested_extra_payload_fields"]),
        requested_payload_string_bytes=int(raw_spec["requested_payload_string_bytes"]),
        missing_field_proportion=float(raw_spec["missing_field_proportion"]),
        null_field_proportion=float(raw_spec["null_field_proportion"]),
        include_untouched_collection=bool(raw_spec["include_untouched_collection"]),
        database_name=str(raw_spec["database_name"]),
        boundary_mode=raw_spec["boundary_mode"],
        description=str(raw_spec["description"]),
    )
    if not _strict_json_equal(dict(raw_spec), spec.to_dict()):
        raise ValueError(
            "Workload bundle spec values differ from canonical normalized WorkloadSpec representation."
        )

    database_name = raw["database_name"]
    if not isinstance(database_name, str) or database_name != spec.database_name:
        raise ValueError(
            f"Bundle database_name {database_name!r} disagrees with spec.database_name {spec.database_name!r}."
        )

    if not isinstance(raw["schema_pairs"], (list, tuple)):
        raise ValueError("Workload bundle 'schema_pairs' must be a sequence.")
    schema_dict: dict[str, dict[str, DataType | None]] = {}
    for pair in raw["schema_pairs"]:
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            raise ValueError(f"Malformed schema_pairs entry: {pair!r}")
        cname, field_entries = pair
        if not isinstance(cname, str) or not isinstance(field_entries, (list, tuple)):
            raise ValueError(f"Malformed schema_pairs collection entry: {pair!r}")
        fdict: dict[str, DataType | None] = {}
        for fitem in field_entries:
            if not isinstance(fitem, (list, tuple)) or len(fitem) != 2:
                raise ValueError(f"Malformed schema_pairs field entry: {fitem!r}")
            fname, dtype = fitem
            if not isinstance(fname, str) or (dtype is not None and not isinstance(dtype, str)):
                raise ValueError(f"Malformed field definition in schema_pairs: {fitem!r}")
            fdict[fname] = DataType(dtype) if dtype is not None else None
        schema_dict[cname] = fdict
    logical_schema = LogicalSchema.from_dict(database_name, schema_dict)

    if not isinstance(raw["operations"], (list, tuple)):
        raise ValueError("Workload bundle 'operations' must be a sequence.")
    operations = [_decode_op_typed(item) for item in raw["operations"]]

    if not isinstance(raw["initial_docs_by_coll"], Mapping):
        raise ValueError("Workload bundle 'initial_docs_by_coll' must be a mapping.")
    initial_docs: dict[str, list[dict[str, Any]]] = {}
    for c, docs in raw["initial_docs_by_coll"].items():
        if not isinstance(c, str) or not isinstance(docs, (list, tuple)):
            raise ValueError(f"Malformed initial_docs_by_coll entry for {c!r}.")
        initial_docs[c] = [dict(d) for d in docs]
    if set(initial_docs.keys()) != set(logical_schema.collections.keys()):
        raise ValueError(
            "Workload bundle initial_docs_by_coll keys disagree with logical_schema collections: "
            f"docs={sorted(initial_docs.keys())} vs schema={sorted(logical_schema.collections.keys())}"
        )

    raw_act = raw["actual_metrics"]
    expected_metrics_keys = frozenset(f.name for f in fields(WorkloadActualMetrics))
    if not isinstance(raw_act, Mapping) or set(raw_act.keys()) != expected_metrics_keys:
        raise ValueError(
            "Workload bundle actual_metrics keys mismatch: "
            f"expected={sorted(expected_metrics_keys)}, got={sorted(raw_act.keys()) if isinstance(raw_act, Mapping) else type(raw_act).__name__}"
        )

    # Canonical definition and policy labels MUST match exact research specification.
    if raw_act["dependency_density_definition"] != CANONICAL_DEPENDENCY_DENSITY_DEFINITION:
        raise ValueError(
            "Workload bundle dependency_density_definition mismatch: "
            f"stored={raw_act['dependency_density_definition']!r} != canonical={CANONICAL_DEPENDENCY_DENSITY_DEFINITION!r}"
        )
    if raw_act["feasibility_policy_version"] != FEASIBILITY_POLICY_VERSION:
        raise ValueError(
            "Workload bundle feasibility_policy_version mismatch: "
            f"stored={raw_act['feasibility_policy_version']!r} != canonical={FEASIBILITY_POLICY_VERSION!r}"
        )

    raw_limits = raw_act["recorded_server_limits"]
    expected_limit_keys = frozenset(DEFAULT_LOCAL_SERVER_LIMITS.keys())
    if not isinstance(raw_limits, Mapping) or set(raw_limits.keys()) != expected_limit_keys:
        raise ValueError(
            "Workload bundle recorded_server_limits keys mismatch: "
            f"expected={sorted(expected_limit_keys)}, got={sorted(raw_limits.keys()) if isinstance(raw_limits, Mapping) else type(raw_limits).__name__}"
        )
    norm_recorded_limits: dict[str, int] = {}
    for lk, lv in raw_limits.items():
        if not _is_exact_int(lv) or int(lv) <= 0:
            raise ValueError(f"Workload bundle recorded_server_limits[{lk!r}] must be positive int, got {lv!r}.")
        norm_recorded_limits[str(lk)] = int(lv)

    act_int_fields = (
        "actual_collection_count",
        "actual_target_collection_count",
        "actual_doc_count_total",
        "actual_sco_count",
        "actual_multi_attr_op_count",
        "actual_max_multi_attr_width",
        "actual_dag_node_count",
        "actual_dag_edge_count",
        "actual_dependency_denominator",
        "intra_collection_dependency_denominator",
        "max_single_doc_bytes",
        "max_script_total_bytes",
    )
    for k in act_int_fields:
        if not _is_exact_int(raw_act[k]):
            raise ValueError(f"Workload bundle actual_metrics[{k!r}] must be an exact int.")
    for k in ("independent_oracle_supported", "matched_comparison_eligible"):
        if not isinstance(raw_act[k], bool):
            raise ValueError(f"Workload bundle actual_metrics[{k!r}] must be a bool.")
    for k in (
        "actual_avg_doc_field_count",
        "actual_missing_proportion",
        "actual_null_proportion",
        "actual_dependency_density",
        "intra_collection_dependency_density",
    ):
        if not _is_finite_number(raw_act[k]):
            raise ValueError(f"Workload bundle actual_metrics[{k!r}] must be a finite number.")
    for k in ("feasibility_status", "feasibility_notes"):
        if not isinstance(raw_act[k], str):
            raise ValueError(f"Workload bundle actual_metrics[{k!r}] must be str.")

    def _int_dict(mapping_val: Any, name: str) -> dict[str, int]:
        if not isinstance(mapping_val, Mapping):
            raise ValueError(f"Workload bundle actual_metrics[{name!r}] must be a mapping.")
        out: dict[str, int] = {}
        for mk, mv in mapping_val.items():
            if not isinstance(mk, str) or not _is_exact_int(mv):
                raise ValueError(f"Workload bundle actual_metrics[{name!r}][{mk!r}] must map str -> exact int.")
            out[str(mk)] = int(mv)
        return out

    def _str_dict(mapping_val: Any, name: str) -> dict[str, str]:
        if not isinstance(mapping_val, Mapping):
            raise ValueError(f"Workload bundle actual_metrics[{name!r}] must be a mapping.")
        out: dict[str, str] = {}
        for mk, mv in mapping_val.items():
            if not isinstance(mk, str) or not isinstance(mv, str):
                raise ValueError(f"Workload bundle actual_metrics[{name!r}][{mk!r}] must map str -> str.")
            out[str(mk)] = str(mv)
        return out

    raw_fcfg = raw_act["feasible_configs"]
    if not isinstance(raw_fcfg, (list, tuple)) or not all(isinstance(x, str) for x in raw_fcfg):
        raise ValueError("Workload bundle actual_metrics['feasible_configs'] must be a list/tuple of strings.")

    stored_metrics = WorkloadActualMetrics(
        actual_collection_count=int(raw_act["actual_collection_count"]),
        actual_target_collection_count=int(raw_act["actual_target_collection_count"]),
        actual_doc_count_total=int(raw_act["actual_doc_count_total"]),
        actual_doc_counts_by_coll=_int_dict(raw_act["actual_doc_counts_by_coll"], "actual_doc_counts_by_coll"),
        actual_sco_count=int(raw_act["actual_sco_count"]),
        actual_op_family_counts=_int_dict(raw_act["actual_op_family_counts"], "actual_op_family_counts"),
        actual_multi_attr_op_count=int(raw_act["actual_multi_attr_op_count"]),
        actual_max_multi_attr_width=int(raw_act["actual_max_multi_attr_width"]),
        actual_initial_field_counts=_int_dict(raw_act["actual_initial_field_counts"], "actual_initial_field_counts"),
        actual_avg_doc_field_count=float(raw_act["actual_avg_doc_field_count"]),
        actual_missing_proportion=float(raw_act["actual_missing_proportion"]),
        actual_null_proportion=float(raw_act["actual_null_proportion"]),
        actual_dag_node_count=int(raw_act["actual_dag_node_count"]),
        actual_dag_edge_count=int(raw_act["actual_dag_edge_count"]),
        actual_dependency_denominator=int(raw_act["actual_dependency_denominator"]),
        actual_dependency_density=float(raw_act["actual_dependency_density"]),
        intra_collection_dependency_denominator=int(raw_act["intra_collection_dependency_denominator"]),
        intra_collection_dependency_density=float(raw_act["intra_collection_dependency_density"]),
        dependency_density_definition=str(raw_act["dependency_density_definition"]),
        independent_oracle_supported=bool(raw_act["independent_oracle_supported"]),
        feasibility_status=str(raw_act["feasibility_status"]),
        feasibility_notes=str(raw_act["feasibility_notes"]),
        matched_comparison_eligible=bool(raw_act["matched_comparison_eligible"]),
        feasible_configs=tuple(str(x) for x in raw_fcfg),
        infeasible_configs=_str_dict(raw_act["infeasible_configs"], "infeasible_configs"),
        uncertain_configs=_str_dict(raw_act["uncertain_configs"], "uncertain_configs"),
        max_single_doc_bytes=int(raw_act["max_single_doc_bytes"]),
        max_script_total_bytes=int(raw_act["max_script_total_bytes"]),
        per_config_max_update_entry_bytes=_int_dict(
            raw_act["per_config_max_update_entry_bytes"], "per_config_max_update_entry_bytes"
        ),
        per_config_max_pipeline_stages=_int_dict(
            raw_act["per_config_max_pipeline_stages"], "per_config_max_pipeline_stages"
        ),
        feasibility_policy_version=str(raw_act["feasibility_policy_version"]),
        recorded_server_limits=norm_recorded_limits,
    )

    historical_recomputed = _compute_workload_actual_metrics(
        spec,
        logical_schema,
        operations,
        initial_docs,
        server_limits=norm_recorded_limits,
    )
    for fld in (f.name for f in fields(WorkloadActualMetrics)):
        if getattr(stored_metrics, fld) != getattr(historical_recomputed, fld):
            raise ValueError(
                f"Workload bundle actual_metrics integrity check failed on {fld!r}: "
                f"stored={getattr(stored_metrics, fld)!r} != recomputed={getattr(historical_recomputed, fld)!r}"
            )

    current_limits = _normalize_server_limits(server_limits)
    if not allow_environment_drift and current_limits != norm_recorded_limits:
        current_recomputed = _compute_workload_actual_metrics(
            spec,
            logical_schema,
            operations,
            initial_docs,
            server_limits=current_limits,
        )
        raise ValueError(
            "Workload bundle recorded_server_limits differ from current environment limits "
            f"(recorded={norm_recorded_limits}, current={current_limits}, "
            f"current_feasibility={current_recomputed.feasibility_status!r}); "
            "pass allow_environment_drift=True to inspect historical bundles."
        )

    fps = raw["fingerprints"]
    if (
        not isinstance(fps, Mapping)
        or set(fps.keys()) != _BUNDLE_FINGERPRINT_KEYS
        or not all(isinstance(fps[k], str) and fps[k] for k in _BUNDLE_FINGERPRINT_KEYS)
    ):
        raise ValueError("Workload bundle 'fingerprints' must map the 3 canonical SHA256 hex strings.")

    return GeneratedWorkload(
        spec=spec,
        database_name=database_name,
        logical_schema=logical_schema,
        operations=operations,
        initial_docs_by_coll=initial_docs,
        actual_metrics=stored_metrics,
        script_fingerprint=str(fps["script_fingerprint"]),
        dataset_fingerprint=str(fps["dataset_fingerprint"]),
        workload_fingerprint=str(fps["workload_fingerprint"]),
    )


def _strict_json_equal(left: Any, right: Any) -> bool:
    """Recursively compare JSON/dict/list structures with exact scalar type preservation (bool != int)."""
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is bool and type(right) is bool and left is right
    if isinstance(left, int) and isinstance(right, int):
        return left == right
    if isinstance(left, float) and isinstance(right, float):
        if math.isnan(left) or math.isnan(right):
            return False
        return left == right and math.copysign(1.0, left) == math.copysign(1.0, right)
    if type(left) is not type(right):
        return False
    if isinstance(left, Mapping):
        if set(left.keys()) != set(right.keys()):
            return False
        return all(_strict_json_equal(left[k], right[k]) for k in left.keys())
    if isinstance(left, list):
        if len(left) != len(right):
            return False
        return all(_strict_json_equal(a, b) for a, b in zip(left, right))
    return left == right


def verify_workload_bundle_consistency(
    bson_path: Path | str,
    manifest_path: Path | str | None = None,
    *,
    server_limits: Mapping[str, Any] | None = None,
    allow_environment_drift: bool = False,
) -> GeneratedWorkload:
    """Verify full consistency between a ``.bson`` workload artifact and its ``.manifest.json``."""
    bp = Path(bson_path)
    mp = Path(manifest_path) if manifest_path is not None else bp.with_suffix(".manifest.json")
    workload = load_workload_bson_bundle(
        bp,
        server_limits=server_limits,
        allow_environment_drift=allow_environment_drift,
    )
    manifest = json.loads(mp.read_text(encoding="utf-8"))
    if not isinstance(manifest, Mapping) or set(manifest.keys()) != _BUNDLE_MANIFEST_KEYS:
        raise ValueError(
            f"Workload manifest {mp} has invalid keys: "
            f"expected={sorted(_BUNDLE_MANIFEST_KEYS)}, got={sorted(manifest.keys()) if isinstance(manifest, Mapping) else type(manifest).__name__}"
        )
    if not _strict_json_equal(manifest["bson_artifact"], bp.name):
        raise ValueError(
            f"Workload manifest bson_artifact {manifest['bson_artifact']!r} != {bp.name!r}."
        )
    if not _strict_json_equal(manifest["database_name"], workload.database_name):
        raise ValueError(
            f"Workload manifest database_name {manifest['database_name']!r} != {workload.database_name!r}."
        )
    if not _strict_json_equal(manifest["spec"], workload.spec.to_dict()):
        raise ValueError("Workload manifest 'spec' disagrees (value or type) with verified .bson bundle spec.")
    if not _strict_json_equal(manifest["actual_metrics"], workload.actual_metrics.to_dict()):
        raise ValueError("Workload manifest 'actual_metrics' disagrees (value or type) with verified .bson bundle metrics.")
    expected_fps = {
        "script_fingerprint": workload.script_fingerprint,
        "dataset_fingerprint": workload.dataset_fingerprint,
        "workload_fingerprint": workload.workload_fingerprint,
    }
    if not _strict_json_equal(manifest["fingerprints"], expected_fps):
        raise ValueError("Workload manifest 'fingerprints' disagrees (value or type) with verified .bson bundle fingerprints.")
    return workload


def build_k1_control_spec(
    *,
    workload_id: str = "CTRL_K1",
    dataset_seed: int = 3401,
    doc_count: int = 12,
) -> WorkloadSpec:
    """Structural control preset K1 (4 SCOs on 1 collection where C4 saves 1 stage vs P1)."""
    return WorkloadSpec.create(
        workload_id=workload_id,
        family=WorkloadFamily.K1_CONTROL,
        dataset_seed=dataset_seed,
        workload_seed=dataset_seed,
        doc_count_mode="per_collection",
        requested_doc_count=doc_count,
        requested_collection_count=1,
        requested_sco_count=4,
        requested_initial_field_count=5,
        description="Structural control K1 (C4=4 vs P1=5 pipeline stages).",
    )


def build_k2_control_spec(
    *,
    workload_id: str = "CTRL_K2",
    dataset_seed: int = 3402,
    doc_count: int = 12,
) -> WorkloadSpec:
    """Structural control preset K2 (6 SCOs on 1 collection where P1 saves 1 stage vs C4)."""
    return WorkloadSpec.create(
        workload_id=workload_id,
        family=WorkloadFamily.K2_CONTROL,
        dataset_seed=dataset_seed,
        workload_seed=dataset_seed,
        doc_count_mode="per_collection",
        requested_doc_count=doc_count,
        requested_collection_count=1,
        requested_sco_count=6,
        requested_initial_field_count=5,
        description="Structural control K2 (P1=5 vs C4=6 pipeline stages).",
    )


def build_smoke_workload_specs() -> tuple[WorkloadSpec, ...]:
    """Return 3 small contrasting smoke workload specs for infrastructure verification ONLY."""
    return (
        WorkloadSpec.create(
            workload_id="SMK_A_INDEP",
            family=WorkloadFamily.INDEPENDENT,
            dataset_seed=34101,
            workload_seed=34201,
            doc_count_mode="per_collection",
            requested_doc_count=12,
            requested_collection_count=2,
            requested_sco_count=10,
            requested_multi_attr_width=2,
            include_untouched_collection=True,
            description="Small independent workload (smoke verification only).",
        ),
        WorkloadSpec.create(
            workload_id="SMK_C_MIXED",
            family=WorkloadFamily.MIXED_DEPENDENCIES,
            dataset_seed=34102,
            workload_seed=34202,
            doc_count_mode="total",
            requested_doc_count=24,
            requested_collection_count=2,
            requested_sco_count=12,
            requested_dependency_density=0.5,
            requested_multi_attr_width=2,
            description="Small mixed dependency workload (smoke verification only).",
        ),
        WorkloadSpec.create(
            workload_id="SMK_D_MULTI",
            family=WorkloadFamily.MULTI_COLLECTION_INTERLEAVED,
            dataset_seed=34103,
            workload_seed=34203,
            doc_count_mode="per_collection",
            requested_doc_count=10,
            requested_collection_count=3,
            requested_sco_count=12,
            requested_dependency_density=0.35,
            description="Small interleaved multi-collection workload (smoke verification only).",
        ),
    )


def build_smoke_boundary_specs() -> tuple[WorkloadSpec, ...]:
    """Return negative and server-limit boundary control specs for separate runner verification."""
    return (
        WorkloadSpec.create(
            workload_id="BND_EMPTY_PREFLIGHT",
            family=WorkloadFamily.SMALL_OVERHEAD,
            dataset_seed=34901,
            workload_seed=34901,
            requested_doc_count=0,
            requested_collection_count=1,
            requested_sco_count=3,
            boundary_mode="empty_collection",
            description="Empty target collection boundary control (expected preflight abort, 0 writes).",
        ),
        WorkloadSpec.create(
            workload_id="BND_RUNTIME_CAST",
            family=WorkloadFamily.SMALL_OVERHEAD,
            dataset_seed=34902,
            workload_seed=34902,
            requested_doc_count=6,
            requested_collection_count=1,
            requested_sco_count=1,
            boundary_mode="runtime_cast_failure",
            description="Unconvertible runtime string $convert boundary control (wire error capture).",
        ),
        WorkloadSpec.create(
            workload_id="BND_EXCEEDS_STAGES",
            family=WorkloadFamily.SCALABLE_POPULATION,
            dataset_seed=34903,
            workload_seed=34903,
            requested_doc_count=4,
            requested_collection_count=1,
            requested_sco_count=1010,
            boundary_mode="exceeds_stage_limit",
            description="Exceeds local 1,000-stage pipeline limit (feasibility boundary classification).",
        ),
    )

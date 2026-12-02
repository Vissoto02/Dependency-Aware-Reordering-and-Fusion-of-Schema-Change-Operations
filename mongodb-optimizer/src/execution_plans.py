"""Immutable reusable execution plans, unified orchestration, and pre-write C2 fallback (Phase 3.2A–3.2C).

Provides:
- Canonical immutable logical schema snapshots (`FrozenLogicalSchema`,
  `FrozenLogicalCollection`, `FrozenLogicalField`).
- Canonical BSON-backed immutable command payloads (`FrozenUpdateEntry`,
  `ClientCallGroup`, `ReusableExecutionPlan`) that materialize detached
  driver-compatible objects on every read or dispatch.
- Unified seven-configuration orchestration (`MigrationConfig.B1..P1`,
  `build_execution_plan`, `verify_execution_plan`, `execute_execution_plan`,
  `execute_migration`, and `ExecutionPlanExecutor`).
- Verified pre-write fallback from C4 / P1 (`explicit_dag` and `prefix_ready`)
  on `ReorderedScheduleSchemaRejectionError` to a freshly reconstructed and
  verified C2 plan with explicit requested-vs-actual metadata.
- Pre-dispatch trust-boundary verification (`verify_execution_plan`) preventing
  tampered, substituted, wrong-database, or inconsistent candidate plans from
  dispatching migration writes.
- Adapted Orion-style B2 ordered bulk execution (`MigrationConfig.B2`,
  `build_b2_execution_plan`, `execute_b2_migration`, `OrderedBulkExecutor`).
"""

from __future__ import annotations

import math
import time
import weakref
from dataclasses import dataclass
from enum import Enum
from types import MappingProxyType
from typing import Any, Mapping, Sequence

from bson import BSON
from pymongo import UpdateMany
from pymongo.database import Database
from pymongo.errors import (
    BulkWriteError,
    OperationFailure,
    PyMongoError,
    WriteConcernError,
    WriteError,
)

from .bson_equivalence import BsonOracleError, decode_raw_bson_document
from .dependency import (
    DependencyAnalysisError,
    DependencyGraph,
    build_dependency_graph,
    verify_dependency_order_graph_free,
    verify_dependency_order_preserved,
    verify_occurrence_sequence,
)
from .fusion_feasibility import FusionRejectionError, build_fused_pipeline
from .generator import generate_mongodb_operation
from .grouping import count_occurrence_displacements, stable_group_by_collection
from .occurrences import (
    IndexedOccurrence,
    _guard_frozen_dataclass_reinit,
    capture_operation_snapshot,
    operation_snapshots_equal,
)
from .operations import SchemaChangeOperation
from .policy_check import (
    PolicyVerificationEvidence,
    canonical_schema_signature,
    create_planning_attempt,
    occurrence_tuples_equal,
    planning_attempt_scope,
    verify_candidate_policy_independently,
)
from .scheduler import (
    C4ScheduleResult,
    P1Representation,
    PrefixReadyScheduleResult,
    ReorderedScheduleSchemaRejectionError,
    ScheduleResult,
    _AuthenticRevalidationRejection,
    _consume_authentic_revalidation_rejection,
    _purge_attempt_rejections,
    schedule_c4_rolling_barrier,
    schedule_operations,
    schedule_operations_prefix_ready,
)
from .schema import (
    LogicalCollection,
    LogicalField,
    LogicalSchema,
    LogicalSchemaValidator,
    SchemaValidationError,
    UnsupportedOperationError,
    validate_collection_name,
    validate_top_level_field_name,
)
from .stage_consolidation import ConsolidationDecision, consolidate_pipeline_stages
from .types import DataType, frozen_bson_value_equals, validate_declared_add_type

FALLBACK_REASON_PREFIX = "reordered_schedule_schema_revalidation_rejected"


def _format_fallback_reason(config_label: str, detail: str) -> str:
    """Format canonical expected-rejection fallback provenance string."""
    clean = detail.strip() or "post-reorder logical schema revalidation rejected"
    return f"{FALLBACK_REASON_PREFIX}[{config_label}]: {clean}"


class MigrationConfig(str, Enum):
    """Active research execution configuration identifiers (Document 10 Section 18)."""

    B1 = "B1"
    B2 = "B2"
    C1 = "C1"
    C2 = "C2"
    C3 = "C3"
    C4 = "C4"
    P1 = "P1"


class DispatchMode(str, Enum):
    """PyMongo write dispatch primitive per client call group."""

    UPDATE_MANY = "update_many"
    BULK_WRITE_ORDERED = "bulk_write_ordered"


class PlanIntegrityError(DependencyAnalysisError):
    """Raised when an execution plan fails provenance, schema, command, or policy checks."""


def _encode_bson_wrapper(value: Any) -> bytes:
    """Serialize any BSON value inside a single-field wire document."""
    return bytes(BSON.encode({"v": value}))


def _decode_bson_wrapper(raw_bytes: bytes, *, path: str) -> Any:
    """Decode fresh detached BSON objects directly from immutable wire bytes."""
    doc = decode_raw_bson_document(raw_bytes, path=path, check_duplicate_keys=True)
    if list(doc.keys()) != ["v"]:
        raise PlanIntegrityError(f"Corrupt BSON command wrapper keys at {path}.")
    return doc["v"]


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class FrozenLogicalField:
    """Immutable snapshot of one logical top-level field declaration."""

    name: str
    data_type: DataType | None

    def __post_init__(self) -> None:
        validate_top_level_field_name(
            self.name,
            validation_error_cls=SchemaValidationError,
            unsupported_error_cls=SchemaValidationError,
        )
        try:
            validate_declared_add_type(self.data_type)
        except ValueError as exc:
            raise SchemaValidationError(str(exc)) from exc


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class FrozenLogicalCollection:
    """Immutable snapshot of one logical collection and its field declarations."""

    name: str
    field_specs: tuple[FrozenLogicalField, ...]

    def __post_init__(self) -> None:
        validate_collection_name(
            self.name,
            validation_error_cls=SchemaValidationError,
            unsupported_error_cls=SchemaValidationError,
        )
        if type(self.field_specs) is not tuple:
            raise TypeError("FrozenLogicalCollection.field_specs must be a tuple.")
        seen: set[str] = set()
        field_map: dict[str, FrozenLogicalField] = {}
        for fspec in self.field_specs:
            if not isinstance(fspec, FrozenLogicalField):
                raise TypeError("FrozenLogicalCollection entries must be FrozenLogicalField.")
            if fspec.name in seen:
                raise SchemaValidationError(
                    f"Duplicate logical field {fspec.name!r} in collection {self.name!r}."
                )
            seen.add(fspec.name)
            field_map[fspec.name] = fspec
        object.__setattr__(self, "_fields_proxy", MappingProxyType(field_map))

    @property
    def fields(self) -> Mapping[str, FrozenLogicalField]:
        return object.__getattribute__(self, "_fields_proxy")

    def has_field(self, field_name: str) -> bool:
        return field_name in self.fields

    def _canonical_fields(self) -> tuple[tuple[str, DataType | None], ...]:
        return tuple(sorted((f.name, f.data_type) for f in self.field_specs))

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, FrozenLogicalCollection):
            return False
        return (
            self.name == other.name
            and self._canonical_fields() == other._canonical_fields()
        )

    def __hash__(self) -> int:
        return hash((self.name, self._canonical_fields()))

    def to_logical_collection(self) -> LogicalCollection:
        return LogicalCollection(
            name=self.name,
            fields={
                f.name: LogicalField(name=f.name, data_type=f.data_type)
                for f in self.field_specs
            },
        )


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class FrozenLogicalSchema:
    """Immutable snapshot of a LogicalSchema that detaches mutable copies on request."""

    name: str
    collection_specs: tuple[FrozenLogicalCollection, ...]

    def __post_init__(self) -> None:
        if type(self.name) is not str or not self.name or self.name.strip() != self.name:
            raise SchemaValidationError("FrozenLogicalSchema.name must be a non-empty string.")
        if type(self.collection_specs) is not tuple:
            raise TypeError("FrozenLogicalSchema.collection_specs must be a tuple.")
        seen: set[str] = set()
        coll_map: dict[str, FrozenLogicalCollection] = {}
        for cspec in self.collection_specs:
            if not isinstance(cspec, FrozenLogicalCollection):
                raise TypeError(
                    "FrozenLogicalSchema entries must be FrozenLogicalCollection."
                )
            if cspec.name in seen:
                raise SchemaValidationError(
                    f"Duplicate logical collection {cspec.name!r} in schema."
                )
            seen.add(cspec.name)
            coll_map[cspec.name] = cspec
        object.__setattr__(self, "_collections_proxy", MappingProxyType(coll_map))

    @property
    def collections(self) -> Mapping[str, FrozenLogicalCollection]:
        return object.__getattribute__(self, "_collections_proxy")

    def _canonical_collections(
        self,
    ) -> tuple[tuple[str, tuple[tuple[str, DataType | None], ...]], ...]:
        return tuple(
            sorted((c.name, c._canonical_fields()) for c in self.collection_specs)
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, FrozenLogicalSchema):
            return False
        return (
            self.name == other.name
            and self._canonical_collections() == other._canonical_collections()
        )

    def __hash__(self) -> int:
        return hash((self.name, self._canonical_collections()))

    @classmethod
    def from_logical_schema(cls, schema: LogicalSchema) -> FrozenLogicalSchema:
        if not isinstance(schema, LogicalSchema):
            raise TypeError(f"Expected LogicalSchema, got {type(schema).__name__}.")
        colls: list[FrozenLogicalCollection] = []
        for dict_key, coll in schema.collections.items():
            if not isinstance(coll, LogicalCollection):
                raise TypeError("LogicalSchema.collections values must be LogicalCollection.")
            if coll.name != dict_key:
                raise SchemaValidationError(
                    f"Collection key {dict_key!r} does not match LogicalCollection.name {coll.name!r}."
                )
            fields: list[FrozenLogicalField] = []
            for fkey, lfield in coll.fields.items():
                if not isinstance(lfield, LogicalField):
                    raise TypeError("LogicalCollection.fields values must be LogicalField.")
                if lfield.name != fkey:
                    raise SchemaValidationError(
                        f"Field key {fkey!r} does not match LogicalField.name {lfield.name!r}."
                    )
                fields.append(FrozenLogicalField(name=lfield.name, data_type=lfield.data_type))
            colls.append(FrozenLogicalCollection(name=coll.name, field_specs=tuple(fields)))
        return cls(name=schema.name, collection_specs=tuple(colls))

    def to_logical_schema(self) -> LogicalSchema:
        return LogicalSchema(
            name=self.name,
            collections={c.name: c.to_logical_collection() for c in self.collection_specs},
        )


def _assert_frozen_schemas_equal(
    actual: FrozenLogicalSchema,
    expected: FrozenLogicalSchema,
    *,
    context: str,
) -> None:
    """Enforce exact database name, collection names, field sets, and types."""
    if actual.name != expected.name:
        raise PlanIntegrityError(
            f"{context}: database schema identity mismatch "
            f"({actual.name!r} != {expected.name!r})."
        )
    if sorted(actual.collections.keys()) != sorted(expected.collections.keys()):
        raise PlanIntegrityError(
            f"{context}: schema collection set mismatch "
            f"({sorted(actual.collections)} != {sorted(expected.collections)})."
        )
    for cname, ecoll in expected.collections.items():
        acoll = actual.collections[cname]
        if sorted(acoll.fields.keys()) != sorted(ecoll.fields.keys()):
            raise PlanIntegrityError(
                f"{context}: schema field mismatch on {cname!r} "
                f"({sorted(acoll.fields)} != {sorted(ecoll.fields)})."
            )
        for fname, efield in ecoll.fields.items():
            atype = acoll.fields[fname].data_type
            if atype is not efield.data_type:
                raise PlanIntegrityError(
                    f"{context}: schema type mismatch on {cname}.{fname} "
                    f"({atype!r} != {efield.data_type!r})."
                )


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class FrozenUpdateEntry:
    """Canonical immutable BSON-backed representation of one MongoDB update entry."""

    collection: str
    occurrence_indices: tuple[int, ...]
    is_native_modifier: bool
    upsert: bool
    filter_bson: bytes
    update_bson: bytes
    logical_op_count: int
    stages_before_consolidation: int
    stages_after_consolidation: int
    consolidated_decisions: tuple[ConsolidationDecision, ...] = ()

    def __post_init__(self) -> None:
        validate_collection_name(
            self.collection,
            validation_error_cls=PlanIntegrityError,
            unsupported_error_cls=PlanIntegrityError,
        )
        if type(self.occurrence_indices) is not tuple or not self.occurrence_indices:
            raise PlanIntegrityError(
                "FrozenUpdateEntry.occurrence_indices must be a non-empty tuple of ints."
            )
        for idx in self.occurrence_indices:
            if type(idx) is not int or idx < 0:
                raise PlanIntegrityError(f"Invalid occurrence index in update entry: {idx!r}.")
        if len(set(self.occurrence_indices)) != len(self.occurrence_indices):
            raise PlanIntegrityError("Duplicate occurrence_indices in single FrozenUpdateEntry.")
        if type(self.is_native_modifier) is not bool or type(self.upsert) is not bool:
            raise PlanIntegrityError("is_native_modifier and upsert must be exact bools.")
        if type(self.filter_bson) is not bytes or type(self.update_bson) is not bytes:
            raise PlanIntegrityError("filter_bson and update_bson must be exact bytes.")
        if (
            type(self.logical_op_count) is not int
            or self.logical_op_count != len(self.occurrence_indices)
        ):
            raise PlanIntegrityError(
                "logical_op_count must equal len(occurrence_indices)."
            )
        if (
            type(self.stages_before_consolidation) is not int
            or type(self.stages_after_consolidation) is not int
            or self.stages_before_consolidation < 0
            or self.stages_after_consolidation < 0
        ):
            raise PlanIntegrityError("Stage counts on FrozenUpdateEntry must be non-negative ints.")
        if type(self.consolidated_decisions) is not tuple:
            raise PlanIntegrityError("consolidated_decisions must be a tuple.")
        for dec in self.consolidated_decisions:
            if type(dec) is not ConsolidationDecision:
                raise PlanIntegrityError(
                    "FrozenUpdateEntry.consolidated_decisions entries must be ConsolidationDecision instances."
                )

        try:
            decoded_filter = _decode_bson_wrapper(self.filter_bson, path="entry.filter")
            decoded_update = _decode_bson_wrapper(self.update_bson, path="entry.update")
        except BsonOracleError as exc:
            raise PlanIntegrityError(f"Invalid BSON payload in FrozenUpdateEntry: {exc}") from exc

        if type(decoded_filter) is not dict:
            raise PlanIntegrityError("FrozenUpdateEntry filter must decode to a BSON document.")

        if self.is_native_modifier:
            if type(decoded_update) is not dict or not decoded_update:
                raise PlanIntegrityError(
                    "Native modifier entry update_bson must decode to a non-empty dict."
                )
            if (
                self.stages_before_consolidation != 0
                or self.stages_after_consolidation != 0
            ):
                raise PlanIntegrityError(
                    "Native modifier update entries must contribute 0 aggregation pipeline stages."
                )
        else:
            if type(decoded_update) is not list or not decoded_update:
                raise PlanIntegrityError(
                    "Pipeline update entry update_bson must decode to a non-empty list of stages."
                )
            for st_idx, stage in enumerate(decoded_update):
                if type(stage) is not dict or len(stage) != 1:
                    raise PlanIntegrityError(
                        f"Pipeline stage[{st_idx}] must be a single-operator BSON document."
                    )
            if self.stages_after_consolidation != len(decoded_update):
                raise PlanIntegrityError(
                    "stages_after_consolidation must match decoded pipeline stage count."
                )
            if self.stages_before_consolidation < self.stages_after_consolidation:
                raise PlanIntegrityError(
                    "stages_before_consolidation cannot be less than stages_after_consolidation."
                )

    @classmethod
    def from_command(
        cls,
        *,
        collection: str,
        occurrence_indices: tuple[int, ...],
        filter_doc: dict[str, Any],
        update_spec: dict[str, Any] | list[dict[str, Any]],
        upsert: bool,
        is_native_modifier: bool,
        stages_before_consolidation: int,
        stages_after_consolidation: int,
        consolidated_decisions: tuple[ConsolidationDecision, ...] = (),
    ) -> FrozenUpdateEntry:
        if type(filter_doc) is not dict:
            raise PlanIntegrityError("Command filter_doc must be an exact dict.")
        return cls(
            collection=collection,
            occurrence_indices=occurrence_indices,
            is_native_modifier=is_native_modifier,
            upsert=upsert,
            filter_bson=_encode_bson_wrapper(filter_doc),
            update_bson=_encode_bson_wrapper(update_spec),
            logical_op_count=len(occurrence_indices),
            stages_before_consolidation=stages_before_consolidation,
            stages_after_consolidation=stages_after_consolidation,
            consolidated_decisions=consolidated_decisions,
        )

    @property
    def filter_doc(self) -> dict[str, Any]:
        val = _decode_bson_wrapper(self.filter_bson, path=f"{self.collection}.filter")
        assert isinstance(val, dict)
        return val

    @property
    def update_spec(self) -> dict[str, Any] | list[dict[str, Any]]:
        val = _decode_bson_wrapper(self.update_bson, path=f"{self.collection}.update")
        assert isinstance(val, (dict, list))
        return val

    def to_update_many(self) -> UpdateMany:
        """Materialize a fresh detached PyMongo UpdateMany request from immutable BSON bytes."""
        return UpdateMany(self.filter_doc, self.update_spec, upsert=self.upsert)


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class ClientCallGroup:
    """One immutable ordered client API call (single update_many or ordered bulk_write)."""

    call_index: int
    collection: str
    dispatch_mode: DispatchMode
    ordered: bool
    entries: tuple[FrozenUpdateEntry, ...]

    def __post_init__(self) -> None:
        if type(self.call_index) is not int or self.call_index < 0:
            raise PlanIntegrityError(f"Invalid ClientCallGroup call_index: {self.call_index!r}.")
        validate_collection_name(
            self.collection,
            validation_error_cls=PlanIntegrityError,
            unsupported_error_cls=PlanIntegrityError,
        )
        if not isinstance(self.dispatch_mode, DispatchMode):
            raise PlanIntegrityError("dispatch_mode must be a DispatchMode enum.")
        if type(self.ordered) is not bool:
            raise PlanIntegrityError("ClientCallGroup.ordered must be an exact bool.")
        expected_ordered = self.dispatch_mode == DispatchMode.BULK_WRITE_ORDERED
        if self.ordered is not expected_ordered:
            raise PlanIntegrityError(
                f"Inconsistent ordered={self.ordered!r} for dispatch_mode={self.dispatch_mode.value!r}."
            )
        if type(self.entries) is not tuple or not self.entries:
            raise PlanIntegrityError("ClientCallGroup.entries must be a non-empty tuple.")
        if self.dispatch_mode == DispatchMode.UPDATE_MANY and len(self.entries) != 1:
            raise PlanIntegrityError("UPDATE_MANY client call must hold exactly 1 update entry.")
        for entry in self.entries:
            if not isinstance(entry, FrozenUpdateEntry):
                raise PlanIntegrityError("ClientCallGroup entries must be FrozenUpdateEntry.")
            if entry.collection != self.collection:
                raise PlanIntegrityError(
                    f"Entry collection {entry.collection!r} mismatches call collection {self.collection!r}."
                )

    @property
    def occurrence_indices(self) -> tuple[int, ...]:
        return tuple(idx for entry in self.entries for idx in entry.occurrence_indices)

    def to_bulk_operations(self) -> list[UpdateMany]:
        """Materialize fresh detached PyMongo UpdateMany objects for ordered bulk dispatch."""
        return [entry.to_update_many() for entry in self.entries]


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class PlanAccounting:
    """Separated structural accounting for a planned migration execution."""

    logical_sco_count: int
    target_collection_count: int
    contiguous_run_count: int
    planned_client_call_count: int
    planned_update_entry_count: int
    native_modifier_entry_count: int
    pipeline_update_entry_count: int
    aggregation_stages_before_consolidation: int
    aggregation_stage_count: int
    aggregation_stages_eliminated: int
    displaced_occurrence_count: int
    fused_operation_count: int
    dag_node_count: int = 0
    dag_edge_count: int = 0
    planning_time_ms: float = 0.0

    def __post_init__(self) -> None:
        int_fields = (
            "logical_sco_count",
            "target_collection_count",
            "contiguous_run_count",
            "planned_client_call_count",
            "planned_update_entry_count",
            "native_modifier_entry_count",
            "pipeline_update_entry_count",
            "aggregation_stages_before_consolidation",
            "aggregation_stage_count",
            "aggregation_stages_eliminated",
            "displaced_occurrence_count",
            "fused_operation_count",
            "dag_node_count",
            "dag_edge_count",
        )
        for fname in int_fields:
            val = getattr(self, fname)
            if type(val) is not int or val < 0:
                raise PlanIntegrityError(f"PlanAccounting.{fname} must be a non-negative int.")
        if not isinstance(self.planning_time_ms, (int, float)) or not math.isfinite(
            float(self.planning_time_ms)
        ):
            raise PlanIntegrityError("PlanAccounting.planning_time_ms must be finite.")


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class ReusableExecutionPlan:
    """Immutable verified migration plan carrying detached command/schema accessors."""

    requested_config: MigrationConfig
    actual_config: MigrationConfig
    frozen_initial_schema: FrozenLogicalSchema
    original_occurrences: tuple[IndexedOccurrence, ...]
    scheduled_occurrences: tuple[IndexedOccurrence, ...]
    frozen_final_schema: FrozenLogicalSchema
    client_calls: tuple[ClientCallGroup, ...]
    accounting: PlanAccounting
    scheduler_representation: str | None = None
    fallback_used: bool = False
    fallback_reason: str | None = None
    actual_emitted_occurrence_indices: tuple[int, ...] = ()
    requested_scheduler_representation: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.requested_config, MigrationConfig) or not isinstance(
            self.actual_config, MigrationConfig
        ):
            raise PlanIntegrityError("Plan configurations must be MigrationConfig instances.")
        if not isinstance(self.frozen_initial_schema, FrozenLogicalSchema) or not isinstance(
            self.frozen_final_schema, FrozenLogicalSchema
        ):
            raise PlanIntegrityError("Plan schemas must be FrozenLogicalSchema instances.")
        for label, seq in (
            ("original_occurrences", self.original_occurrences),
            ("scheduled_occurrences", self.scheduled_occurrences),
            ("client_calls", self.client_calls),
            ("actual_emitted_occurrence_indices", self.actual_emitted_occurrence_indices),
        ):
            if type(seq) is not tuple:
                raise PlanIntegrityError(f"ReusableExecutionPlan.{label} must be a tuple.")
        if not isinstance(self.accounting, PlanAccounting):
            raise PlanIntegrityError("ReusableExecutionPlan.accounting must be PlanAccounting.")
        if type(self.fallback_used) is not bool:
            raise PlanIntegrityError("ReusableExecutionPlan.fallback_used must be an exact bool.")
        if self.fallback_reason is not None and type(self.fallback_reason) is not str:
            raise PlanIntegrityError("ReusableExecutionPlan.fallback_reason must be str or None.")
        if self.scheduler_representation is not None and type(self.scheduler_representation) is not str:
            raise PlanIntegrityError("ReusableExecutionPlan.scheduler_representation must be str or None.")
        if (
            self.requested_scheduler_representation is not None
            and type(self.requested_scheduler_representation) is not str
        ):
            raise PlanIntegrityError(
                "ReusableExecutionPlan.requested_scheduler_representation must be str or None."
            )

    @property
    def initial_schema(self) -> LogicalSchema:
        return self.frozen_initial_schema.to_logical_schema()

    @property
    def final_schema(self) -> LogicalSchema:
        return self.frozen_final_schema.to_logical_schema()

    @property
    def original_operations(self) -> tuple[SchemaChangeOperation, ...]:
        return tuple(occ.to_operation() for occ in self.original_occurrences)

    @property
    def scheduled_operations(self) -> tuple[SchemaChangeOperation, ...]:
        return tuple(occ.to_operation() for occ in self.scheduled_occurrences)

    def verify(
        self,
        *,
        expected_initial_schema: LogicalSchema | None = None,
        expected_operations: Sequence[SchemaChangeOperation | IndexedOccurrence] | None = None,
        verify_policy_schedule: bool = False,
        validator: LogicalSchemaValidator | None = None,
        expected_database_name: str | None = None,
        expected_config: MigrationConfig | None = None,
        expected_p1_representation: P1Representation | str | None = None,
        require_accepted: bool = False,
    ) -> None:
        verify_execution_plan(
            self,
            expected_initial_schema=expected_initial_schema,
            expected_operations=expected_operations,
            verify_policy_schedule=verify_policy_schedule,
            validator=validator,
            expected_database_name=expected_database_name,
            expected_config=expected_config,
            expected_p1_representation=expected_p1_representation,
            require_accepted=require_accepted,
        )


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class _GenuineFallbackEvidence:
    """Planner-minted provenance binding a genuine C2 fallback to one active attempt."""

    attempt_id: str
    requested_config: MigrationConfig
    requested_scheduler_representation: str | None
    fallback_reason: str
    revalidation_rejection: _AuthenticRevalidationRejection


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class _AcceptedPlanRecord:
    """Authoritative exact-identity admission record for a planner-created execution plan."""

    attempt_id: str
    requested_config: MigrationConfig
    actual_config: MigrationConfig
    requested_scheduler_representation: str | None
    scheduler_representation: str | None
    fallback_used: bool
    fallback_reason: str | None
    actual_emitted_occurrence_indices: tuple[int, ...]
    frozen_initial_schema: FrozenLogicalSchema
    frozen_final_schema: FrozenLogicalSchema
    policy_evidence: PolicyVerificationEvidence | None = None
    fallback_evidence: _GenuineFallbackEvidence | None = None

    def matches_plan(self, plan: ReusableExecutionPlan) -> bool:
        return (
            plan.requested_config == self.requested_config
            and plan.actual_config == self.actual_config
            and plan.requested_scheduler_representation
            == self.requested_scheduler_representation
            and plan.scheduler_representation == self.scheduler_representation
            and plan.fallback_used is self.fallback_used
            and plan.fallback_reason == self.fallback_reason
            and plan.actual_emitted_occurrence_indices
            == self.actual_emitted_occurrence_indices
            and plan.frozen_initial_schema == self.frozen_initial_schema
            and plan.frozen_final_schema == self.frozen_final_schema
        )


_ACCEPTED_PLAN_RECORDS: dict[
    int, tuple[weakref.ref[ReusableExecutionPlan], _AcceptedPlanRecord]
] = {}


def _register_accepted_plan(
    plan: ReusableExecutionPlan,
    record: _AcceptedPlanRecord,
) -> None:
    """Register a planner-admitted ReusableExecutionPlan by weakref-bound exact identity."""
    plan_id = id(plan)

    def _cleanup(
        dead_ref: weakref.ref[ReusableExecutionPlan],
        *,
        key: int = plan_id,
    ) -> None:
        slot = _ACCEPTED_PLAN_RECORDS.get(key)
        if slot is not None and slot[0] is dead_ref:
            _ACCEPTED_PLAN_RECORDS.pop(key, None)

    ref = weakref.ref(plan, _cleanup)
    _ACCEPTED_PLAN_RECORDS[plan_id] = (ref, record)


def _lookup_accepted_plan_record(
    plan: ReusableExecutionPlan,
) -> _AcceptedPlanRecord | None:
    """Look up the admission record for this exact live plan instance (never structural ==)."""
    slot = _ACCEPTED_PLAN_RECORDS.get(id(plan))
    if slot is None:
        return None
    ref, record = slot
    if ref() is not plan:
        return None
    if not record.matches_plan(plan):
        return None
    return record


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class ClientCallExecutionRecord:
    """Runtime execution outcome for one dispatched ClientCallGroup."""

    call_index: int
    collection: str
    dispatch_mode: DispatchMode
    ordered: bool
    occurrence_indices: tuple[int, ...]
    update_entry_count: int
    matched_count: int
    modified_count: int
    upserted_count: int
    upserted_ids: tuple[tuple[int, Any], ...] = ()


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class ExecutedPlanResult:
    """Result of executing a verified ReusableExecutionPlan against MongoDB."""

    plan: ReusableExecutionPlan
    initial_schema: LogicalSchema
    final_schema: LogicalSchema
    call_records: tuple[ClientCallExecutionRecord, ...]
    applied: bool = True

    @property
    def matched_counts(self) -> tuple[int, ...]:
        return tuple(r.matched_count for r in self.call_records)

    @property
    def modified_counts(self) -> tuple[int, ...]:
        return tuple(r.modified_count for r in self.call_records)

    @property
    def upserted_counts(self) -> tuple[int, ...]:
        return tuple(r.upserted_count for r in self.call_records)

    @property
    def requested_config(self) -> MigrationConfig:
        return self.plan.requested_config

    @property
    def actual_config(self) -> MigrationConfig:
        return self.plan.actual_config

    @property
    def scheduler_representation(self) -> str | None:
        return self.plan.scheduler_representation

    @property
    def requested_scheduler_representation(self) -> str | None:
        return self.plan.requested_scheduler_representation

    @property
    def fallback_used(self) -> bool:
        return self.plan.fallback_used

    @property
    def fallback_reason(self) -> str | None:
        return self.plan.fallback_reason

    @property
    def actual_emitted_occurrence_indices(self) -> tuple[int, ...]:
        return self.plan.actual_emitted_occurrence_indices

    @property
    def accounting(self) -> PlanAccounting:
        return self.plan.accounting


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class PlannedBuildMeasurement:
    """Immutable single-build planning result wrapping an accepted plan and full perf_counter_ns timing.

    Does NOT mutate or copy the wrapped accepted ``ReusableExecutionPlan``;
    ``measurement.plan`` retains exact weakref-registered object identity.
    """

    plan: ReusableExecutionPlan
    planning_time_ms: float
    planning_time_ns: int

    def __post_init__(self) -> None:
        if not isinstance(self.plan, ReusableExecutionPlan):
            raise PlanIntegrityError(
                f"PlannedBuildMeasurement.plan must be ReusableExecutionPlan, got {type(self.plan).__name__}."
            )
        if (
            type(self.planning_time_ns) is not int
            or self.planning_time_ns < 0
        ):
            raise PlanIntegrityError("planning_time_ns must be a non-negative int.")
        if (
            not isinstance(self.planning_time_ms, (int, float))
            or isinstance(self.planning_time_ms, bool)
            or not math.isfinite(float(self.planning_time_ms))
            or float(self.planning_time_ms) < 0.0
        ):
            raise PlanIntegrityError("planning_time_ms must be a finite non-negative float.")

    @property
    def requested_config(self) -> MigrationConfig:
        return self.plan.requested_config

    @property
    def actual_config(self) -> MigrationConfig:
        return self.plan.actual_config

    @property
    def requested_scheduler_representation(self) -> str | None:
        return self.plan.requested_scheduler_representation

    @property
    def scheduler_representation(self) -> str | None:
        return self.plan.scheduler_representation

    @property
    def fallback_used(self) -> bool:
        return self.plan.fallback_used

    @property
    def fallback_reason(self) -> str | None:
        return self.plan.fallback_reason

    @property
    def accounting(self) -> PlanAccounting:
        return self.plan.accounting


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class MeasuredMigrationResult:
    """Immutable Phase 3.4 timing, preflight, execution, and fallback outcome container.

    Separated intervals:
    - ``planning_time_ms``: complete single-build CPU planning through admission (None if unavailable/failed).
    - ``preflight_read_time_ms``: single preflight DB existence + nonempty read pass (None if skipped/failed/unreached).
    - ``execution_time_ms``: client-observed acknowledged execution latency including per-run admission/request
      dispatch prep, detached payload materialization, PyMongo calls, acknowledged waits, and result assembly.
    - ``end_to_end_time_ms``: exact sum ``planning_time_ms + preflight_read_time_ms + execution_time_ms`` when all
      three completed, otherwise ``None``.
    """

    status: str
    failure_phase: str | None
    error_type: str | None
    error_message: str | None
    plan: ReusableExecutionPlan | None
    execution_result: ExecutedPlanResult | None
    requested_config: MigrationConfig
    actual_config: MigrationConfig | None
    requested_scheduler_representation: str | None
    scheduler_representation: str | None
    fallback_used: bool
    fallback_reason: str | None
    accounting: PlanAccounting | None
    planning_time_ms: float | None
    preflight_read_time_ms: float | None
    execution_time_ms: float | None
    end_to_end_time_ms: float | None
    failed_phase_elapsed_ms: float | None = None
    preflight_checked_collections: tuple[str, ...] = ()
    write_concern_acknowledged: bool | None = None
    write_concern_document: tuple[tuple[str, Any], ...] = ()
    client_read_preference: str | None = None
    actual_client_api_call_count: int | None = None
    docs_matched: int | None = None
    docs_modified: int | None = None
    failed_call_index: int | None = None
    partial_completed_calls: tuple[ClientCallExecutionRecord, ...] = ()
    partial_docs_matched: int | None = None
    partial_docs_modified: int | None = None
    partial_write_error_count: int = 0
    partial_write_concern_error_count: int = 0
    partial_write_error_codes: tuple[int, ...] = ()

    @property
    def applied(self) -> bool:
        return self.status == "succeeded"


class PlanExecutionError(RuntimeError):
    """Raised when a dispatched client call fails; stops without fallback or rollback."""

    def __init__(
        self,
        *,
        config: MigrationConfig,
        failed_call_index: int,
        collection: str,
        dispatch_mode: DispatchMode,
        ordered: bool,
        failed_occurrence_indices: tuple[int, ...],
        completed_call_results: tuple[ClientCallExecutionRecord, ...],
        original_error: Exception,
        write_errors: tuple[dict[str, Any], ...] = (),
        write_concern_errors: tuple[dict[str, Any], ...] = (),
        bulk_partial_result: dict[str, Any] | None = None,
        rolled_back: bool = False,
    ) -> None:
        self.config = config
        self.failed_call_index = failed_call_index
        self.collection = collection
        self.dispatch_mode = dispatch_mode
        self.ordered = ordered
        self.failed_occurrence_indices = failed_occurrence_indices
        self.completed_call_results = completed_call_results
        self.original_error = original_error
        self.write_errors = write_errors
        self.write_concern_errors = write_concern_errors
        self.bulk_partial_result = bulk_partial_result
        self.rolled_back = rolled_back
        super().__init__(
            f"{config.value} {dispatch_mode.value} (ordered={ordered}) failed at "
            f"client call[{failed_call_index}] on {collection!r} "
            f"(occurrences={failed_occurrence_indices}); aborted remaining calls after "
            f"{len(completed_call_results)} completed call(s) (rolled_back={rolled_back}): "
            f"{original_error}"
        )


def partition_contiguous_runs(
    occurrences: Sequence[IndexedOccurrence],
) -> tuple[tuple[IndexedOccurrence, ...], ...]:
    """Partition occurrences into maximal contiguous runs sharing the same collection."""
    runs: list[list[IndexedOccurrence]] = []
    for occ in occurrences:
        if not runs or runs[-1][0].collection != occ.collection:
            runs.append([occ])
        else:
            runs[-1].append(occ)
    return tuple(tuple(run) for run in runs)


def _build_native_entry(occ: IndexedOccurrence) -> FrozenUpdateEntry:
    """Build one canonical immutable per-SCO native modifier or 1-stage pipeline entry."""
    cmd = generate_mongodb_operation(occ.to_execution_operation())
    is_native = isinstance(cmd.update_spec, dict)
    stage_count = 0 if is_native else len(cmd.update_spec)
    return FrozenUpdateEntry.from_command(
        collection=cmd.collection,
        occurrence_indices=(occ.original_index,),
        filter_doc=cmd.filter_doc,
        update_spec=cmd.update_spec,
        upsert=cmd.upsert,
        is_native_modifier=is_native,
        stages_before_consolidation=stage_count,
        stages_after_consolidation=stage_count,
    )


def _build_fused_call_entry(
    run: tuple[IndexedOccurrence, ...],
    working_schema: LogicalSchema,
    validator: LogicalSchemaValidator,
    *,
    consolidate: bool,
) -> tuple[FrozenUpdateEntry, LogicalSchema]:
    """Fuse one contiguous same-collection run into a canonical immutable pipeline entry."""
    fusion_plan, next_schema = build_fused_pipeline(
        [occ.to_operation() for occ in run],
        initial_schema=working_schema,
        validator=validator,
    )
    assert next_schema is not None
    if consolidate:
        cons = consolidate_pipeline_stages(fusion_plan.per_operation_translations)
        update_spec: list[dict[str, Any]] = cons.stages_after
        stages_before = cons.stages_before_count
        stages_after = cons.stages_after_count
        decisions = cons.decisions
    else:
        update_spec = fusion_plan.pipeline_stages
        stages_before = fusion_plan.pipeline_stage_count
        stages_after = fusion_plan.pipeline_stage_count
        decisions = ()

    entry = FrozenUpdateEntry.from_command(
        collection=fusion_plan.collection,
        occurrence_indices=tuple(occ.original_index for occ in run),
        filter_doc={},
        update_spec=update_spec,
        upsert=fusion_plan.upsert,
        is_native_modifier=False,
        stages_before_consolidation=stages_before,
        stages_after_consolidation=stages_after,
        consolidated_decisions=decisions,
    )
    return entry, next_schema


def _derive_calls_and_accounting(
    config: MigrationConfig,
    trusted_occurrences: tuple[IndexedOccurrence, ...],
    scheduled_occurrences: tuple[IndexedOccurrence, ...],
    initial_schema: LogicalSchema,
    validator: LogicalSchemaValidator,
    *,
    dag_node_count: int,
    dag_edge_count: int,
    planning_time_ms: float = 0.0,
    planning_start_ns: int | None = None,
) -> tuple[tuple[ClientCallGroup, ...], FrozenLogicalSchema, PlanAccounting]:
    """Compute canonical client calls, frozen final schema, and separated accounting."""
    runs = partition_contiguous_runs(scheduled_occurrences)
    working_schema = initial_schema.copy()
    client_calls: list[ClientCallGroup] = []

    if config == MigrationConfig.B1:
        working_schema = validator.validate_and_apply_sequence(
            initial_schema, scheduled_occurrences
        )
        for call_idx, occ in enumerate(scheduled_occurrences):
            entry = _build_native_entry(occ)
            client_calls.append(
                ClientCallGroup(
                    call_index=call_idx,
                    collection=occ.collection,
                    dispatch_mode=DispatchMode.UPDATE_MANY,
                    ordered=False,
                    entries=(entry,),
                )
            )
    elif config == MigrationConfig.B2:
        working_schema = validator.validate_and_apply_sequence(
            initial_schema, scheduled_occurrences
        )
        for call_idx, run in enumerate(runs):
            entries = tuple(_build_native_entry(occ) for occ in run)
            client_calls.append(
                ClientCallGroup(
                    call_index=call_idx,
                    collection=run[0].collection,
                    dispatch_mode=DispatchMode.BULK_WRITE_ORDERED,
                    ordered=True,
                    entries=entries,
                )
            )
    elif config in (
        MigrationConfig.C1,
        MigrationConfig.C2,
        MigrationConfig.C3,
        MigrationConfig.C4,
        MigrationConfig.P1,
    ):
        consolidate = config in (MigrationConfig.C3, MigrationConfig.C4, MigrationConfig.P1)
        for call_idx, run in enumerate(runs):
            entry, working_schema = _build_fused_call_entry(
                run, working_schema, validator, consolidate=consolidate
            )
            client_calls.append(
                ClientCallGroup(
                    call_index=call_idx,
                    collection=run[0].collection,
                    dispatch_mode=DispatchMode.UPDATE_MANY,
                    ordered=False,
                    entries=(entry,),
                )
            )
    else:  # pragma: no cover
        raise ValueError(f"Unsupported configuration: {config!r}")

    all_entries = [entry for call in client_calls for entry in call.entries]
    native_count = sum(1 for entry in all_entries if entry.is_native_modifier)
    pipeline_count = sum(1 for entry in all_entries if not entry.is_native_modifier)
    stages_before = sum(entry.stages_before_consolidation for entry in all_entries)
    stages_after = sum(entry.stages_after_consolidation for entry in all_entries)
    fused_ops = sum(max(0, entry.logical_op_count - 1) for entry in all_entries)
    distinct_colls = {occ.collection for occ in trusted_occurrences}
    frozen_final = FrozenLogicalSchema.from_logical_schema(working_schema)
    resolved_planning_ms = (
        (time.perf_counter_ns() - planning_start_ns) / 1_000_000.0
        if planning_start_ns is not None
        else planning_time_ms
    )

    accounting = PlanAccounting(
        logical_sco_count=len(trusted_occurrences),
        target_collection_count=len(distinct_colls),
        contiguous_run_count=len(runs),
        planned_client_call_count=len(client_calls),
        planned_update_entry_count=len(all_entries),
        native_modifier_entry_count=native_count,
        pipeline_update_entry_count=pipeline_count,
        aggregation_stages_before_consolidation=stages_before,
        aggregation_stage_count=stages_after,
        aggregation_stages_eliminated=stages_before - stages_after,
        displaced_occurrence_count=count_occurrence_displacements(scheduled_occurrences),
        fused_operation_count=fused_ops,
        dag_node_count=dag_node_count,
        dag_edge_count=dag_edge_count,
        planning_time_ms=resolved_planning_ms,
    )
    return tuple(client_calls), frozen_final, accounting


def _resolve_p1_representation(
    config: MigrationConfig,
    p1_representation: P1Representation | str | None,
) -> P1Representation | None:
    if config != MigrationConfig.P1:
        if p1_representation is not None:
            raise ValueError(
                f"p1_representation applies only to MigrationConfig.P1, got config={config.value!r}."
            )
        return None
    if p1_representation is None:
        return P1Representation.EXPLICIT_DAG
    if isinstance(p1_representation, P1Representation):
        return p1_representation
    try:
        return P1Representation(p1_representation)
    except ValueError as exc:
        raise ValueError(f"Unsupported p1_representation: {p1_representation!r}") from exc


def build_execution_plan(
    config: MigrationConfig,
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
    p1_representation: P1Representation | str | None = None,
) -> ReusableExecutionPlan:
    """Validate original SCOs, plan the requested configuration, and freeze payloads."""
    plan_start_ns = time.perf_counter_ns()
    if not isinstance(config, MigrationConfig):
        raise TypeError(f"Expected MigrationConfig enum, got {type(config).__name__}.")
    selected_p1_rep = _resolve_p1_representation(config, p1_representation)

    schema_validator = validator or LogicalSchemaValidator()
    frozen_initial = FrozenLogicalSchema.from_logical_schema(initial_schema)

    trusted_occurrences, expected_final_schema = (
        schema_validator.validate_and_snapshot_sequence(
            frozen_initial.to_logical_schema(), operations
        )
    )
    frozen_expected_final = FrozenLogicalSchema.from_logical_schema(expected_final_schema)

    dag_node_count = 0
    dag_edge_count = 0
    requested_scheduler_rep: str | None = (
        selected_p1_rep.value if selected_p1_rep is not None else None
    )
    actual_config = config
    actual_scheduler_rep: str | None = requested_scheduler_rep
    fallback_used = False
    fallback_reason: str | None = None
    fallback_evidence: _GenuineFallbackEvidence | None = None
    policy_evidence: PolicyVerificationEvidence | None = None

    expected_policy_label: str | None = (
        "C4"
        if config == MigrationConfig.C4
        else (
            f"P1({selected_p1_rep.value})"
            if config == MigrationConfig.P1 and selected_p1_rep is not None
            else None
        )
    )
    attempt = create_planning_attempt(
        requested_config_value=config.value,
        requested_scheduler_representation=requested_scheduler_rep,
        expected_config_label=expected_policy_label,
        initial_schema=frozen_initial.to_logical_schema(),
        expected_final_schema=expected_final_schema,
        trusted_occurrences=trusted_occurrences,
    )

    def _verify_policy_candidate(
        candidate_occurrences: Sequence[IndexedOccurrence],
        *,
        expected_label: str,
    ) -> PolicyVerificationEvidence:
        try:
            return verify_candidate_policy_independently(
                trusted_occurrences,
                candidate_occurrences,
                config_label=expected_label,
            )
        except DependencyAnalysisError as exc:
            if isinstance(exc, PlanIntegrityError):
                raise
            raise PlanIntegrityError(str(exc)) from exc

    def _build_fresh_c2_fallback(
        expected_label: str,
        exc: ReorderedScheduleSchemaRejectionError,
    ) -> tuple[tuple[IndexedOccurrence, ...], _GenuineFallbackEvidence]:
        if exc.config_label != expected_label:
            raise PlanIntegrityError(
                f"Fallback rejection config_label {exc.config_label!r} does not match "
                f"expected scheduler label {expected_label!r}."
            ) from exc
        if not isinstance(exc.original_error, SchemaValidationError) or isinstance(
            exc.original_error, (UnsupportedOperationError, ReorderedScheduleSchemaRejectionError)
        ):
            raise PlanIntegrityError(
                "Refusing C2 fallback because original_error is not an authentic "
                f"post-reorder SchemaValidationError (got {type(exc.original_error).__name__})."
            ) from exc
        auth = _consume_authentic_revalidation_rejection(
            exc,
            expected_attempt=attempt,
            expected_label=expected_label,
        )
        if auth is None:
            raise PlanIntegrityError(
                "Refusing C2 fallback because ReorderedScheduleSchemaRejectionError "
                f"for {expected_label!r} did not originate inside the active planning "
                "attempt's post-reorder schema revalidation boundary."
            ) from exc
        try:
            verified_rejected = verify_candidate_policy_independently(
                trusted_occurrences,
                auth.rejected_candidate_occurrences,
                config_label=expected_label,
            )
        except DependencyAnalysisError as p_exc:
            raise PlanIntegrityError(
                f"Rejected fallback candidate failed independent policy verification: {p_exc}"
            ) from p_exc
        if verified_rejected != auth.policy_evidence:
            raise PlanIntegrityError(
                "Rejected fallback candidate policy evidence mismatch."
            )
        grouped = stable_group_by_collection(
            trusted_occurrences,
            frozen_initial.to_logical_schema(),
            validator=schema_validator,
        )
        verify_occurrence_sequence(trusted_occurrences, grouped.grouped_occurrences)
        verify_dependency_order_graph_free(trusted_occurrences, grouped.grouped_occurrences)
        fb_reason = _format_fallback_reason(
            expected_label, auth.original_error_message or exc.reason
        )
        evidence = _GenuineFallbackEvidence(
            attempt_id=attempt.attempt_id,
            requested_config=config,
            requested_scheduler_representation=requested_scheduler_rep,
            fallback_reason=fb_reason,
            revalidation_rejection=auth,
        )
        return grouped.grouped_occurrences, evidence

    with planning_attempt_scope(attempt):
        try:
            if config in (MigrationConfig.B1, MigrationConfig.B2, MigrationConfig.C1):
                scheduled_occurrences = trusted_occurrences
            elif config in (MigrationConfig.C2, MigrationConfig.C3):
                grouped = stable_group_by_collection(
                    trusted_occurrences,
                    frozen_initial.to_logical_schema(),
                    validator=schema_validator,
                )
                verify_occurrence_sequence(trusted_occurrences, grouped.grouped_occurrences)
                verify_dependency_order_graph_free(
                    trusted_occurrences, grouped.grouped_occurrences
                )
                scheduled_occurrences = grouped.grouped_occurrences
            elif config == MigrationConfig.C4:
                try:
                    c4_res = schedule_c4_rolling_barrier(
                        trusted_occurrences,
                        frozen_initial.to_logical_schema(),
                        validator=schema_validator,
                    )
                except ReorderedScheduleSchemaRejectionError as exc:
                    scheduled_occurrences, fallback_evidence = _build_fresh_c2_fallback("C4", exc)
                    actual_config = MigrationConfig.C2
                    actual_scheduler_rep = None
                    fallback_used = True
                    fallback_reason = fallback_evidence.fallback_reason
                else:
                    if not isinstance(c4_res, C4ScheduleResult):
                        raise PlanIntegrityError(
                            f"Expected C4ScheduleResult, got {type(c4_res).__name__}."
                        )
                    if c4_res.original_occurrences:
                        verify_occurrence_sequence(
                            trusted_occurrences, c4_res.original_occurrences
                        )
                    policy_evidence = _verify_policy_candidate(
                        c4_res.scheduled_occurrences,
                        expected_label="C4",
                    )
                    _assert_frozen_schemas_equal(
                        FrozenLogicalSchema.from_logical_schema(c4_res.final_schema),
                        frozen_expected_final,
                        context="build_execution_plan(C4_scheduler_schema)",
                    )
                    scheduled_occurrences = c4_res.scheduled_occurrences
            elif config == MigrationConfig.P1:
                assert selected_p1_rep is not None
                if selected_p1_rep == P1Representation.EXPLICIT_DAG:
                    # Single explicit DAG construction happens inside schedule_operations only.
                    try:
                        sched = schedule_operations(
                            trusted_occurrences,
                            frozen_initial.to_logical_schema(),
                            validator=schema_validator,
                            raise_on_revalidation_failure=True,
                        )
                    except ReorderedScheduleSchemaRejectionError as exc:
                        scheduled_occurrences, fallback_evidence = _build_fresh_c2_fallback(
                            "P1(explicit_dag)", exc
                        )
                        actual_config = MigrationConfig.C2
                        actual_scheduler_rep = None
                        fallback_used = True
                        fallback_reason = fallback_evidence.fallback_reason
                        dag_node_count = 0
                        dag_edge_count = 0
                    else:
                        if not isinstance(sched, ScheduleResult):
                            raise PlanIntegrityError(
                                f"Expected ScheduleResult, got {type(sched).__name__}."
                            )
                        if sched.fell_back_to_original:
                            raise PlanIntegrityError(
                                "Strict P1(explicit_dag) scheduling returned fell_back_to_original=True "
                                f"unexpectedly ({sched.fallback_reason or 'no reason provided'}); "
                                "aborting without C2 fallback."
                            )
                        if sched.original_occurrences:
                            verify_occurrence_sequence(
                                trusted_occurrences, sched.original_occurrences
                            )
                        if not isinstance(sched.graph, DependencyGraph):
                            raise PlanIntegrityError(
                                f"Expected DependencyGraph on ScheduleResult, got {type(sched.graph).__name__}."
                            )
                        if (
                            sched.graph.node_count != len(trusted_occurrences)
                            or len(sched.graph.footprints) != len(trusted_occurrences)
                            or len(sched.graph.edges) != sched.graph.edge_count
                        ):
                            raise PlanIntegrityError(
                                "Explicit-DAG ScheduleResult carries inconsistent DependencyGraph metrics."
                            )
                        max_edges = len(trusted_occurrences) * (len(trusted_occurrences) - 1) // 2
                        if not (0 <= sched.graph.edge_count <= max_edges):
                            raise PlanIntegrityError(
                                f"Explicit-DAG edge count {sched.graph.edge_count} outside valid bound 0..{max_edges}."
                            )
                        if sched.graph.occurrences:
                            verify_occurrence_sequence(
                                trusted_occurrences, sched.graph.occurrences
                            )
                        verify_dependency_order_preserved(
                            sched.graph, sched.scheduled_occurrences
                        )
                        verify_dependency_order_graph_free(
                            trusted_occurrences, sched.scheduled_occurrences
                        )
                        policy_evidence = _verify_policy_candidate(
                            sched.scheduled_occurrences,
                            expected_label="P1(explicit_dag)",
                        )
                        _assert_frozen_schemas_equal(
                            FrozenLogicalSchema.from_logical_schema(sched.final_schema),
                            frozen_expected_final,
                            context="build_execution_plan(P1_explicit_dag_schema)",
                        )
                        scheduled_occurrences = sched.scheduled_occurrences
                        dag_node_count = sched.graph.node_count
                        dag_edge_count = sched.graph.edge_count
                else:
                    # Prefix-ready P1 production path: strictly graph-free (no DAG build).
                    try:
                        pref_res = schedule_operations_prefix_ready(
                            trusted_occurrences,
                            frozen_initial.to_logical_schema(),
                            validator=schema_validator,
                        )
                    except ReorderedScheduleSchemaRejectionError as exc:
                        scheduled_occurrences, fallback_evidence = _build_fresh_c2_fallback(
                            "P1(prefix_ready)", exc
                        )
                        actual_config = MigrationConfig.C2
                        actual_scheduler_rep = None
                        fallback_used = True
                        fallback_reason = fallback_evidence.fallback_reason
                    else:
                        if not isinstance(pref_res, PrefixReadyScheduleResult):
                            raise PlanIntegrityError(
                                f"Expected PrefixReadyScheduleResult, got {type(pref_res).__name__}."
                            )
                        if pref_res.original_occurrences:
                            verify_occurrence_sequence(
                                trusted_occurrences, pref_res.original_occurrences
                            )
                        policy_evidence = _verify_policy_candidate(
                            pref_res.scheduled_occurrences,
                            expected_label="P1(prefix_ready)",
                        )
                        _assert_frozen_schemas_equal(
                            FrozenLogicalSchema.from_logical_schema(pref_res.final_schema),
                            frozen_expected_final,
                            context="build_execution_plan(P1_prefix_ready_schema)",
                        )
                        scheduled_occurrences = pref_res.scheduled_occurrences
            else:  # pragma: no cover
                raise ValueError(f"Unsupported configuration: {config!r}")
        finally:
            _purge_attempt_rejections(attempt.attempt_id)

    client_calls, frozen_final, accounting = _derive_calls_and_accounting(
        actual_config,
        trusted_occurrences,
        scheduled_occurrences,
        frozen_initial.to_logical_schema(),
        schema_validator,
        dag_node_count=dag_node_count,
        dag_edge_count=dag_edge_count,
        planning_start_ns=plan_start_ns,
    )
    _assert_frozen_schemas_equal(
        frozen_final,
        frozen_expected_final,
        context=f"build_execution_plan({actual_config.value})",
    )

    plan = ReusableExecutionPlan(
        requested_config=config,
        actual_config=actual_config,
        frozen_initial_schema=frozen_initial,
        original_occurrences=trusted_occurrences,
        scheduled_occurrences=scheduled_occurrences,
        frozen_final_schema=frozen_final,
        client_calls=client_calls,
        accounting=accounting,
        scheduler_representation=actual_scheduler_rep,
        fallback_used=fallback_used,
        fallback_reason=fallback_reason,
        actual_emitted_occurrence_indices=tuple(
            occ.original_index for occ in scheduled_occurrences
        ),
        requested_scheduler_representation=requested_scheduler_rep,
    )
    pending_record = _AcceptedPlanRecord(
        attempt_id=attempt.attempt_id,
        requested_config=plan.requested_config,
        actual_config=plan.actual_config,
        requested_scheduler_representation=plan.requested_scheduler_representation,
        scheduler_representation=plan.scheduler_representation,
        fallback_used=plan.fallback_used,
        fallback_reason=plan.fallback_reason,
        actual_emitted_occurrence_indices=plan.actual_emitted_occurrence_indices,
        frozen_initial_schema=plan.frozen_initial_schema,
        frozen_final_schema=plan.frozen_final_schema,
        policy_evidence=policy_evidence,
        fallback_evidence=fallback_evidence,
    )
    _verify_execution_plan_impl(
        plan,
        expected_initial_schema=frozen_initial.to_logical_schema(),
        expected_operations=trusted_occurrences,
        expected_config=config,
        expected_p1_representation=requested_scheduler_rep,
        expected_database_name=frozen_initial.name,
        validator=schema_validator,
        require_accepted=True,
        _pending_record=pending_record,
    )
    _register_accepted_plan(plan, pending_record)
    return plan


def measure_plan_build(
    config: MigrationConfig,
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
    p1_representation: P1Representation | str | None = None,
) -> PlannedBuildMeasurement:
    """Build and admit an immutable execution plan while capturing complete single-build timing.

    Measures the entire planning path via ``time.perf_counter_ns()`` from before
    input validation and initial schema freezing through integrity verification
    and admission registration, returning an immutable wrapper around the exact
    accepted plan instance without mutating or replacing it.
    """
    t0_ns = time.perf_counter_ns()
    plan = build_execution_plan(
        config,
        operations,
        initial_schema,
        validator=validator,
        p1_representation=p1_representation,
    )
    t1_ns = time.perf_counter_ns()
    elapsed_ns = t1_ns - t0_ns
    return PlannedBuildMeasurement(
        plan=plan,
        planning_time_ms=elapsed_ns / 1_000_000.0,
        planning_time_ns=elapsed_ns,
    )


def verify_execution_plan(
    plan: ReusableExecutionPlan,
    *,
    expected_initial_schema: LogicalSchema | None = None,
    expected_operations: Sequence[SchemaChangeOperation | IndexedOccurrence] | None = None,
    verify_policy_schedule: bool = False,
    validator: LogicalSchemaValidator | None = None,
    expected_database_name: str | None = None,
    expected_config: MigrationConfig | None = None,
    expected_p1_representation: P1Representation | str | None = None,
    require_accepted: bool = False,
) -> None:
    """Strictly verify plan provenance, schema correspondence, policy, commands, and metrics."""
    _verify_execution_plan_impl(
        plan,
        expected_initial_schema=expected_initial_schema,
        expected_operations=expected_operations,
        verify_policy_schedule=verify_policy_schedule,
        validator=validator,
        expected_database_name=expected_database_name,
        expected_config=expected_config,
        expected_p1_representation=expected_p1_representation,
        require_accepted=require_accepted,
        _pending_record=None,
    )


def _verify_accepted_record_header_invariants(
    plan: ReusableExecutionPlan,
    *,
    expected_database_name: str | None = None,
    expected_config: MigrationConfig | None = None,
    expected_p1_representation: P1Representation | str | None = None,
    require_accepted: bool = False,
    _pending_record: _AcceptedPlanRecord | None = None,
) -> _AcceptedPlanRecord | None:
    """Validate plan header types, weakref admission, request correspondence, and fallback provenance."""
    if not isinstance(plan, ReusableExecutionPlan):
        raise PlanIntegrityError(
            f"Expected ReusableExecutionPlan, got {type(plan).__name__}."
        )
    if not isinstance(plan.requested_config, MigrationConfig) or not isinstance(
        plan.actual_config, MigrationConfig
    ):
        raise PlanIntegrityError("Plan requested_config and actual_config must be MigrationConfig.")
    if not isinstance(plan.frozen_initial_schema, FrozenLogicalSchema) or not isinstance(
        plan.frozen_final_schema, FrozenLogicalSchema
    ):
        raise PlanIntegrityError("Plan schemas must be FrozenLogicalSchema instances.")
    if type(plan.fallback_used) is not bool:
        raise PlanIntegrityError("Plan.fallback_used must be an exact bool.")

    accepted_record = (
        _pending_record
        if _pending_record is not None
        else _lookup_accepted_plan_record(plan)
    )
    if require_accepted and accepted_record is None:
        if plan.fallback_used:
            raise PlanIntegrityError(
                "Refusing unaccepted or fabricated fallback ReusableExecutionPlan without "
                "genuine planner-minted post-reorder schema revalidation provenance."
            )
        raise PlanIntegrityError(
            "Refusing unaccepted or copied ReusableExecutionPlan; execution accepts only "
            "live planner-admitted plan instances."
        )
    if accepted_record is not None and not accepted_record.matches_plan(plan):
        raise PlanIntegrityError(
            "Accepted plan identity record does not match ReusableExecutionPlan fields."
        )
    if accepted_record is not None:
        if plan.fallback_used and accepted_record.fallback_evidence is None:
            raise PlanIntegrityError(
                "Plan marked fallback_used=True is missing planner-minted fallback evidence."
            )
        if not plan.fallback_used and accepted_record.fallback_evidence is not None:
            raise PlanIntegrityError(
                "Non-fallback plan unexpectedly carries fallback provenance evidence."
            )

    if expected_database_name is not None:
        if plan.frozen_initial_schema.name != expected_database_name:
            raise PlanIntegrityError(
                f"verify_execution_plan(expected_database_name): database schema identity mismatch "
                f"({plan.frozen_initial_schema.name!r} != {expected_database_name!r})."
            )
        if plan.frozen_final_schema.name != expected_database_name:
            raise PlanIntegrityError(
                f"verify_execution_plan(expected_database_name): final database schema identity mismatch "
                f"({plan.frozen_final_schema.name!r} != {expected_database_name!r})."
            )
    if expected_config is not None:
        if not isinstance(expected_config, MigrationConfig):
            raise TypeError(
                f"Expected MigrationConfig for expected_config, got {type(expected_config).__name__}."
            )
        if plan.requested_config != expected_config:
            raise PlanIntegrityError(
                f"Plan requested_config {plan.requested_config.value!r} does not match "
                f"expected configuration {expected_config.value!r}."
            )
    if expected_p1_representation is not None:
        resolved_expected_rep = _resolve_p1_representation(
            expected_config if expected_config is not None else MigrationConfig.P1,
            expected_p1_representation,
        )
        assert resolved_expected_rep is not None
        if plan.requested_config != MigrationConfig.P1:
            raise PlanIntegrityError(
                f"Plan requested_config {plan.requested_config.value!r} cannot satisfy "
                f"expected_p1_representation={resolved_expected_rep.value!r}."
            )
        if plan.requested_scheduler_representation != resolved_expected_rep.value:
            raise PlanIntegrityError(
                f"Plan requested_scheduler_representation {plan.requested_scheduler_representation!r} "
                f"does not match expected P1 representation {resolved_expected_rep.value!r}."
            )
    if not plan.fallback_used:
        if plan.actual_config != plan.requested_config:
            raise PlanIntegrityError(
                f"actual_config {plan.actual_config.value!r} diverges from requested_config "
                f"{plan.requested_config.value!r} without fallback_used=True."
            )
        if plan.fallback_reason is not None:
            raise PlanIntegrityError(
                "fallback_reason must remain None when fallback_used is False."
            )
    else:
        if plan.requested_config not in (MigrationConfig.C4, MigrationConfig.P1):
            raise PlanIntegrityError(
                f"Pre-write fallback is permitted only from C4 or P1, got "
                f"requested_config={plan.requested_config.value!r}."
            )
        if plan.actual_config != MigrationConfig.C2:
            raise PlanIntegrityError(
                f"Pre-write fallback must target C2 only, got actual_config={plan.actual_config.value!r}."
            )
        if plan.requested_config == MigrationConfig.P1 and plan.requested_scheduler_representation not in (
            P1Representation.EXPLICIT_DAG.value,
            P1Representation.PREFIX_READY.value,
        ):
            raise PlanIntegrityError(
                "Fallback P1 plan must record valid requested_scheduler_representation."
            )
        expected_fb_label = (
            "C4"
            if plan.requested_config == MigrationConfig.C4
            else f"P1({plan.requested_scheduler_representation})"
        )
        expected_fb_prefix = f"{FALLBACK_REASON_PREFIX}[{expected_fb_label}]: "
        if (
            type(plan.fallback_reason) is not str
            or not plan.fallback_reason.startswith(expected_fb_prefix)
            or not plan.fallback_reason[len(expected_fb_prefix) :].strip()
        ):
            raise PlanIntegrityError(
                f"fallback_reason must record non-empty canonical rejection prefix {expected_fb_prefix!r}."
            )
        if accepted_record is None or accepted_record.fallback_evidence is None:
            raise PlanIntegrityError(
                "Refusing fallback verification/execution without genuine planner-minted "
                "post-reorder schema revalidation provenance."
            )
        evidence = accepted_record.fallback_evidence
        if (
            not isinstance(evidence, _GenuineFallbackEvidence)
            or not isinstance(evidence.revalidation_rejection, _AuthenticRevalidationRejection)
            or not isinstance(
                evidence.revalidation_rejection.policy_evidence, PolicyVerificationEvidence
            )
            or not evidence.attempt_id
            or evidence.attempt_id != accepted_record.attempt_id
            or evidence.attempt_id != evidence.revalidation_rejection.attempt_id
            or evidence.requested_config != plan.requested_config
            or evidence.requested_scheduler_representation != plan.requested_scheduler_representation
            or evidence.fallback_reason != plan.fallback_reason
            or evidence.revalidation_rejection.requested_config_value != plan.requested_config.value
            or evidence.revalidation_rejection.requested_scheduler_representation
            != plan.requested_scheduler_representation
            or evidence.revalidation_rejection.config_label != expected_fb_label
            or evidence.revalidation_rejection.policy_evidence.config_label != expected_fb_label
            or evidence.revalidation_rejection.policy_evidence.original_count
            != len(plan.original_occurrences)
        ):
            raise PlanIntegrityError(
                "Fallback provenance metadata does not match genuine post-reorder schema "
                "revalidation rejection evidence."
            )
    if (
        not plan.fallback_used
        and plan.actual_config in (MigrationConfig.C4, MigrationConfig.P1)
        and accepted_record is not None
    ):
        expected_lbl = (
            "C4"
            if plan.actual_config == MigrationConfig.C4
            else f"P1({plan.scheduler_representation})"
        )
        pe = accepted_record.policy_evidence
        if (
            not isinstance(pe, PolicyVerificationEvidence)
            or pe.config_label != expected_lbl
            or pe.original_count != len(plan.original_occurrences)
            or pe.expected_indices != tuple(occ.original_index for occ in plan.scheduled_occurrences)
            or pe.verified_candidate_indices != pe.expected_indices
        ):
            raise PlanIntegrityError(
                f"Accepted {expected_lbl} plan is missing matching independent policy evidence."
            )
    return accepted_record


def _verify_execution_plan_impl(
    plan: ReusableExecutionPlan,
    *,
    expected_initial_schema: LogicalSchema | None = None,
    expected_operations: Sequence[SchemaChangeOperation | IndexedOccurrence] | None = None,
    verify_policy_schedule: bool = False,
    validator: LogicalSchemaValidator | None = None,
    expected_database_name: str | None = None,
    expected_config: MigrationConfig | None = None,
    expected_p1_representation: P1Representation | str | None = None,
    require_accepted: bool = False,
    _pending_record: _AcceptedPlanRecord | None = None,
) -> None:
    """Internal verification implementation supporting pre-registration acceptance checks."""
    accepted_record = _verify_accepted_record_header_invariants(
        plan,
        expected_database_name=expected_database_name,
        expected_config=expected_config,
        expected_p1_representation=expected_p1_representation,
        require_accepted=require_accepted,
        _pending_record=_pending_record,
    )

    schema_validator = validator or LogicalSchemaValidator()
    detached_initial = plan.frozen_initial_schema.to_logical_schema()

    try:
        trusted_occurrences, expected_final_schema = (
            schema_validator.validate_and_snapshot_sequence(
                detached_initial, plan.original_occurrences
            )
        )
    except (SchemaValidationError, FusionRejectionError, ValueError, TypeError) as exc:
        raise PlanIntegrityError(f"Invalid plan original_occurrences provenance: {exc}") from exc

    if plan.fallback_used and accepted_record is not None and accepted_record.fallback_evidence is not None:
        rej = accepted_record.fallback_evidence.revalidation_rejection
        if (
            rej.initial_schema_signature != canonical_schema_signature(detached_initial)
            or not occurrence_tuples_equal(rej.trusted_occurrences, trusted_occurrences)
        ):
            raise PlanIntegrityError(
                "Fallback provenance request context does not match plan initial schema or occurrences."
            )

    frozen_expected_final = FrozenLogicalSchema.from_logical_schema(expected_final_schema)
    _assert_frozen_schemas_equal(
        plan.frozen_final_schema,
        frozen_expected_final,
        context=f"verify_execution_plan({plan.actual_config.value})",
    )

    if expected_initial_schema is not None:
        frozen_expected_initial = FrozenLogicalSchema.from_logical_schema(expected_initial_schema)
        _assert_frozen_schemas_equal(
            plan.frozen_initial_schema,
            frozen_expected_initial,
            context="verify_execution_plan(expected_initial_schema)",
        )

    if expected_operations is not None:
        ref_schema = (
            expected_initial_schema.copy()
            if expected_initial_schema is not None
            else detached_initial
        )
        try:
            ref_occurrences, ref_final = schema_validator.validate_and_snapshot_sequence(
                ref_schema, expected_operations
            )
        except (SchemaValidationError, ValueError, TypeError) as exc:
            raise PlanIntegrityError(
                f"Expected reference operations failed validation: {exc}"
            ) from exc
        verify_occurrence_sequence(ref_occurrences, trusted_occurrences)
        _assert_frozen_schemas_equal(
            plan.frozen_final_schema,
            FrozenLogicalSchema.from_logical_schema(ref_final),
            context="verify_execution_plan(expected_operations_schema)",
        )

    # Verify occurrence permutation, snapshot identity, and conservative dependency order.
    verify_occurrence_sequence(trusted_occurrences, plan.scheduled_occurrences)
    verify_dependency_order_graph_free(trusted_occurrences, plan.scheduled_occurrences)

    expected_indices = tuple(occ.original_index for occ in plan.scheduled_occurrences)
    if plan.actual_emitted_occurrence_indices != expected_indices:
        raise PlanIntegrityError(
            "actual_emitted_occurrence_indices does not match scheduled_occurrences."
        )

    # Enforce configuration-specific ordering and representation metadata cleanly
    # without redundant O(n^2) DAG replanning during normal plan verification/dispatch.
    if plan.actual_config != MigrationConfig.P1:
        if plan.scheduler_representation is not None:
            raise PlanIntegrityError(
                f"{plan.actual_config.value} must have scheduler_representation=None, "
                f"got {plan.scheduler_representation!r}."
            )
        if plan.accounting.dag_node_count != 0 or plan.accounting.dag_edge_count != 0:
            raise PlanIntegrityError(
                f"{plan.actual_config.value} is graph-free and must record zero DAG counts."
            )

    if plan.actual_config in (MigrationConfig.B1, MigrationConfig.B2, MigrationConfig.C1):
        if expected_indices != tuple(range(len(trusted_occurrences))):
            raise PlanIntegrityError(
                f"{plan.actual_config.value} must preserve exact original index order 0..n-1."
            )
    elif plan.actual_config in (MigrationConfig.C2, MigrationConfig.C3):
        grouped = stable_group_by_collection(
            trusted_occurrences, detached_initial, validator=schema_validator
        )
        verify_occurrence_sequence(trusted_occurrences, grouped.grouped_occurrences)
        if expected_indices != tuple(occ.original_index for occ in grouped.grouped_occurrences):
            raise PlanIntegrityError(
                f"{plan.actual_config.value} must match deterministic first_seen collection grouping."
            )
    elif plan.actual_config == MigrationConfig.C4:
        if verify_policy_schedule:
            try:
                verify_candidate_policy_independently(
                    trusted_occurrences,
                    plan.scheduled_occurrences,
                    config_label="C4",
                )
            except DependencyAnalysisError as exc:
                raise PlanIntegrityError(
                    f"Candidate schedule does not adhere to C4 rolling-barrier greedy policy: {exc}"
                ) from exc
    elif plan.actual_config == MigrationConfig.P1:
        if plan.scheduler_representation not in (
            P1Representation.EXPLICIT_DAG.value,
            P1Representation.PREFIX_READY.value,
        ):
            raise PlanIntegrityError(
                f"Invalid P1 scheduler_representation: {plan.scheduler_representation!r}."
            )
        if plan.scheduler_representation == P1Representation.PREFIX_READY.value:
            if plan.accounting.dag_node_count != 0 or plan.accounting.dag_edge_count != 0:
                raise PlanIntegrityError(
                    "P1(prefix_ready) must record zero DAG node/edge counts."
                )
            if verify_policy_schedule:
                try:
                    verify_candidate_policy_independently(
                        trusted_occurrences,
                        plan.scheduled_occurrences,
                        config_label="P1(prefix_ready)",
                    )
                except DependencyAnalysisError as exc:
                    raise PlanIntegrityError(
                        f"Candidate schedule does not adhere to P1(prefix_ready) policy: {exc}"
                    ) from exc
        else:
            if plan.accounting.dag_node_count != len(trusted_occurrences):
                raise PlanIntegrityError(
                    f"P1(explicit_dag) dag_node_count ({plan.accounting.dag_node_count}) "
                    f"must equal logical_sco_count ({len(trusted_occurrences)})."
                )
            max_edges = len(trusted_occurrences) * (len(trusted_occurrences) - 1) // 2
            if not (0 <= plan.accounting.dag_edge_count <= max_edges):
                raise PlanIntegrityError(
                    f"P1(explicit_dag) dag_edge_count ({plan.accounting.dag_edge_count}) "
                    f"exceeds valid range 0..{max_edges}."
                )
            if verify_policy_schedule:
                try:
                    verify_candidate_policy_independently(
                        trusted_occurrences,
                        plan.scheduled_occurrences,
                        config_label="P1(explicit_dag)",
                    )
                except DependencyAnalysisError as exc:
                    raise PlanIntegrityError(
                        f"Candidate schedule does not adhere to P1(explicit_dag) policy: {exc}"
                    ) from exc
                if _pending_record is None:
                    authoritative_graph = build_dependency_graph(
                        trusted_occurrences,
                        detached_initial,
                        validator=schema_validator,
                    )
                    if plan.accounting.dag_edge_count != authoritative_graph.edge_count:
                        raise PlanIntegrityError(
                            f"P1(explicit_dag) dag_edge_count ({plan.accounting.dag_edge_count}) "
                            f"does not match authoritative DAG ({authoritative_graph.edge_count})."
                        )

    if plan.requested_config != MigrationConfig.P1:
        if plan.requested_scheduler_representation is not None:
            raise PlanIntegrityError(
                f"{plan.requested_config.value} must have requested_scheduler_representation=None, "
                f"got {plan.requested_scheduler_representation!r}."
            )
    else:
        if plan.requested_scheduler_representation not in (
            P1Representation.EXPLICIT_DAG.value,
            P1Representation.PREFIX_READY.value,
        ):
            raise PlanIntegrityError(
                "Invalid P1 requested_scheduler_representation: "
                f"{plan.requested_scheduler_representation!r}."
            )
        if (
            not plan.fallback_used
            and plan.requested_scheduler_representation != plan.scheduler_representation
        ):
            raise PlanIntegrityError(
                f"requested_scheduler_representation {plan.requested_scheduler_representation!r} "
                f"does not match actual scheduler_representation {plan.scheduler_representation!r}."
            )

    try:
        derived_calls, derived_final, derived_accounting = _derive_calls_and_accounting(
            plan.actual_config,
            trusted_occurrences,
            plan.scheduled_occurrences,
            detached_initial,
            schema_validator,
            dag_node_count=plan.accounting.dag_node_count,
            dag_edge_count=plan.accounting.dag_edge_count,
            planning_time_ms=plan.accounting.planning_time_ms,
        )
    except (SchemaValidationError, FusionRejectionError, ValueError, TypeError) as exc:
        raise PlanIntegrityError(
            f"Candidate command/schema derivation failed: {exc}"
        ) from exc

    _assert_frozen_schemas_equal(
        plan.frozen_final_schema,
        derived_final,
        context=f"verify_execution_plan_derived({plan.actual_config.value})",
    )

    if type(plan.client_calls) is not tuple or len(plan.client_calls) != len(derived_calls):
        raise PlanIntegrityError(
            f"Planned client_calls count mismatch: expected {len(derived_calls)}, "
            f"got {len(plan.client_calls) if isinstance(plan.client_calls, tuple) else type(plan.client_calls).__name__}."
        )
    for actual_call, derived_call in zip(plan.client_calls, derived_calls):
        if not isinstance(actual_call, ClientCallGroup) or actual_call != derived_call:
            raise PlanIntegrityError(
                f"Planned ClientCallGroup[{derived_call.call_index}] does not match "
                "authoritative command derivation."
            )

    if not isinstance(plan.accounting, PlanAccounting) or plan.accounting != derived_accounting:
        raise PlanIntegrityError(
            "Planned accounting metrics do not match derived plan structure."
        )


def _snapshot_write_concern_and_enforce(
    db: Database[Any],
    plan: ReusableExecutionPlan,
) -> tuple[bool, tuple[tuple[str, Any], ...], str | None]:
    """Verify acknowledged write concern on target DB and collections and capture driver metadata."""
    wc = getattr(db, "write_concern", None)
    if wc is None or not bool(getattr(wc, "acknowledged", False)):
        raise PlanIntegrityError(
            "Unacknowledged write_concern (w=0) is disallowed for verified or measured migration execution."
        )
    targets = list(dict.fromkeys(occ.collection for occ in plan.original_occurrences))
    for cname in targets:
        coll_wc = getattr(db[cname], "write_concern", None)
        if coll_wc is None or not bool(getattr(coll_wc, "acknowledged", False)):
            raise PlanIntegrityError(
                f"Unacknowledged write_concern (w=0) on collection {cname!r} is disallowed "
                "for verified or measured migration execution."
            )
    wc_doc = getattr(wc, "document", {}) or {}
    wc_items = tuple(sorted((str(k), v) for k, v in dict(wc_doc).items()))
    rp = getattr(db, "read_preference", None)
    rp_name = getattr(rp, "name", None)
    return True, wc_items, str(rp_name) if rp_name is not None else None


def _assert_logical_schema_matches_frozen(
    frozen: FrozenLogicalSchema,
    candidate: LogicalSchema,
    *,
    context: str,
) -> None:
    """Verify a caller-supplied LogicalSchema matches an accepted FrozenLogicalSchema without replanning."""
    if not isinstance(candidate, LogicalSchema):
        raise TypeError(f"Expected LogicalSchema, got {type(candidate).__name__}.")
    if frozen.name != candidate.name:
        raise PlanIntegrityError(
            f"{context}: database schema identity mismatch "
            f"({frozen.name!r} != {candidate.name!r})."
        )
    if sorted(frozen.collections.keys()) != sorted(candidate.collections.keys()):
        raise PlanIntegrityError(
            f"{context}: schema collection set mismatch "
            f"({sorted(frozen.collections)} != {sorted(candidate.collections)})."
        )
    for cname, fcoll in frozen.collections.items():
        ccoll = candidate.collections[cname]
        if sorted(fcoll.fields.keys()) != sorted(ccoll.fields.keys()):
            raise PlanIntegrityError(
                f"{context}: schema field mismatch on {cname!r} "
                f"({sorted(fcoll.fields)} != {sorted(ccoll.fields)})."
            )
        for fname, ffield in fcoll.fields.items():
            ctype = ccoll.fields[fname].data_type
            if ffield.data_type is not ctype:
                raise PlanIntegrityError(
                    f"{context}: schema type mismatch on {cname}.{fname} "
                    f"({ffield.data_type!r} != {ctype!r})."
                )


def _verify_expected_operations_provenance(
    expected_operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    trusted_occurrences: tuple[IndexedOccurrence, ...],
) -> None:
    """Verify caller expected_operations match accepted occurrence provenance without replanning."""
    expected_items = list(expected_operations)
    if len(expected_items) != len(trusted_occurrences):
        raise PlanIntegrityError(
            f"Expected operation sequence length mismatch: {len(expected_items)} != {len(trusted_occurrences)}."
        )
    for idx, (item, trusted) in enumerate(zip(expected_items, trusted_occurrences)):
        if isinstance(item, IndexedOccurrence):
            if item.original_index != idx:
                raise PlanIntegrityError(
                    f"Expected IndexedOccurrence[{idx}] has mismatched original_index {item.original_index}."
                )
            if not operation_snapshots_equal(item.operation_snapshot, trusted.operation_snapshot):
                raise PlanIntegrityError(
                    f"Expected IndexedOccurrence[{idx}] snapshot does not match accepted plan."
                )
            if item.has_resolved_execution_data and not frozen_bson_value_equals(
                item._raw_resolved_default_value(), trusted._raw_resolved_default_value()
            ):
                raise PlanIntegrityError(
                    f"Expected IndexedOccurrence[{idx}] resolved default does not match accepted plan."
                )
        else:
            try:
                snap = capture_operation_snapshot(item, validate_add_default=False)
            except (SchemaValidationError, ValueError, TypeError) as exc:
                raise PlanIntegrityError(
                    f"Expected operation[{idx}] provenance check failed: {exc}"
                ) from exc
            if not operation_snapshots_equal(snap, trusted.operation_snapshot):
                raise PlanIntegrityError(
                    f"Expected operation[{idx}] does not match accepted plan provenance."
                )


def _verify_accepted_plan_for_dispatch(
    db: Database[Any],
    plan: ReusableExecutionPlan,
    *,
    expected_initial_schema: LogicalSchema | None = None,
    expected_operations: Sequence[SchemaChangeOperation | IndexedOccurrence] | None = None,
    expected_config: MigrationConfig | None = None,
    expected_p1_representation: P1Representation | str | None = None,
) -> tuple[bool, tuple[tuple[str, Any], ...], str | None]:
    """Verify live accepted-plan identity, DB/request binding, fallback provenance & write concern without replanning."""
    accepted_record = _verify_accepted_record_header_invariants(
        plan,
        expected_database_name=db.name,
        expected_config=expected_config,
        expected_p1_representation=expected_p1_representation,
        require_accepted=True,
        _pending_record=None,
    )
    assert accepted_record is not None
    if not accepted_record.attempt_id:
        raise PlanIntegrityError("Accepted plan record is missing originating attempt_id.")
    if plan.fallback_used:
        if accepted_record.fallback_evidence is None:
            raise PlanIntegrityError(
                "Fallback plan record is missing authentic revalidation provenance."
            )
        rej = accepted_record.fallback_evidence.revalidation_rejection
        if (
            rej.initial_schema_signature
            != canonical_schema_signature(plan.frozen_initial_schema.to_logical_schema())
            or not occurrence_tuples_equal(rej.trusted_occurrences, plan.original_occurrences)
        ):
            raise PlanIntegrityError(
                "Fallback provenance request context does not match plan initial schema or occurrences."
            )
    if expected_initial_schema is not None:
        _assert_logical_schema_matches_frozen(
            plan.frozen_initial_schema,
            expected_initial_schema,
            context="verify_execution_plan(expected_initial_schema)",
        )
    if expected_operations is not None:
        _verify_expected_operations_provenance(
            expected_operations, plan.original_occurrences
        )
    return _snapshot_write_concern_and_enforce(db, plan)


def _verify_target_collections_non_empty(
    db: Database[Any],
    plan: ReusableExecutionPlan,
) -> tuple[str, ...]:
    """Verify every target collection exists and has >= 1 document before writes begin."""
    targets = tuple(dict.fromkeys(occ.collection for occ in plan.original_occurrences))
    if not targets:
        return ()
    existing = set(db.list_collection_names())
    for cname in targets:
        if cname not in existing:
            raise SchemaValidationError(
                f"Target collection {cname!r} does not exist in MongoDB "
                f"database {db.name!r} (outside normal non-empty workload scope)."
            )
        if db[cname].count_documents({}, limit=1) == 0:
            raise SchemaValidationError(
                f"Target collection {cname!r} is empty (0 documents) in "
                f"database {db.name!r} (outside normal non-empty workload scope)."
            )
    return targets


def _dispatch_accepted_plan_calls(
    db: Database[Any],
    plan: ReusableExecutionPlan,
) -> ExecutedPlanResult:
    """Materialize detached driver payloads for each ClientCallGroup and dispatch sequentially."""
    records: list[ClientCallExecutionRecord] = []
    for call_group in plan.client_calls:
        try:
            if call_group.dispatch_mode == DispatchMode.UPDATE_MANY:
                entry = call_group.entries[0]
                res = db[call_group.collection].update_many(
                    entry.filter_doc,
                    entry.update_spec,
                    upsert=entry.upsert,
                )
                up_ids = ((0, res.upserted_id),) if res.upserted_id is not None else ()
                records.append(
                    ClientCallExecutionRecord(
                        call_index=call_group.call_index,
                        collection=call_group.collection,
                        dispatch_mode=call_group.dispatch_mode,
                        ordered=call_group.ordered,
                        occurrence_indices=call_group.occurrence_indices,
                        update_entry_count=1,
                        matched_count=res.matched_count,
                        modified_count=res.modified_count,
                        upserted_count=1 if res.upserted_id is not None else 0,
                        upserted_ids=up_ids,
                    )
                )
            elif call_group.dispatch_mode == DispatchMode.BULK_WRITE_ORDERED:
                requests = call_group.to_bulk_operations()
                bulk_res = db[call_group.collection].bulk_write(
                    requests,
                    ordered=True,
                )
                records.append(
                    ClientCallExecutionRecord(
                        call_index=call_group.call_index,
                        collection=call_group.collection,
                        dispatch_mode=call_group.dispatch_mode,
                        ordered=call_group.ordered,
                        occurrence_indices=call_group.occurrence_indices,
                        update_entry_count=len(call_group.entries),
                        matched_count=bulk_res.matched_count,
                        modified_count=bulk_res.modified_count,
                        upserted_count=bulk_res.upserted_count,
                        upserted_ids=tuple(sorted(bulk_res.upserted_ids.items())),
                    )
                )
            else:  # pragma: no cover
                raise PlanIntegrityError(f"Unsupported dispatch_mode: {call_group.dispatch_mode!r}")
        except PyMongoError as exc:
            write_errors: tuple[dict[str, Any], ...] = ()
            wc_errors: tuple[dict[str, Any], ...] = ()
            partial: dict[str, Any] | None = None
            if isinstance(exc, BulkWriteError):
                details = dict(exc.details or {})
                write_errors = tuple(dict(e) for e in details.get("writeErrors", ()))
                wc_errors = tuple(dict(e) for e in details.get("writeConcernErrors", ()))
                partial = {
                    k: details[k]
                    for k in ("nInserted", "nMatched", "nModified", "nRemoved", "nUpserted")
                    if k in details
                }
            elif isinstance(exc, WriteError):
                if isinstance(exc.details, Mapping):
                    write_errors = (dict(exc.details),)
            elif isinstance(exc, WriteConcernError):
                if isinstance(exc.details, Mapping):
                    if "writeConcernErrors" in exc.details:
                        wc_errors = tuple(
                            dict(e) for e in exc.details.get("writeConcernErrors", ())
                        )
                    else:
                        wc_errors = (dict(exc.details),)
            elif isinstance(exc, OperationFailure) and isinstance(exc.details, Mapping):
                details = dict(exc.details)
                if "writeErrors" in details:
                    write_errors = tuple(dict(e) for e in details.get("writeErrors", ()))
                if "writeConcernErrors" in details:
                    wc_errors = tuple(dict(e) for e in details.get("writeConcernErrors", ()))
                partial_vals = {
                    k: details[k]
                    for k in ("nInserted", "nMatched", "nModified", "nRemoved", "nUpserted")
                    if k in details
                }
                if partial_vals:
                    partial = partial_vals
            raise PlanExecutionError(
                config=plan.actual_config,
                failed_call_index=call_group.call_index,
                collection=call_group.collection,
                dispatch_mode=call_group.dispatch_mode,
                ordered=call_group.ordered,
                failed_occurrence_indices=call_group.occurrence_indices,
                completed_call_results=tuple(records),
                original_error=exc,
                write_errors=write_errors,
                write_concern_errors=wc_errors,
                bulk_partial_result=partial,
                rolled_back=False,
            ) from exc

    return ExecutedPlanResult(
        plan=plan,
        initial_schema=plan.initial_schema,
        final_schema=plan.final_schema,
        call_records=tuple(records),
        applied=True,
    )


def execute_execution_plan(
    db: Database[Any],
    plan: ReusableExecutionPlan,
    *,
    require_non_empty_collections: bool = True,
    validator: LogicalSchemaValidator | None = None,
    expected_initial_schema: LogicalSchema | None = None,
    expected_operations: Sequence[SchemaChangeOperation | IndexedOccurrence] | None = None,
    verify_policy_schedule: bool = False,
    expected_config: MigrationConfig | None = None,
    expected_p1_representation: P1Representation | str | None = None,
) -> ExecutedPlanResult:
    """Dispatch an already accepted immutable plan directly without replanning."""
    del validator, verify_policy_schedule  # Verified at planning/admission boundary.
    _verify_accepted_plan_for_dispatch(
        db,
        plan,
        expected_initial_schema=expected_initial_schema,
        expected_operations=expected_operations,
        expected_config=expected_config,
        expected_p1_representation=expected_p1_representation,
    )

    if require_non_empty_collections and plan.original_occurrences:
        _verify_target_collections_non_empty(db, plan)

    return _dispatch_accepted_plan_calls(db, plan)


def execute_accepted_plan_measured(
    db: Database[Any],
    planned: ReusableExecutionPlan | PlannedBuildMeasurement,
    *,
    require_non_empty_collections: bool = True,
    expected_initial_schema: LogicalSchema | None = None,
    expected_operations: Sequence[SchemaChangeOperation | IndexedOccurrence] | None = None,
    expected_config: MigrationConfig | None = None,
    expected_p1_representation: P1Representation | str | None = None,
    raise_on_error: bool = True,
) -> MeasuredMigrationResult:
    """Execute an already accepted plan with cleanly separated preflight and execution timers.

    Measures:
    - Dispatch validation + request binding + acknowledged dispatch inside ``execution_time_ms``.
    - Collection existence and nonempty checks once per run inside ``preflight_read_time_ms``.
    - Never re-plans, re-validates SCO scripts, re-runs schedulers/DAGs, or re-derives commands.
    """
    if isinstance(planned, PlannedBuildMeasurement):
        plan = planned.plan
        planning_time_ms: float | None = planned.planning_time_ms
    elif isinstance(planned, ReusableExecutionPlan):
        plan = planned
        planning_time_ms = None
    else:
        raise TypeError(
            "Expected ReusableExecutionPlan or PlannedBuildMeasurement, "
            f"got {type(planned).__name__}."
        )

    prep_t0_ns = time.perf_counter_ns()
    try:
        wc_ack, wc_doc, rp_name = _verify_accepted_plan_for_dispatch(
            db,
            plan,
            expected_initial_schema=expected_initial_schema,
            expected_operations=expected_operations,
            expected_config=expected_config,
            expected_p1_representation=expected_p1_representation,
        )
    except Exception as exc:
        prep_fail_ns = time.perf_counter_ns()
        if raise_on_error:
            raise
        req_cfg = (
            plan.requested_config
            if isinstance(getattr(plan, "requested_config", None), MigrationConfig)
            else (expected_config if expected_config is not None else MigrationConfig.B1)
        )
        return MeasuredMigrationResult(
            status="failed_execution",
            failure_phase="execution",
            error_type=type(exc).__name__,
            error_message=str(exc),
            plan=plan if isinstance(plan, ReusableExecutionPlan) else None,
            execution_result=None,
            requested_config=req_cfg,
            actual_config=getattr(plan, "actual_config", None) if isinstance(getattr(plan, "actual_config", None), MigrationConfig) else None,
            requested_scheduler_representation=getattr(plan, "requested_scheduler_representation", None),
            scheduler_representation=getattr(plan, "scheduler_representation", None),
            fallback_used=bool(getattr(plan, "fallback_used", False)),
            fallback_reason=getattr(plan, "fallback_reason", None),
            accounting=getattr(plan, "accounting", None),
            planning_time_ms=planning_time_ms,
            preflight_read_time_ms=None,
            execution_time_ms=None,
            end_to_end_time_ms=None,
            failed_phase_elapsed_ms=(prep_fail_ns - prep_t0_ns) / 1_000_000.0,
            preflight_checked_collections=(),
            write_concern_acknowledged=None,
            write_concern_document=(),
            client_read_preference=None,
            actual_client_api_call_count=0,
        )
    prep_t1_ns = time.perf_counter_ns()
    prep_ns = prep_t1_ns - prep_t0_ns

    preflight_t0_ns = time.perf_counter_ns()
    checked_collections: tuple[str, ...] = ()
    try:
        if require_non_empty_collections and plan.original_occurrences:
            checked_collections = _verify_target_collections_non_empty(db, plan)
    except Exception as exc:
        preflight_fail_ns = time.perf_counter_ns()
        if raise_on_error:
            raise
        return MeasuredMigrationResult(
            status="failed_preflight",
            failure_phase="preflight",
            error_type=type(exc).__name__,
            error_message=str(exc),
            plan=plan,
            execution_result=None,
            requested_config=plan.requested_config,
            actual_config=plan.actual_config,
            requested_scheduler_representation=plan.requested_scheduler_representation,
            scheduler_representation=plan.scheduler_representation,
            fallback_used=plan.fallback_used,
            fallback_reason=plan.fallback_reason,
            accounting=plan.accounting,
            planning_time_ms=planning_time_ms,
            preflight_read_time_ms=None,
            execution_time_ms=None,
            end_to_end_time_ms=None,
            failed_phase_elapsed_ms=(preflight_fail_ns - preflight_t0_ns) / 1_000_000.0,
            preflight_checked_collections=checked_collections,
            write_concern_acknowledged=wc_ack,
            write_concern_document=wc_doc,
            client_read_preference=rp_name,
            actual_client_api_call_count=0,
        )
    preflight_t1_ns = time.perf_counter_ns()
    preflight_ns = preflight_t1_ns - preflight_t0_ns
    preflight_ms = preflight_ns / 1_000_000.0

    dispatch_t0_ns = time.perf_counter_ns()
    try:
        exec_result = _dispatch_accepted_plan_calls(db, plan)
    except Exception as exc:
        dispatch_fail_ns = time.perf_counter_ns()
        if raise_on_error:
            raise
        actual_calls: int | None = None
        failed_idx: int | None = None
        completed_calls: tuple[ClientCallExecutionRecord, ...] = ()
        p_matched: int | None = None
        p_modified: int | None = None
        p_we_count = 0
        p_wce_count = 0
        p_we_codes: tuple[int, ...] = ()
        if isinstance(exc, PlanExecutionError):
            failed_idx = exc.failed_call_index
            actual_calls = exc.failed_call_index + 1
            completed_calls = exc.completed_call_results
            bpr = exc.bulk_partial_result or {}
            if completed_calls or "nMatched" in bpr:
                p_matched = sum(r.matched_count for r in completed_calls) + int(bpr.get("nMatched", 0))
            if completed_calls or "nModified" in bpr:
                p_modified = sum(r.modified_count for r in completed_calls) + int(bpr.get("nModified", 0))
            p_we_count = len(exc.write_errors)
            p_wce_count = len(exc.write_concern_errors)
            p_we_codes = tuple(
                int(e["code"])
                for e in exc.write_errors
                if isinstance(e, Mapping) and isinstance(e.get("code"), int)
            )
        return MeasuredMigrationResult(
            status="failed_execution",
            failure_phase="execution",
            error_type=type(exc).__name__,
            error_message=str(exc),
            plan=plan,
            execution_result=None,
            requested_config=plan.requested_config,
            actual_config=plan.actual_config,
            requested_scheduler_representation=plan.requested_scheduler_representation,
            scheduler_representation=plan.scheduler_representation,
            fallback_used=plan.fallback_used,
            fallback_reason=plan.fallback_reason,
            accounting=plan.accounting,
            planning_time_ms=planning_time_ms,
            preflight_read_time_ms=preflight_ms,
            execution_time_ms=None,
            end_to_end_time_ms=None,
            failed_phase_elapsed_ms=(prep_ns + (dispatch_fail_ns - dispatch_t0_ns)) / 1_000_000.0,
            preflight_checked_collections=checked_collections,
            write_concern_acknowledged=wc_ack,
            write_concern_document=wc_doc,
            client_read_preference=rp_name,
            actual_client_api_call_count=actual_calls,
            docs_matched=None,
            docs_modified=None,
            failed_call_index=failed_idx,
            partial_completed_calls=completed_calls,
            partial_docs_matched=p_matched,
            partial_docs_modified=p_modified,
            partial_write_error_count=p_we_count,
            partial_write_concern_error_count=p_wce_count,
            partial_write_error_codes=p_we_codes,
        )
    dispatch_t1_ns = time.perf_counter_ns()
    execution_ns = prep_ns + (dispatch_t1_ns - dispatch_t0_ns)
    execution_ms = execution_ns / 1_000_000.0
    end_to_end_ms = (
        planning_time_ms + preflight_ms + execution_ms
        if planning_time_ms is not None
        else None
    )

    return MeasuredMigrationResult(
        status="succeeded",
        failure_phase=None,
        error_type=None,
        error_message=None,
        plan=plan,
        execution_result=exec_result,
        requested_config=plan.requested_config,
        actual_config=plan.actual_config,
        requested_scheduler_representation=plan.requested_scheduler_representation,
        scheduler_representation=plan.scheduler_representation,
        fallback_used=plan.fallback_used,
        fallback_reason=plan.fallback_reason,
        accounting=plan.accounting,
        planning_time_ms=planning_time_ms,
        preflight_read_time_ms=preflight_ms,
        execution_time_ms=execution_ms,
        end_to_end_time_ms=end_to_end_ms,
        failed_phase_elapsed_ms=None,
        preflight_checked_collections=checked_collections,
        write_concern_acknowledged=wc_ack,
        write_concern_document=wc_doc,
        client_read_preference=rp_name,
        actual_client_api_call_count=len(exec_result.call_records),
        docs_matched=sum(exec_result.matched_counts),
        docs_modified=sum(exec_result.modified_counts),
    )


def run_measured_migration(
    db: Database[Any],
    config: MigrationConfig,
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
    p1_representation: P1Representation | str | None = None,
    require_non_empty_collections: bool = True,
    raise_on_error: bool = True,
) -> MeasuredMigrationResult:
    """Execute one complete single-build + preflight + dispatch run with isolated timing intervals."""
    plan_t0_ns = time.perf_counter_ns()
    try:
        built = measure_plan_build(
            config,
            operations,
            initial_schema,
            validator=validator,
            p1_representation=p1_representation,
        )
    except Exception as exc:
        plan_fail_ns = time.perf_counter_ns()
        if raise_on_error:
            raise
        req_cfg = config if isinstance(config, MigrationConfig) else MigrationConfig.B1
        req_rep_val: str | None = (
            p1_representation.value
            if isinstance(p1_representation, P1Representation)
            else (
                p1_representation
                if isinstance(p1_representation, str)
                else ("explicit_dag" if req_cfg == MigrationConfig.P1 else None)
            )
        )
        return MeasuredMigrationResult(
            status="failed_planning",
            failure_phase="planning",
            error_type=type(exc).__name__,
            error_message=str(exc),
            plan=None,
            execution_result=None,
            requested_config=req_cfg,
            actual_config=None,
            requested_scheduler_representation=req_rep_val,
            scheduler_representation=None,
            fallback_used=False,
            fallback_reason=None,
            accounting=None,
            planning_time_ms=None,
            preflight_read_time_ms=None,
            execution_time_ms=None,
            end_to_end_time_ms=None,
            failed_phase_elapsed_ms=(plan_fail_ns - plan_t0_ns) / 1_000_000.0,
            preflight_checked_collections=(),
            write_concern_acknowledged=None,
            write_concern_document=(),
            client_read_preference=None,
        )

    return execute_accepted_plan_measured(
        db,
        built,
        require_non_empty_collections=require_non_empty_collections,
        expected_initial_schema=initial_schema,
        expected_operations=operations,
        expected_config=config,
        expected_p1_representation=p1_representation,
        raise_on_error=raise_on_error,
    )


class ExecutionPlanExecutor:
    """Reusable verified-plan executor across active migration configurations."""

    def __init__(
        self,
        db: Database[Any],
        validator: LogicalSchemaValidator | None = None,
        *,
        require_non_empty_collections: bool = True,
    ) -> None:
        self._db = db
        self._validator = validator or LogicalSchemaValidator()
        self._require_non_empty_collections = require_non_empty_collections

    def plan(
        self,
        config: MigrationConfig,
        operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
        initial_schema: LogicalSchema,
        *,
        p1_representation: P1Representation | str | None = None,
    ) -> ReusableExecutionPlan:
        return build_execution_plan(
            config,
            operations,
            initial_schema,
            validator=self._validator,
            p1_representation=p1_representation,
        )

    def plan_measured(
        self,
        config: MigrationConfig,
        operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
        initial_schema: LogicalSchema,
        *,
        p1_representation: P1Representation | str | None = None,
    ) -> PlannedBuildMeasurement:
        return measure_plan_build(
            config,
            operations,
            initial_schema,
            validator=self._validator,
            p1_representation=p1_representation,
        )

    def execute_plan(
        self,
        plan: ReusableExecutionPlan,
        *,
        expected_initial_schema: LogicalSchema | None = None,
        expected_operations: Sequence[SchemaChangeOperation | IndexedOccurrence] | None = None,
        verify_policy_schedule: bool = False,
        expected_config: MigrationConfig | None = None,
        expected_p1_representation: P1Representation | str | None = None,
    ) -> ExecutedPlanResult:
        return execute_execution_plan(
            self._db,
            plan,
            require_non_empty_collections=self._require_non_empty_collections,
            validator=self._validator,
            expected_initial_schema=expected_initial_schema,
            expected_operations=expected_operations,
            verify_policy_schedule=verify_policy_schedule,
            expected_config=expected_config,
            expected_p1_representation=expected_p1_representation,
        )

    def execute_plan_measured(
        self,
        planned: ReusableExecutionPlan | PlannedBuildMeasurement,
        *,
        expected_initial_schema: LogicalSchema | None = None,
        expected_operations: Sequence[SchemaChangeOperation | IndexedOccurrence] | None = None,
        expected_config: MigrationConfig | None = None,
        expected_p1_representation: P1Representation | str | None = None,
        raise_on_error: bool = True,
    ) -> MeasuredMigrationResult:
        return execute_accepted_plan_measured(
            self._db,
            planned,
            require_non_empty_collections=self._require_non_empty_collections,
            expected_initial_schema=expected_initial_schema,
            expected_operations=expected_operations,
            expected_config=expected_config,
            expected_p1_representation=expected_p1_representation,
            raise_on_error=raise_on_error,
        )

    def execute(
        self,
        config: MigrationConfig,
        operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
        initial_schema: LogicalSchema,
        *,
        p1_representation: P1Representation | str | None = None,
        verify_policy_schedule: bool = False,
    ) -> ExecutedPlanResult:
        resolved_rep = _resolve_p1_representation(config, p1_representation)
        plan = self.plan(
            config,
            operations,
            initial_schema,
            p1_representation=resolved_rep,
        )
        return self.execute_plan(
            plan,
            expected_initial_schema=initial_schema,
            expected_operations=operations,
            verify_policy_schedule=verify_policy_schedule,
            expected_config=config,
            expected_p1_representation=resolved_rep,
        )

    def execute_measured(
        self,
        config: MigrationConfig,
        operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
        initial_schema: LogicalSchema,
        *,
        p1_representation: P1Representation | str | None = None,
        raise_on_error: bool = True,
    ) -> MeasuredMigrationResult:
        return run_measured_migration(
            self._db,
            config,
            operations,
            initial_schema,
            validator=self._validator,
            p1_representation=p1_representation,
            require_non_empty_collections=self._require_non_empty_collections,
            raise_on_error=raise_on_error,
        )


def execute_migration(
    db: Database[Any],
    config: MigrationConfig,
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
    p1_representation: P1Representation | str | None = None,
    require_non_empty_collections: bool = True,
    verify_policy_schedule: bool = False,
) -> ExecutedPlanResult:
    """Unified public execution entrypoint across all seven configurations B1..P1."""
    return ExecutionPlanExecutor(
        db,
        validator=validator,
        require_non_empty_collections=require_non_empty_collections,
    ).execute(
        config,
        operations,
        initial_schema,
        p1_representation=p1_representation,
        verify_policy_schedule=verify_policy_schedule,
    )


def build_c4_execution_plan(
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
) -> ReusableExecutionPlan:
    """Construct the immutable C4 rolling-barrier greedy execution plan (or C2 fallback)."""
    return build_execution_plan(
        MigrationConfig.C4,
        operations,
        initial_schema,
        validator=validator,
    )


def execute_c4_migration(
    db: Database[Any],
    initial_schema: LogicalSchema,
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    *,
    validator: LogicalSchemaValidator | None = None,
    require_non_empty_collections: bool = True,
    verify_policy_schedule: bool = False,
) -> ExecutedPlanResult:
    """Validate upfront, build C4 plan (with pre-write C2 fallback), and execute."""
    plan = build_c4_execution_plan(operations, initial_schema, validator=validator)
    return execute_execution_plan(
        db,
        plan,
        require_non_empty_collections=require_non_empty_collections,
        validator=validator,
        expected_initial_schema=initial_schema,
        expected_operations=operations,
        verify_policy_schedule=verify_policy_schedule,
        expected_config=MigrationConfig.C4,
    )


def build_p1_execution_plan(
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    representation: P1Representation | str = P1Representation.EXPLICIT_DAG,
    validator: LogicalSchemaValidator | None = None,
) -> ReusableExecutionPlan:
    """Construct the immutable P1 plan using explicit_dag or prefix_ready (or C2 fallback)."""
    return build_execution_plan(
        MigrationConfig.P1,
        operations,
        initial_schema,
        validator=validator,
        p1_representation=representation,
    )


def execute_p1_migration(
    db: Database[Any],
    initial_schema: LogicalSchema,
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    *,
    representation: P1Representation | str = P1Representation.EXPLICIT_DAG,
    validator: LogicalSchemaValidator | None = None,
    require_non_empty_collections: bool = True,
    verify_policy_schedule: bool = False,
) -> ExecutedPlanResult:
    """Validate upfront, build P1 plan (with pre-write C2 fallback), and execute."""
    resolved_rep = _resolve_p1_representation(MigrationConfig.P1, representation)
    plan = build_p1_execution_plan(
        operations,
        initial_schema,
        representation=resolved_rep if resolved_rep is not None else P1Representation.EXPLICIT_DAG,
        validator=validator,
    )
    return execute_execution_plan(
        db,
        plan,
        require_non_empty_collections=require_non_empty_collections,
        validator=validator,
        expected_initial_schema=initial_schema,
        expected_operations=operations,
        verify_policy_schedule=verify_policy_schedule,
        expected_config=MigrationConfig.P1,
        expected_p1_representation=resolved_rep,
    )


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class P1RepresentationEquivalenceReport:
    """Eight-level exact equivalence check across explicit-DAG P1 and prefix-ready P1."""

    equivalent: bool
    step_ready_sets_match: bool
    selected_indices_match: bool
    provenance_matches: bool
    final_schemas_match: bool
    unconsolidated_pipelines_match: bool
    consolidated_pipelines_match: bool
    immutable_commands_match: bool
    accounting_matches: bool
    explicit_plan: ReusableExecutionPlan
    prefix_ready_plan: ReusableExecutionPlan


def _unconsolidated_pipeline_bytes(
    scheduled_occurrences: Sequence[IndexedOccurrence],
    initial_schema: LogicalSchema,
    schema_validator: LogicalSchemaValidator,
) -> bytes:
    """Build exact canonical BSON encoding of unconsolidated per-run pipelines."""
    runs = partition_contiguous_runs(scheduled_occurrences)
    working = initial_schema.copy()
    specs: list[dict[str, Any]] = []
    for run in runs:
        fp, next_s = build_fused_pipeline(
            [occ.to_operation() for occ in run],
            initial_schema=working,
            validator=schema_validator,
        )
        assert next_s is not None
        working = next_s
        specs.append(
            {
                "collection": fp.collection,
                "upsert": fp.upsert,
                "stages": fp.pipeline_stages,
            }
        )
    return _encode_bson_wrapper(specs)


def _consolidated_pipeline_bytes(
    scheduled_occurrences: Sequence[IndexedOccurrence],
    initial_schema: LogicalSchema,
    schema_validator: LogicalSchemaValidator,
) -> bytes:
    """Build exact canonical BSON encoding of consolidated per-run pipelines + provenance."""
    runs = partition_contiguous_runs(scheduled_occurrences)
    working = initial_schema.copy()
    specs: list[dict[str, Any]] = []
    for run in runs:
        fp, next_s = build_fused_pipeline(
            [occ.to_operation() for occ in run],
            initial_schema=working,
            validator=schema_validator,
        )
        assert next_s is not None
        working = next_s
        cons = consolidate_pipeline_stages(fp.per_operation_translations)
        specs.append(
            {
                "collection": fp.collection,
                "upsert": fp.upsert,
                "stages": cons.stages_after,
                "provenances": list(cons.stage_provenances),
                "decisions": [
                    {
                        "l": d.left_kind,
                        "r": d.right_kind,
                        "m": d.merged,
                        "msg": d.reason,
                    }
                    for d in cons.decisions
                ],
            }
        )
    return _encode_bson_wrapper(specs)


def compare_p1_representations(
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
) -> P1RepresentationEquivalenceReport:
    """Compare explicit-DAG P1 and prefix-ready P1 across all 8 required levels."""
    schema_validator = validator or LogicalSchemaValidator()
    explicit_sched = schedule_operations(
        operations, initial_schema, validator=schema_validator, record_ready_sets=True
    )
    prefix_sched = schedule_operations_prefix_ready(
        operations, initial_schema, validator=schema_validator, record_ready_sets=True
    )
    explicit_plan = build_p1_execution_plan(
        operations,
        initial_schema,
        representation=P1Representation.EXPLICIT_DAG,
        validator=schema_validator,
    )
    prefix_plan = build_p1_execution_plan(
        operations,
        initial_schema,
        representation=P1Representation.PREFIX_READY,
        validator=schema_validator,
    )

    ready_match = (
        explicit_sched.step_ready_index_sets == prefix_sched.step_ready_index_sets
    )
    indices_match = (
        explicit_plan.actual_emitted_occurrence_indices
        == prefix_plan.actual_emitted_occurrence_indices
    )
    provenance_match = (
        len(explicit_plan.scheduled_occurrences)
        == len(prefix_plan.scheduled_occurrences)
        and all(
            a.original_index == b.original_index
            and a.operation_snapshot == b.operation_snapshot
            and _encode_bson_wrapper(a.to_execution_operation().default_value if hasattr(a.to_execution_operation(), "default_value") else None)
            == _encode_bson_wrapper(b.to_execution_operation().default_value if hasattr(b.to_execution_operation(), "default_value") else None)
            for a, b in zip(
                explicit_plan.scheduled_occurrences,
                prefix_plan.scheduled_occurrences,
            )
        )
    )
    schemas_match = (
        explicit_plan.frozen_final_schema == prefix_plan.frozen_final_schema
    )
    uncons_match = _unconsolidated_pipeline_bytes(
        explicit_plan.scheduled_occurrences, initial_schema, schema_validator
    ) == _unconsolidated_pipeline_bytes(
        prefix_plan.scheduled_occurrences, initial_schema, schema_validator
    )
    cons_match = _consolidated_pipeline_bytes(
        explicit_plan.scheduled_occurrences, initial_schema, schema_validator
    ) == _consolidated_pipeline_bytes(
        prefix_plan.scheduled_occurrences, initial_schema, schema_validator
    )
    commands_match = explicit_plan.client_calls == prefix_plan.client_calls

    a_exp = explicit_plan.accounting
    a_pref = prefix_plan.accounting
    accounting_match = (
        a_exp.logical_sco_count == a_pref.logical_sco_count
        and a_exp.target_collection_count == a_pref.target_collection_count
        and a_exp.contiguous_run_count == a_pref.contiguous_run_count
        and a_exp.planned_client_call_count == a_pref.planned_client_call_count
        and a_exp.planned_update_entry_count == a_pref.planned_update_entry_count
        and a_exp.native_modifier_entry_count == a_pref.native_modifier_entry_count
        and a_exp.pipeline_update_entry_count == a_pref.pipeline_update_entry_count
        and a_exp.aggregation_stages_before_consolidation
        == a_pref.aggregation_stages_before_consolidation
        and a_exp.aggregation_stage_count == a_pref.aggregation_stage_count
        and a_exp.aggregation_stages_eliminated == a_pref.aggregation_stages_eliminated
        and a_exp.displaced_occurrence_count == a_pref.displaced_occurrence_count
        and a_exp.fused_operation_count == a_pref.fused_operation_count
    )

    all_ok = (
        ready_match
        and indices_match
        and provenance_match
        and schemas_match
        and uncons_match
        and cons_match
        and commands_match
        and accounting_match
    )
    return P1RepresentationEquivalenceReport(
        equivalent=all_ok,
        step_ready_sets_match=ready_match,
        selected_indices_match=indices_match,
        provenance_matches=provenance_match,
        final_schemas_match=schemas_match,
        unconsolidated_pipelines_match=uncons_match,
        consolidated_pipelines_match=cons_match,
        immutable_commands_match=commands_match,
        accounting_matches=accounting_match,
        explicit_plan=explicit_plan,
        prefix_ready_plan=prefix_plan,
    )


def assert_p1_representations_equivalent(
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
) -> P1RepresentationEquivalenceReport:
    """Assert 8-level equivalence between explicit-DAG P1 and prefix-ready P1."""
    report = compare_p1_representations(operations, initial_schema, validator=validator)
    if not report.equivalent:
        raise PlanIntegrityError(f"P1 representation equivalence failed: {report!r}")
    return report


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class MeasuredP1EquivalenceReport:
    """Equivalence report validating two already-built measured P1 plans directly (zero replanning)."""

    equivalent: bool
    accepted_provenance_valid: bool
    actual_configs_match: bool
    selected_indices_match: bool
    provenance_matches: bool
    initial_schemas_match: bool
    final_schemas_match: bool
    unconsolidated_pipelines_match: bool
    consolidated_pipelines_match: bool
    immutable_commands_match: bool
    accounting_matches: bool
    mismatch_reason: str | None
    explicit_plan: ReusableExecutionPlan | None
    prefix_ready_plan: ReusableExecutionPlan | None


def _compare_scheduled_occurrence_provenance(
    left_occs: Sequence[IndexedOccurrence],
    right_occs: Sequence[IndexedOccurrence],
) -> bool:
    return len(left_occs) == len(right_occs) and all(
        a.original_index == b.original_index
        and a.operation_snapshot == b.operation_snapshot
        and _encode_bson_wrapper(
            a.to_execution_operation().default_value
            if hasattr(a.to_execution_operation(), "default_value")
            else None
        )
        == _encode_bson_wrapper(
            b.to_execution_operation().default_value
            if hasattr(b.to_execution_operation(), "default_value")
            else None
        )
        for a, b in zip(left_occs, right_occs)
    )


def _compare_non_dag_plan_accounting(
    a_exp: PlanAccounting,
    a_pref: PlanAccounting,
) -> bool:
    return (
        a_exp.logical_sco_count == a_pref.logical_sco_count
        and a_exp.target_collection_count == a_pref.target_collection_count
        and a_exp.contiguous_run_count == a_pref.contiguous_run_count
        and a_exp.planned_client_call_count == a_pref.planned_client_call_count
        and a_exp.planned_update_entry_count == a_pref.planned_update_entry_count
        and a_exp.native_modifier_entry_count == a_pref.native_modifier_entry_count
        and a_exp.pipeline_update_entry_count == a_pref.pipeline_update_entry_count
        and a_exp.aggregation_stages_before_consolidation
        == a_pref.aggregation_stages_before_consolidation
        and a_exp.aggregation_stage_count == a_pref.aggregation_stage_count
        and a_exp.aggregation_stages_eliminated == a_pref.aggregation_stages_eliminated
        and a_exp.displaced_occurrence_count == a_pref.displaced_occurrence_count
        and a_exp.fused_operation_count == a_pref.fused_operation_count
    )


def compare_measured_p1_plans(
    explicit_measurement: PlannedBuildMeasurement,
    prefix_measurement: PlannedBuildMeasurement,
    *,
    expected_operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    expected_initial_schema: LogicalSchema,
    validator: LogicalSchemaValidator | None = None,
) -> MeasuredP1EquivalenceReport:
    """Verify exact equivalence between the two actual measured P1 plans without rebuilding plans.

    Validates accepted weakref provenance, requested representation, logical schema,
    original occurrence provenance, emitted order, schemas, pipelines, canonical commands,
    and non-DAG PlanAccounting (ignoring explicit-DAG graph node/edge counts and build times).
    """
    reasons: list[str] = []
    if not isinstance(explicit_measurement, PlannedBuildMeasurement) or not isinstance(
        prefix_measurement, PlannedBuildMeasurement
    ):
        return MeasuredP1EquivalenceReport(
            equivalent=False,
            accepted_provenance_valid=False,
            actual_configs_match=False,
            selected_indices_match=False,
            provenance_matches=False,
            initial_schemas_match=False,
            final_schemas_match=False,
            unconsolidated_pipelines_match=False,
            consolidated_pipelines_match=False,
            immutable_commands_match=False,
            accounting_matches=False,
            mismatch_reason="Expected PlannedBuildMeasurement instances for both P1 representations.",
            explicit_plan=(
                explicit_measurement.plan
                if isinstance(explicit_measurement, PlannedBuildMeasurement)
                else None
            ),
            prefix_ready_plan=(
                prefix_measurement.plan
                if isinstance(prefix_measurement, PlannedBuildMeasurement)
                else None
            ),
        )

    explicit_plan = explicit_measurement.plan
    prefix_plan = prefix_measurement.plan
    schema_validator = validator or LogicalSchemaValidator()

    accepted_ok = True
    try:
        _verify_accepted_record_header_invariants(
            explicit_plan,
            expected_database_name=expected_initial_schema.name,
            expected_config=MigrationConfig.P1,
            expected_p1_representation=P1Representation.EXPLICIT_DAG,
            require_accepted=True,
            _pending_record=None,
        )
        _verify_accepted_record_header_invariants(
            prefix_plan,
            expected_database_name=expected_initial_schema.name,
            expected_config=MigrationConfig.P1,
            expected_p1_representation=P1Representation.PREFIX_READY,
            require_accepted=True,
            _pending_record=None,
        )
    except Exception as exc:
        accepted_ok = False
        reasons.append(f"accepted_record_check_failed:{exc}")

    initial_schemas_ok = True
    try:
        _assert_logical_schema_matches_frozen(
            explicit_plan.frozen_initial_schema,
            expected_initial_schema,
            context="compare_measured_p1_plans(explicit.initial_schema)",
        )
        _assert_logical_schema_matches_frozen(
            prefix_plan.frozen_initial_schema,
            expected_initial_schema,
            context="compare_measured_p1_plans(prefix.initial_schema)",
        )
        if explicit_plan.frozen_initial_schema != prefix_plan.frozen_initial_schema:
            initial_schemas_ok = False
            reasons.append("initial_schemas_differ")
    except Exception as exc:
        initial_schemas_ok = False
        reasons.append(f"initial_schema_mismatch:{exc}")

    request_provenance_ok = True
    try:
        _verify_expected_operations_provenance(
            expected_operations, explicit_plan.original_occurrences
        )
        _verify_expected_operations_provenance(
            expected_operations, prefix_plan.original_occurrences
        )
    except Exception as exc:
        request_provenance_ok = False
        reasons.append(f"request_operations_mismatch:{exc}")

    actual_configs_ok = (
        explicit_plan.actual_config == MigrationConfig.P1
        and prefix_plan.actual_config == MigrationConfig.P1
        and not explicit_plan.fallback_used
        and not prefix_plan.fallback_used
    )
    if not actual_configs_ok:
        reasons.append(
            f"actual_config_mismatch(explicit={explicit_plan.actual_config.value}/fb={explicit_plan.fallback_used}, "
            f"prefix={prefix_plan.actual_config.value}/fb={prefix_plan.fallback_used})"
        )

    indices_ok = (
        explicit_plan.actual_emitted_occurrence_indices
        == prefix_plan.actual_emitted_occurrence_indices
    )
    if not indices_ok:
        reasons.append("selected_indices_mismatch")

    scheduled_prov_ok = request_provenance_ok and _compare_scheduled_occurrence_provenance(
        explicit_plan.scheduled_occurrences, prefix_plan.scheduled_occurrences
    )
    if request_provenance_ok and not scheduled_prov_ok:
        reasons.append("scheduled_occurrence_provenance_mismatch")

    final_schemas_ok = explicit_plan.frozen_final_schema == prefix_plan.frozen_final_schema
    if not final_schemas_ok:
        reasons.append("final_schemas_mismatch")

    uncons_ok = False
    cons_ok = False
    if accepted_ok and initial_schemas_ok and request_provenance_ok:
        try:
            uncons_ok = _unconsolidated_pipeline_bytes(
                explicit_plan.scheduled_occurrences, expected_initial_schema, schema_validator
            ) == _unconsolidated_pipeline_bytes(
                prefix_plan.scheduled_occurrences, expected_initial_schema, schema_validator
            )
            if not uncons_ok:
                reasons.append("unconsolidated_pipelines_mismatch")
        except Exception as exc:
            uncons_ok = False
            reasons.append(f"unconsolidated_pipeline_error:{exc}")
        try:
            cons_ok = _consolidated_pipeline_bytes(
                explicit_plan.scheduled_occurrences, expected_initial_schema, schema_validator
            ) == _consolidated_pipeline_bytes(
                prefix_plan.scheduled_occurrences, expected_initial_schema, schema_validator
            )
            if not cons_ok:
                reasons.append("consolidated_pipelines_mismatch")
        except Exception as exc:
            cons_ok = False
            reasons.append(f"consolidated_pipeline_error:{exc}")
    else:
        reasons.append("pipeline_checks_skipped_due_to_provenance_or_schema_failure")

    commands_ok = explicit_plan.client_calls == prefix_plan.client_calls
    if not commands_ok:
        reasons.append("immutable_commands_mismatch")

    accounting_ok = _compare_non_dag_plan_accounting(
        explicit_plan.accounting, prefix_plan.accounting
    )
    if not accounting_ok:
        reasons.append("non_dag_accounting_mismatch")

    all_ok = (
        accepted_ok
        and actual_configs_ok
        and initial_schemas_ok
        and indices_ok
        and scheduled_prov_ok
        and final_schemas_ok
        and uncons_ok
        and cons_ok
        and commands_ok
        and accounting_ok
    )
    return MeasuredP1EquivalenceReport(
        equivalent=all_ok,
        accepted_provenance_valid=accepted_ok,
        actual_configs_match=actual_configs_ok,
        selected_indices_match=indices_ok,
        provenance_matches=scheduled_prov_ok,
        initial_schemas_match=initial_schemas_ok,
        final_schemas_match=final_schemas_ok,
        unconsolidated_pipelines_match=uncons_ok,
        consolidated_pipelines_match=cons_ok,
        immutable_commands_match=commands_ok,
        accounting_matches=accounting_ok,
        mismatch_reason="; ".join(reasons) if reasons else None,
        explicit_plan=explicit_plan,
        prefix_ready_plan=prefix_plan,
    )


def verify_measured_p1_plans_equivalent(
    explicit_measurement: PlannedBuildMeasurement,
    prefix_measurement: PlannedBuildMeasurement,
    *,
    expected_operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    expected_initial_schema: LogicalSchema,
    validator: LogicalSchemaValidator | None = None,
) -> MeasuredP1EquivalenceReport:
    """Assert that two measured P1 build results agree completely; raises PlanIntegrityError otherwise."""
    report = compare_measured_p1_plans(
        explicit_measurement,
        prefix_measurement,
        expected_operations=expected_operations,
        expected_initial_schema=expected_initial_schema,
        validator=validator,
    )
    if not report.equivalent:
        raise PlanIntegrityError(
            f"Measured P1 representation equivalence failed: {report.mismatch_reason}"
        )
    return report


def build_b2_execution_plan(
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
) -> ReusableExecutionPlan:
    """Construct the immutable B2 ordered-bulk execution plan over contiguous runs."""
    return build_execution_plan(
        MigrationConfig.B2,
        operations,
        initial_schema,
        validator=validator,
    )


def execute_b2_migration(
    db: Database[Any],
    initial_schema: LogicalSchema,
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    *,
    validator: LogicalSchemaValidator | None = None,
    require_non_empty_collections: bool = True,
) -> ExecutedPlanResult:
    """Validate upfront, build B2 ordered bulk runs, and execute against MongoDB."""
    plan = build_b2_execution_plan(operations, initial_schema, validator=validator)
    return execute_execution_plan(
        db,
        plan,
        require_non_empty_collections=require_non_empty_collections,
        validator=validator,
        expected_initial_schema=initial_schema,
        expected_operations=operations,
        expected_config=MigrationConfig.B2,
    )


class OrderedBulkExecutor:
    """Adapted Orion-style consecutive ordered bulk_write baseline (B2) executor."""

    baseline_label: str = "adapted_orion_ordered_bulk_B2"

    def __init__(
        self,
        db: Database[Any],
        validator: LogicalSchemaValidator | None = None,
        *,
        require_non_empty_collections: bool = True,
    ) -> None:
        self._db = db
        self._validator = validator or LogicalSchemaValidator()
        self._require_non_empty_collections = require_non_empty_collections

    def plan(
        self,
        initial_schema: LogicalSchema,
        operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    ) -> ReusableExecutionPlan:
        return build_b2_execution_plan(
            operations, initial_schema, validator=self._validator
        )

    def execute_plan(
        self,
        plan: ReusableExecutionPlan,
        *,
        expected_initial_schema: LogicalSchema | None = None,
        expected_operations: Sequence[SchemaChangeOperation | IndexedOccurrence] | None = None,
    ) -> ExecutedPlanResult:
        if plan.actual_config != MigrationConfig.B2 or plan.requested_config != MigrationConfig.B2:
            raise PlanIntegrityError(
                f"OrderedBulkExecutor requires B2 plan, got requested={plan.requested_config.value!r}, "
                f"actual={plan.actual_config.value!r}."
            )
        return execute_execution_plan(
            self._db,
            plan,
            require_non_empty_collections=self._require_non_empty_collections,
            validator=self._validator,
            expected_initial_schema=expected_initial_schema,
            expected_operations=expected_operations,
            expected_config=MigrationConfig.B2,
        )

    def execute(
        self,
        initial_schema: LogicalSchema,
        operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    ) -> ExecutedPlanResult:
        return execute_b2_migration(
            self._db,
            initial_schema,
            operations,
            validator=self._validator,
            require_non_empty_collections=self._require_non_empty_collections,
        )

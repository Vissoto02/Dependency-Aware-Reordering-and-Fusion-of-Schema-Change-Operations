"""Phase 2.3 experimental same-collection SCO-to-aggregation-pipeline fusion module.

This is a feasibility prototype ONLY:
- Preserves original logical operation order (no dependency graph or reordering).
- Preserves individual logical operation effects (no redundant-op elimination).
- Targets a single non-empty collection using the four Phase 2.2 SCOs.
- Rejects candidates whenever safe, order-preserving translation cannot be ensured.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Sequence

from pymongo.database import Database
from pymongo.errors import PyMongoError

from .operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from .schema import (
    LogicalSchema,
    LogicalSchemaValidator,
    SchemaValidationError,
    UnsupportedOperationError,
)
from .types import (
    ORION_BSON_TYPE_CODES,
    get_cast_bson_type_code,
    resolve_add_default,
)


class FusionRejectionError(ValueError):
    """Raised when a candidate SCO sequence cannot be safely fused."""


@dataclass(frozen=True)
class OperationTranslation:
    """Mapping from one logical SCO to its sequential aggregation pipeline stages."""

    index: int
    operation: SchemaChangeOperation
    operation_kind: str
    stages: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class FusionPlan:
    """Single-pipeline representation separating logical, stage, and update-op counts."""

    collection: str
    logical_operations: tuple[SchemaChangeOperation, ...]
    per_operation_translations: tuple[OperationTranslation, ...]
    pipeline_stages: list[dict[str, Any]]
    upsert: bool
    update_operation_count: int = 1
    execution_note: str = (
        "Reduces individual MongoDB update_many operations from k to 1 in driver/command "
        "terms; physical collection scan behavior must be measured separately via MongoDB "
        "diagnostics and is not assumed from operation counts alone."
    )

    @property
    def logical_op_count(self) -> int:
        return len(self.logical_operations)

    @property
    def pipeline_stage_count(self) -> int:
        return len(self.pipeline_stages)


@dataclass(frozen=True)
class FusionExecutionResult:
    """Telemetry and schema outcome from executing one fused pipeline."""

    plan: FusionPlan
    initial_schema: LogicalSchema | None
    final_schema: LogicalSchema | None
    matched_count: int
    modified_count: int
    upserted_count: int
    upserted_id: Any
    applied: bool = True


class FusionExecutionError(RuntimeError):
    """Raised when MongoDB rejects or aborts a fused update_many pipeline."""

    def __init__(self, *, plan: FusionPlan, original_error: Exception) -> None:
        self.plan = plan
        self.original_error = original_error
        super().__init__(
            f"Fused pipeline execution failed on collection {plan.collection!r} "
            f"({plan.logical_op_count} logical ops, {plan.pipeline_stage_count} stages): "
            f"{original_error}"
        )


def _validate_scope_without_schema(op: SchemaChangeOperation) -> None:
    """Validate structural/scope safety even when running raw (schema-less) probes."""
    if not isinstance(op, (AddAttrOp, DeleteFeatureOp, RenameFeatureOp, CastAttrOp)):
        raise FusionRejectionError(
            f"Unsupported SCO type for pipeline fusion: {type(op).__name__}"
        )
    if op.for_all or op.collection == "*":
        raise FusionRejectionError(
            "Wildcard ('*') selectors are excluded from Phase 2.3 fusion."
        )
    if op.selector_variations:
        raise FusionRejectionError(
            "Variation-specific selectors are excluded from Phase 2.3 fusion."
        )
    if not op.collection or not isinstance(op.collection, str):
        raise FusionRejectionError("Collection name must be a non-empty string.")

    if isinstance(op, AddAttrOp):
        names = [op.attribute]
    elif isinstance(op, DeleteFeatureOp):
        names = list(op.attributes)
    elif isinstance(op, RenameFeatureOp):
        if op.source_attribute == op.target_attribute:
            raise FusionRejectionError(
                f"Self-rename ({op.source_attribute!r} -> {op.target_attribute!r}) "
                "cannot be translated safely: native $rename fails whereas pipeline "
                "$set+$unset would delete the field."
            )
        names = [op.source_attribute, op.target_attribute]
    elif isinstance(op, CastAttrOp):
        names = list(op.attributes)
    else:  # pragma: no cover - guarded above
        names = []

    if not names:
        raise FusionRejectionError("Operation must target at least one attribute.")

    if isinstance(op, (DeleteFeatureOp, CastAttrOp)) and len(set(names)) != len(names):
        raise FusionRejectionError(
            f"Duplicate attributes in single {type(op).__name__} target list: {names!r}"
        )

    for name in names:
        if not name or not isinstance(name, str) or name.strip() != name:
            raise FusionRejectionError(f"Invalid attribute name: {name!r}")
        if "." in name:
            raise FusionRejectionError(
                f"Nested field paths are excluded from Phase 2.3 fusion: {name!r}"
            )
        if name == "_id":
            raise FusionRejectionError(
                "Modifying '_id' is excluded from Phase 2.3 fusion."
            )
        if name.startswith("$"):
            raise FusionRejectionError(
                f"Top-level attribute names starting with '$' are invalid: {name!r}"
            )


def translate_sco_to_pipeline_stages(
    op: SchemaChangeOperation,
    *,
    allow_unverified_bson_codes: bool = False,
) -> tuple[str, tuple[dict[str, Any], ...]]:
    """Translate a single supported SCO into ordered MongoDB update pipeline stage(s)."""
    _validate_scope_without_schema(op)

    if isinstance(op, AddAttrOp):
        try:
            default_val = resolve_add_default(op.data_type, op.default_value)
        except ValueError as exc:
            raise FusionRejectionError(str(exc)) from exc
        stage = {"$addFields": {op.attribute: {"$literal": default_val}}}
        return "ADD_ATTR", (stage,)

    if isinstance(op, DeleteFeatureOp):
        stage = {"$unset": list(op.attributes)}
        return "DELETE", (stage,)

    if isinstance(op, RenameFeatureOp):
        src = op.source_attribute
        dst = op.target_attribute
        # Explicit missing-field checks (never $ifNull) preserve:
        # 1) missing src + missing dst -> dst stays missing ($$REMOVE)
        # 2) missing src + existing dst (including null) -> dst unchanged
        # 3) existing src (including null/False/0) -> dst = src, src removed
        set_stage = {
            "$set": {
                dst: {
                    "$cond": {
                        "if": {"$ne": [{"$type": f"${src}"}, "missing"]},
                        "then": f"${src}",
                        "else": {
                            "$cond": {
                                "if": {"$ne": [{"$type": f"${dst}"}, "missing"]},
                                "then": f"${dst}",
                                "else": "$$REMOVE",
                            }
                        },
                    }
                }
            }
        }
        unset_stage = {"$unset": [src]}
        return "RENAME", (set_stage, unset_stage)

    if isinstance(op, CastAttrOp):
        if allow_unverified_bson_codes:
            if op.target_type not in ORION_BSON_TYPE_CODES:
                raise FusionRejectionError(
                    f"No Orion BSON code defined for {op.target_type!r}"
                )
            bson_code = ORION_BSON_TYPE_CODES[op.target_type]
        else:
            try:
                bson_code = get_cast_bson_type_code(op.target_type)
            except ValueError as exc:
                raise FusionRejectionError(str(exc)) from exc

        set_stage = {
            "$set": {
                attr: {"$convert": {"input": f"${attr}", "to": bson_code}}
                for attr in op.attributes
            }
        }
        return "CAST_ATTR", (set_stage,)

    raise FusionRejectionError(f"Unsupported operation: {type(op).__name__}")


def build_fused_pipeline(
    operations: Sequence[SchemaChangeOperation],
    *,
    initial_schema: LogicalSchema | None = None,
    validator: LogicalSchemaValidator | None = None,
    allow_unverified_bson_codes: bool = False,
) -> tuple[FusionPlan, LogicalSchema | None]:
    """Build an order-preserving single-pipeline plan for one collection.

    Note on upsert semantics:
    - For a standalone single AddAttrOp (len == 1), `upsert=True` matches B1.
    - For multi-op fused pipelines (len >= 2), `upsert=False` is used because valid
      research workloads target non-empty collections and empty-collection upsert
      behavior cannot preserve multi-step partial failures or DELETE-then-ADD
      equivalences across arbitrary pipelines.
    """
    if not operations:
        raise FusionRejectionError("Cannot fuse an empty operation sequence.")

    # Scope & single-collection check before translation
    for op in operations:
        _validate_scope_without_schema(op)

    collections = {op.collection for op in operations}
    if len(collections) > 1:
        raise FusionRejectionError(
            f"Single-pipeline fusion requires operations targeting one collection, "
            f"got {sorted(collections)}."
        )
    target_collection = operations[0].collection

    final_schema: LogicalSchema | None = None
    if initial_schema is not None:
        schema_validator = validator or LogicalSchemaValidator()
        try:
            final_schema = schema_validator.validate_and_apply_sequence(
                initial_schema, operations
            )
        except (SchemaValidationError, UnsupportedOperationError) as exc:
            raise FusionRejectionError(
                f"Logical schema validation rejected fusion candidate: {exc}"
            ) from exc

    translations: list[OperationTranslation] = []
    stages: list[dict[str, Any]] = []
    for idx, op in enumerate(operations):
        kind, op_stages = translate_sco_to_pipeline_stages(
            op,
            allow_unverified_bson_codes=allow_unverified_bson_codes,
        )
        translations.append(
            OperationTranslation(
                index=idx,
                operation=op,
                operation_kind=kind,
                stages=op_stages,
            )
        )
        stages.extend(op_stages)

    upsert = len(operations) == 1 and isinstance(operations[0], AddAttrOp)

    plan = FusionPlan(
        collection=target_collection,
        logical_operations=tuple(operations),
        per_operation_translations=tuple(translations),
        pipeline_stages=stages,
        upsert=upsert,
        update_operation_count=1,
    )
    return plan, final_schema


class ExperimentalFusionExecutor:
    """Executes a fused single-collection aggregation update pipeline on MongoDB."""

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

    def execute(
        self,
        operations: Sequence[SchemaChangeOperation],
        *,
        initial_schema: LogicalSchema | None = None,
        allow_unverified_bson_codes: bool = False,
    ) -> FusionExecutionResult:
        plan, final_schema = build_fused_pipeline(
            operations,
            initial_schema=initial_schema,
            validator=self._validator,
            allow_unverified_bson_codes=allow_unverified_bson_codes,
        )

        if self._require_non_empty_collections:
            self._verify_collection_non_empty(plan.collection)

        try:
            res = self._db[plan.collection].update_many(
                {},
                plan.pipeline_stages,
                upsert=plan.upsert,
            )
        except PyMongoError as exc:
            raise FusionExecutionError(plan=plan, original_error=exc) from exc

        return FusionExecutionResult(
            plan=plan,
            initial_schema=initial_schema,
            final_schema=final_schema,
            matched_count=res.matched_count,
            modified_count=res.modified_count,
            upserted_count=1 if res.upserted_id is not None else 0,
            upserted_id=res.upserted_id,
            applied=True,
        )

    def _verify_collection_non_empty(self, coll_name: str) -> None:
        existing = set(self._db.list_collection_names())
        if coll_name not in existing:
            raise FusionRejectionError(
                f"Target collection {coll_name!r} does not exist in MongoDB "
                f"database {self._db.name!r} (outside normal non-empty workload scope)."
            )
        if self._db[coll_name].count_documents({}, limit=1) == 0:
            raise FusionRejectionError(
                f"Target collection {coll_name!r} is empty (0 documents) in "
                f"database {self._db.name!r} (outside normal non-empty workload scope)."
            )

"""Phase 3.3 comprehensive correctness suite, independent expected-state engine, and negative/boundary workloads.

STRICT SEPARATION CONSTRAINT:
- Does NOT modify or rely on ``src.scheduler``, ``src.generator``,
  ``src.fusion_feasibility``, ``src.stage_consolidation``, or
  ``src.execution_plans`` to compute expected post-migration states.
- ``compute_independent_expected_state`` independently interprets the four SCOs
  from first principles (Document 10 Sections 4.2-4.3 & verified MongoDB 8.0.38
  $addFields/$unset/$rename/$convert semantics) over the admitted BSON domain.
- Any runtime value outside the explicitly modeled conversion rules raises
  ``IndependentOracleUnsupportedError`` rather than guessing.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import math
import random
import re
from typing import Any, Callable, Iterable, Mapping, Sequence
import uuid

from bson import Binary, Decimal128, Int64, ObjectId, Timestamp
from bson.datetime_ms import DatetimeMS
from pymongo.database import Database
from pymongo.monitoring import CommandFailedEvent, CommandListener, CommandStartedEvent, CommandSucceededEvent

from src.bson_equivalence import (
    EquivalenceReport,
    compare_complete_migration_states,
    read_collection_documents,
)
from src.execution_plans import (
    ExecutedPlanResult,
    MigrationConfig,
    P1Representation,
    ReusableExecutionPlan,
    assert_p1_representations_equivalent,
    build_execution_plan,
    execute_execution_plan,
)
from src.operations import (
    OMITTED,
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from src.schema import LogicalCollection, LogicalField, LogicalSchema
from src.types import DataType

INT32_MIN = -(2**31)
INT32_MAX = 2**31 - 1
INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
_INT_STR_RE = re.compile(r"^[+-]?\d+$")
_DEC_STR_RE = re.compile(r"^[+-]?\d+(?:\.\d+)?$")
_OID_HEX_RE = re.compile(r"^[0-9a-fA-F]{24}$")

ALL_A1_TAGS: tuple[str, ...] = (
    "indep_add_delete",
    "indep_mixed_add_cast_delete",
    "dep_chain_same_field",
    "dep_chain_rename_prop",
    "mixed_indep_and_dep",
    "repeated_target_same_field",
    "multi_coll_interleaved",
    "shared_field_names_across_colls",
    "already_adjacent_compatible",
    "zero_or_limited_consolidation",
    "k1_pattern",
    "k2_pattern",
    "blocked_middle_chain",
    "rename_chain_and_protected_boundary",
    "repeated_sco_object_ref",
    "multi_attr_delete_cast",
)

ALL_A2_TAGS: tuple[str, ...] = (
    "missing_vs_null",
    "rename_present_missing_null_stray_dst",
    "delete_physically_absent_declared",
    "convertible_casts",
    "add_implicit_explicit_null_literals",
    "nested_arrays_ordered_maps",
    "int32_vs_int64",
    "bool_vs_int",
    "signed_neg_pos_zero",
    "dollar_prefixed_literals_maps",
    "untouched_supported_raw_bson",
    "untouched_collection_and_unmodeled_fields",
)

ACTIVE_SEVEN_CONFIGS: tuple[MigrationConfig, ...] = (
    MigrationConfig.B1,
    MigrationConfig.B2,
    MigrationConfig.C1,
    MigrationConfig.C2,
    MigrationConfig.C3,
    MigrationConfig.C4,
    MigrationConfig.P1,
)


class IndependentOracleError(ValueError):
    """Raised when independent expected-state calculation encounters invalid schema or data."""


class IndependentOracleUnsupportedError(IndependentOracleError):
    """Raised when a value falls outside the explicitly modeled independent conversion subset."""


@dataclass(frozen=True)
class IndependentExpectedState:
    """First-principles expected end state without invoking planner/fusion/executor."""

    final_schema: LogicalSchema
    final_docs_by_coll: dict[str, list[dict[str, Any]]]
    touched_fields_by_coll: dict[str, set[str]]


# ---------------------------------------------------------------------------
# Independent first-principles BSON & SCO interpreter (zero optimizer imports)
# ---------------------------------------------------------------------------


def deep_copy_bson_value(value: Any) -> Any:
    """Deep-copy Python/BSON values while preserving exact BSON types and -0.0 sign."""
    if value is None or type(value) in (bool, int, float, str, bytes):
        return value
    if type(value) is Int64:
        return Int64(int(value))
    if type(value) is ObjectId:
        return ObjectId(value.binary)
    if type(value) is Decimal128:
        return Decimal128.from_bid(value.bid)
    if type(value) is Binary:
        return bytes(value) if value.subtype == 0 else Binary(bytes(value), value.subtype)
    if isinstance(value, Binary):
        return bytes(value) if value.subtype == 0 else Binary(bytes(value), value.subtype)
    if type(value) is Timestamp:
        return Timestamp(value.time, value.inc)
    if type(value) is DatetimeMS:
        return DatetimeMS(int(value))
    if isinstance(value, datetime):
        aware = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
        ms = int((aware - _EPOCH_UTC) // timedelta(milliseconds=1))
        return _EPOCH_UTC + timedelta(milliseconds=ms)
    if isinstance(value, list):
        return [deep_copy_bson_value(item) for item in value]
    if isinstance(value, dict):
        return {k: deep_copy_bson_value(v) for k, v in value.items()}
    raise IndependentOracleError(f"Unsupported BSON value type in independent oracle: {type(value).__name__}")


def _normalize_nested_bson_value(value: Any, *, depth: int = 0) -> Any:
    """Normalize nested values according to raw BSON wire encoding rules."""
    if depth > 32:
        raise IndependentOracleError("Nested default exceeds BSON depth bound.")
    if value is None or type(value) in (bool, float, str, bytes):
        if type(value) is float and not math.isfinite(value):
            raise IndependentOracleError("Non-finite float not admitted.")
        return value
    if type(value) is Int64:
        iv = int(value)
        if not (INT64_MIN <= iv <= INT64_MAX):
            raise IndependentOracleError(f"Int64 out of range: {iv}")
        return Int64(iv)
    if type(value) is int:
        if INT32_MIN <= value <= INT32_MAX:
            return value
        if INT64_MIN <= value <= INT64_MAX:
            return Int64(value)
        raise IndependentOracleError(f"Integer exceeds signed BSON Int64 range: {value}")
    if isinstance(value, Binary):
        return bytes(value) if value.subtype == 0 else Binary(bytes(value), value.subtype)
    if type(value) in (ObjectId, Decimal128, Timestamp, DatetimeMS) or isinstance(value, datetime):
        return deep_copy_bson_value(value)
    if type(value) is list:
        return [_normalize_nested_bson_value(item, depth=depth + 1) for item in value]
    if type(value) is dict:
        out: dict[str, Any] = {}
        for k, v in value.items():
            if type(k) is not str or "\x00" in k:
                raise IndependentOracleError(f"Invalid nested BSON key: {k!r}")
            out[k] = _normalize_nested_bson_value(v, depth=depth + 1)
        return out
    raise IndependentOracleError(f"Unsupported nested value type: {type(value).__name__}")


def resolve_independent_add_default(data_type: DataType | None, default_value: Any) -> Any:
    """Independently resolve deterministic ADD ATTR defaults from Document 10 Section 4.2."""
    if default_value is OMITTED:
        if data_type is None or data_type == DataType.NULL:
            return None
        if data_type in (DataType.INTEGER, DataType.INT, DataType.NUMBER):
            return 0
        if data_type in (DataType.FLOAT, DataType.DOUBLE):
            return 0.0
        if data_type in (DataType.BOOL, DataType.BOOLEAN):
            return False
        if data_type == DataType.STRING:
            return ""
        if data_type in (DataType.LIST, DataType.SET, DataType.TUPLE):
            return []
        if data_type == DataType.MAP:
            return {}
        raise IndependentOracleError(
            f"OMITTED default disallowed for {data_type!r} in independent specification."
        )

    if default_value is None:
        return None
    if data_type is None or data_type == DataType.NULL:
        raise IndependentOracleError("Non-null explicit default disallowed for Null/untyped ADD ATTR.")
    if data_type in (DataType.INTEGER, DataType.INT, DataType.NUMBER):
        if type(default_value) is not int or not (INT32_MIN <= default_value <= INT32_MAX):
            raise IndependentOracleError(f"Invalid Int32 ADD default: {default_value!r}")
        return default_value
    if data_type in (DataType.FLOAT, DataType.DOUBLE):
        if type(default_value) not in (int, float):
            raise IndependentOracleError(f"Invalid Double ADD default: {default_value!r}")
        fv = float(default_value)
        if not math.isfinite(fv):
            raise IndependentOracleError(f"Non-finite Double ADD default: {default_value!r}")
        return fv
    if data_type in (DataType.BOOL, DataType.BOOLEAN):
        if type(default_value) is not bool:
            raise IndependentOracleError(f"Invalid Bool ADD default: {default_value!r}")
        return default_value
    if data_type == DataType.STRING:
        if type(default_value) is not str:
            raise IndependentOracleError(f"Invalid String ADD default: {default_value!r}")
        return default_value
    if data_type == DataType.IDENTIFIER:
        if type(default_value) is not ObjectId:
            raise IndependentOracleError(f"Invalid Identifier ADD default: {default_value!r}")
        return ObjectId(default_value.binary)
    if data_type == DataType.TIMESTAMP:
        raise IndependentOracleError("Non-null Timestamp ADD default excluded.")
    if data_type in (DataType.LIST, DataType.SET, DataType.TUPLE):
        if type(default_value) is not list:
            raise IndependentOracleError(f"Expected list for {data_type.value}, got {type(default_value).__name__}")
        return _normalize_nested_bson_value(default_value)
    if data_type == DataType.MAP:
        if type(default_value) is not dict:
            raise IndependentOracleError(f"Expected dict for Map, got {type(default_value).__name__}")
        return _normalize_nested_bson_value(default_value)
    raise IndependentOracleError(f"Unsupported DataType in ADD default: {data_type!r}")


def _independent_convert_value(value: Any, target_type: DataType, *, is_missing: bool) -> Any:
    """Explicitly modeled MongoDB 8.0.38 $convert rules (no guessing on unknown inputs)."""
    if is_missing or value is None:
        return None

    group = target_type.canonical_group
    if group == "int32":
        if type(value) is bool:
            return 1 if value else 0
        if type(value) is int:
            if not (INT32_MIN <= value <= INT32_MAX):
                raise IndependentOracleError(f"Int32 cast overflow: {value}")
            return value
        if type(value) is Int64:
            iv = int(value)
            if not (INT32_MIN <= iv <= INT32_MAX):
                raise IndependentOracleError(f"Int64 -> Int32 cast overflow: {iv}")
            return iv
        if type(value) is float:
            if not math.isfinite(value):
                raise IndependentOracleError("Non-finite float cast to Int32")
            trunc = int(math.trunc(value))
            if not (INT32_MIN <= trunc <= INT32_MAX):
                raise IndependentOracleError(f"Double -> Int32 cast overflow: {value}")
            return trunc
        if type(value) is str:
            if not _INT_STR_RE.fullmatch(value):
                raise IndependentOracleUnsupportedError(
                    f"String {value!r} outside exact integer-string $convert subset for Int32."
                )
            iv = int(value)
            if not (INT32_MIN <= iv <= INT32_MAX):
                raise IndependentOracleError(f"String -> Int32 cast overflow: {value!r}")
            return iv
        raise IndependentOracleUnsupportedError(
            f"Input type {type(value).__name__} outside explicit Int32 conversion subset."
        )

    if group == "double":
        if type(value) is bool:
            return 1.0 if value else 0.0
        if type(value) is int:
            return float(value)
        if type(value) is Int64:
            iv = int(value)
            if abs(iv) > 2**53:
                raise IndependentOracleUnsupportedError("Large Int64 -> Double precision boundary excluded.")
            return float(iv)
        if type(value) is float:
            if not math.isfinite(value):
                raise IndependentOracleError("Non-finite double.")
            return value
        if type(value) is str:
            if not _DEC_STR_RE.fullmatch(value):
                raise IndependentOracleUnsupportedError(
                    f"String {value!r} outside exact decimal-string $convert subset for Double."
                )
            fv = float(value)
            if not math.isfinite(fv):
                raise IndependentOracleError(f"Overflow converting {value!r} to Double.")
            return fv
        raise IndependentOracleUnsupportedError(
            f"Input type {type(value).__name__} outside explicit Double conversion subset."
        )

    if group == "bool":
        if type(value) is bool:
            return value
        if type(value) is int:
            return value != 0
        if type(value) is Int64:
            return int(value) != 0
        if type(value) is float:
            return value != 0.0
        if type(value) is str:
            # Verified against MongoDB 8.0.38 $convert(to: 8): every string coerces to True.
            return True
        raise IndependentOracleUnsupportedError(
            f"Input type {type(value).__name__} outside explicit Bool conversion subset."
        )

    if group == "string":
        if type(value) is str:
            return value
        if type(value) is bool:
            return "true" if value else "false"
        if type(value) is int:
            return str(value)
        if type(value) is Int64:
            return str(int(value))
        if type(value) is float:
            if not math.isfinite(value):
                raise IndependentOracleError("Non-finite double cast to String.")
            if value == 0.0:
                return "-0" if math.copysign(1.0, value) < 0 else "0"
            if abs(value) >= 1e15:
                raise IndependentOracleUnsupportedError(
                    f"Large float {value!r} formatting outside conservative integer/fraction subset."
                )
            if value.is_integer():
                return str(int(value))
            return str(value)
        if type(value) is ObjectId:
            return str(value)
        raise IndependentOracleUnsupportedError(
            f"Input type {type(value).__name__} outside explicit String conversion subset."
        )

    if group == "identifier":
        if type(value) is ObjectId:
            return ObjectId(value.binary)
        if type(value) is str and _OID_HEX_RE.fullmatch(value):
            return ObjectId(value.lower())
        raise IndependentOracleUnsupportedError(
            f"Input {value!r} ({type(value).__name__}) cannot convert to ObjectId in explicit subset."
        )

    raise IndependentOracleUnsupportedError(f"Unsupported CAST target type: {target_type!r}")


def compute_independent_expected_state(
    db_name: str,
    operations: Sequence[SchemaChangeOperation],
    initial_schema: LogicalSchema,
    initial_docs_by_coll: Mapping[str, Sequence[Mapping[str, Any]]],
) -> IndependentExpectedState:
    """Compute expected final schema, expected docs, and touched fields from first principles.

    Never imports or calls planner, scheduler, generator, fusion, or stage consolidation.
    """
    schema_map: dict[str, dict[str, DataType | None]] = {
        cname: {fname: fobj.data_type for fname, fobj in coll.fields.items()}
        for cname, coll in initial_schema.collections.items()
    }
    docs_by_coll: dict[str, list[dict[str, Any]]] = {
        cname: [deep_copy_bson_value(dict(doc)) for doc in docs]
        for cname, docs in initial_docs_by_coll.items()
    }
    touched: dict[str, set[str]] = {cname: set() for cname in initial_docs_by_coll}

    for step_idx, op in enumerate(operations):
        if op.collection not in schema_map or op.collection not in docs_by_coll:
            raise IndependentOracleError(f"Op[{step_idx}] references unknown collection {op.collection!r}")
        cschema = schema_map[op.collection]
        cdocs = docs_by_coll[op.collection]
        ctouched = touched.setdefault(op.collection, set())

        if isinstance(op, AddAttrOp):
            if op.attribute in cschema:
                raise IndependentOracleError(
                    f"Op[{step_idx}] duplicate ADD {op.collection}.{op.attribute}"
                )
            resolved = resolve_independent_add_default(op.data_type, op.default_value)
            cschema[op.attribute] = op.data_type
            ctouched.add(op.attribute)
            for doc in cdocs:
                doc[op.attribute] = deep_copy_bson_value(resolved)

        elif isinstance(op, DeleteFeatureOp):
            for attr in op.attributes:
                if attr not in cschema:
                    raise IndependentOracleError(
                        f"Op[{step_idx}] DELETE missing field {op.collection}.{attr}"
                    )
            for attr in op.attributes:
                del cschema[attr]
                ctouched.add(attr)
                for doc in cdocs:
                    doc.pop(attr, None)

        elif isinstance(op, RenameFeatureOp):
            if op.source_attribute not in cschema:
                raise IndependentOracleError(
                    f"Op[{step_idx}] RENAME missing src {op.collection}.{op.source_attribute}"
                )
            if op.target_attribute in cschema:
                raise IndependentOracleError(
                    f"Op[{step_idx}] RENAME existing dst {op.collection}.{op.target_attribute}"
                )
            src_dt = cschema.pop(op.source_attribute)
            cschema[op.target_attribute] = src_dt
            ctouched.add(op.source_attribute)
            ctouched.add(op.target_attribute)
            for doc in cdocs:
                if op.source_attribute in doc:
                    doc[op.target_attribute] = doc.pop(op.source_attribute)
                # If source_attribute is missing physically, any stray target_attribute stays intact.

        elif isinstance(op, CastAttrOp):
            for attr in op.attributes:
                if attr not in cschema:
                    raise IndependentOracleError(
                        f"Op[{step_idx}] CAST missing field {op.collection}.{attr}"
                    )
            for attr in op.attributes:
                cschema[attr] = op.target_type
                ctouched.add(attr)
                for doc in cdocs:
                    if attr in doc:
                        doc[attr] = _independent_convert_value(doc[attr], op.target_type, is_missing=False)
                    else:
                        doc[attr] = _independent_convert_value(None, op.target_type, is_missing=True)
        else:
            raise IndependentOracleError(f"Unsupported SCO in independent oracle: {type(op).__name__}")

    final_schema = LogicalSchema(
        name=db_name,
        collections={
            cname: LogicalCollection(
                name=cname,
                fields={fname: LogicalField(name=fname, data_type=dt) for fname, dt in fdict.items()},
            )
            for cname, fdict in schema_map.items()
        },
    )
    return IndependentExpectedState(
        final_schema=final_schema,
        final_docs_by_coll=docs_by_coll,
        touched_fields_by_coll=touched,
    )


# ---------------------------------------------------------------------------
# Workload definitions & identity-preserving collection retargeting
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CorrectnessWorkload:
    """Declarative verification workload over logical collection placeholders."""

    workload_id: str
    category: str
    description: str
    initial_docs_by_coll: dict[str, list[dict[str, Any]]]
    initial_schema_spec: dict[str, dict[str, DataType | None]]
    ops_factory: Callable[[], list[SchemaChangeOperation]]
    a1_tags: tuple[str, ...] = ()
    a2_tags: tuple[str, ...] = ()
    seed: int | None = None
    assumptions: str = ""


def retarget_workload(
    workload: CorrectnessWorkload,
    db_name: str,
    coll_mapping: Mapping[str, str],
) -> tuple[
    list[SchemaChangeOperation],
    LogicalSchema,
    dict[str, list[dict[str, Any]]],
]:
    """Instantiate physical ops/schema/docs preserving duplicate SCO object identities."""
    raw_ops = workload.ops_factory()
    memo: dict[int, SchemaChangeOperation] = {}
    phys_ops: list[SchemaChangeOperation] = []
    for op in raw_ops:
        oid_key = id(op)
        if oid_key in memo:
            phys_ops.append(memo[oid_key])
            continue
        pcoll = coll_mapping[op.collection]
        if isinstance(op, AddAttrOp):
            cloned: SchemaChangeOperation = AddAttrOp(
                collection=pcoll,
                attribute=op.attribute,
                data_type=op.data_type,
                default_value=op.default_value,
                selector_variations=op.selector_variations,
                for_all=op.for_all,
            )
        elif isinstance(op, DeleteFeatureOp):
            cloned = DeleteFeatureOp(
                collection=pcoll,
                attributes=op.attributes,
                selector_variations=op.selector_variations,
                for_all=op.for_all,
            )
        elif isinstance(op, RenameFeatureOp):
            cloned = RenameFeatureOp(
                collection=pcoll,
                source_attribute=op.source_attribute,
                target_attribute=op.target_attribute,
                selector_variations=op.selector_variations,
                for_all=op.for_all,
            )
        elif isinstance(op, CastAttrOp):
            cloned = CastAttrOp(
                collection=pcoll,
                attributes=op.attributes,
                target_type=op.target_type,
                selector_variations=op.selector_variations,
                for_all=op.for_all,
            )
        else:
            raise TypeError(f"Unsupported SCO type: {type(op).__name__}")
        memo[oid_key] = cloned
        phys_ops.append(cloned)

    phys_schema = LogicalSchema.from_dict(
        db_name,
        {coll_mapping[lc]: dict(spec) for lc, spec in workload.initial_schema_spec.items()},
    )
    phys_docs = {
        coll_mapping[lc]: [deep_copy_bson_value(doc) for doc in docs]
        for lc, docs in workload.initial_docs_by_coll.items()
    }
    return phys_ops, phys_schema, phys_docs


# ---------------------------------------------------------------------------
# Task A: 26 Deterministic Workloads (D01-D26 covering all A1 & A2 requirements)
# ---------------------------------------------------------------------------


def build_deterministic_workloads() -> list[CorrectnessWorkload]:
    """Return 26 deterministic workloads covering every A1 & A2 requirement."""
    oid_a = ObjectId("650000000000000000003301")
    oid_b = ObjectId("650000000000000000003302")
    dt_ms = DatetimeMS(90000000000000)  # outside Python datetime year bounds -> stays DatetimeMS
    utc_dt = datetime(2025, 6, 15, 12, 30, 45, 123000, tzinfo=timezone.utc)

    return [
        # D01
        CorrectnessWorkload(
            workload_id="D01",
            category="deterministic_independent_verified",
            description="Independent ADD and DELETE on disjoint fields of single collection",
            a1_tags=("indep_add_delete",),
            initial_docs_by_coll={
                "items": [
                    {"_id": "i1", "drop_a": 1, "drop_b": "x", "keep": 10},
                    {"_id": "i2", "drop_a": 2, "keep": 20},
                ]
            },
            initial_schema_spec={"items": {"drop_a": DataType.INT, "drop_b": DataType.STRING, "keep": DataType.INT}},
            ops_factory=lambda: [
                AddAttrOp("items", "new_flag", DataType.BOOL, True),
                DeleteFeatureOp("items", "drop_a"),
                AddAttrOp("items", "new_note", DataType.STRING, "ok"),
                DeleteFeatureOp("items", "drop_b"),
            ],
        ),
        # D02
        CorrectnessWorkload(
            workload_id="D02",
            category="deterministic_independent_verified",
            description="Mixed independent ADD, CAST, RENAME, DELETE on disjoint fields",
            a1_tags=("indep_mixed_add_cast_delete",),
            initial_docs_by_coll={
                "records": [
                    {"_id": "r1", "raw_age": "30", "obsolete": True, "old_tag": "vip", "stay": 1},
                    {"_id": "r2", "raw_age": "0", "obsolete": False, "old_tag": None, "stay": 2},
                ]
            },
            initial_schema_spec={
                "records": {
                    "raw_age": DataType.STRING,
                    "obsolete": DataType.BOOL,
                    "old_tag": DataType.STRING,
                    "stay": DataType.INT,
                }
            },
            ops_factory=lambda: [
                CastAttrOp("records", ("raw_age",), DataType.INT),
                DeleteFeatureOp("records", "obsolete"),
                AddAttrOp("records", "version", DataType.INT, 2),
                RenameFeatureOp("records", "old_tag", "tag"),
            ],
        ),
        # D03
        CorrectnessWorkload(
            workload_id="D03",
            category="deterministic_independent_verified",
            description="Dependent single-field & rename-propagated ADD->RENAME->CAST->CAST and RENAME->DELETE",
            a1_tags=("dep_chain_same_field", "dep_chain_rename_prop"),
            initial_docs_by_coll={
                "profiles": [
                    {"_id": "p1", "temp_col": "legacy"},
                    {"_id": "p2"},
                ]
            },
            initial_schema_spec={"profiles": {"temp_col": DataType.STRING}},
            ops_factory=lambda: [
                AddAttrOp("profiles", "tmp_score", DataType.STRING, "42"),
                RenameFeatureOp("profiles", "tmp_score", "score"),
                CastAttrOp("profiles", ("score",), DataType.DOUBLE),
                CastAttrOp("profiles", ("score",), DataType.INT),
                RenameFeatureOp("profiles", "temp_col", "mid_col"),
                DeleteFeatureOp("profiles", "mid_col"),
            ],
        ),
        # D04
        CorrectnessWorkload(
            workload_id="D04",
            category="deterministic_independent_verified",
            description="K1 pattern: compatible ADD/CAST/DELETE interleaved across collections C1 and C2",
            a1_tags=("mixed_indep_and_dep", "k1_pattern", "multi_coll_interleaved"),
            initial_docs_by_coll={
                "C1": [{"_id": 1, "a": "10", "b": 1, "d1": "x"}],
                "C2": [{"_id": 1, "u": "5", "d2": "y"}],
            },
            initial_schema_spec={
                "C1": {"a": DataType.STRING, "b": DataType.INT, "d1": DataType.STRING},
                "C2": {"u": DataType.STRING, "d2": DataType.STRING},
            },
            ops_factory=lambda: [
                AddAttrOp("C1", "n1", DataType.INT, 1),
                CastAttrOp("C2", ("u",), DataType.DOUBLE),
                CastAttrOp("C1", ("a",), DataType.INT),
                DeleteFeatureOp("C2", "d2"),
                AddAttrOp("C1", "n2", DataType.INT, 2),
                DeleteFeatureOp("C1", "d1"),
                AddAttrOp("C2", "c2_tag", DataType.STRING, "done"),
                CastAttrOp("C1", ("b",), DataType.STRING),
            ],
        ),
        # D05
        CorrectnessWorkload(
            workload_id="D05",
            category="deterministic_independent_verified",
            description="Blocked-middle dependency chains requiring barrier preservation while independent ops group",
            a1_tags=("blocked_middle_chain", "mixed_indep_and_dep"),
            initial_docs_by_coll={
                "orders": [
                    {"_id": "o1", "qty": "4", "src": "orig", "keep": 1},
                    {"_id": "o2", "qty": None, "keep": 2},
                ]
            },
            initial_schema_spec={"orders": {"qty": DataType.STRING, "src": DataType.STRING, "keep": DataType.INT}},
            ops_factory=lambda: [
                AddAttrOp("orders", "stage_val", DataType.INT, 10),
                CastAttrOp("orders", ("qty",), DataType.INT),
                DeleteFeatureOp("orders", "stage_val"),
                RenameFeatureOp("orders", "src", "archived_src"),
                AddAttrOp("orders", "src", DataType.STRING, "fresh"),
                AddAttrOp("orders", "extra_top", DataType.BOOL, False),
            ],
        ),
        # D06
        CorrectnessWorkload(
            workload_id="D06",
            category="deterministic_independent_verified",
            description="Repeated operations targeting the same field across DELETE->ADD->CAST->RENAME->DELETE",
            a1_tags=("repeated_target_same_field", "dep_chain_same_field"),
            initial_docs_by_coll={
                "ledger": [
                    {"_id": "l1", "val": "old", "stay": 10},
                    {"_id": "l2", "val": None, "stay": 20},
                ]
            },
            initial_schema_spec={"ledger": {"val": DataType.STRING, "stay": DataType.INT}},
            ops_factory=lambda: [
                DeleteFeatureOp("ledger", "val"),
                AddAttrOp("ledger", "val", DataType.STRING, "15"),
                CastAttrOp("ledger", ("val",), DataType.DOUBLE),
                CastAttrOp("ledger", ("val",), DataType.STRING),
                RenameFeatureOp("ledger", "val", "val_str"),
                DeleteFeatureOp("ledger", "val_str"),
                AddAttrOp("ledger", "val_str", DataType.INT, 99),
            ],
        ),
        # D07
        CorrectnessWorkload(
            workload_id="D07",
            category="deterministic_independent_verified",
            description="Four interleaved collections testing grouping and B2 ordered bulk batching",
            a1_tags=("multi_coll_interleaved",),
            initial_docs_by_coll={
                "users": [{"_id": 1, "age": "21", "rm": 1}],
                "sessions": [{"_id": 1, "ttl": "60", "old_s": "a"}],
                "audit": [{"_id": 1, "code": 5, "drop_a": "z"}],
                "prefs": [{"_id": 1, "theme": "dark"}],
            },
            initial_schema_spec={
                "users": {"age": DataType.STRING, "rm": DataType.INT},
                "sessions": {"ttl": DataType.STRING, "old_s": DataType.STRING},
                "audit": {"code": DataType.INT, "drop_a": DataType.STRING},
                "prefs": {"theme": DataType.STRING},
            },
            ops_factory=lambda: [
                CastAttrOp("users", ("age",), DataType.INT),
                AddAttrOp("prefs", "email_opt", DataType.BOOL, True),
                RenameFeatureOp("sessions", "old_s", "s_key"),
                DeleteFeatureOp("audit", "drop_a"),
                DeleteFeatureOp("users", "rm"),
                CastAttrOp("sessions", ("ttl",), DataType.DOUBLE),
                CastAttrOp("audit", ("code",), DataType.STRING),
                AddAttrOp("users", "role", DataType.STRING, "member"),
                DeleteFeatureOp("prefs", "theme"),
                AddAttrOp("audit", "reviewed", DataType.BOOL, False),
            ],
        ),
        # D08
        CorrectnessWorkload(
            workload_id="D08",
            category="deterministic_independent_verified",
            description="Identical field names (status, score, legacy) across 3 collections remain dependency-isolated",
            a1_tags=("shared_field_names_across_colls", "multi_coll_interleaved"),
            initial_docs_by_coll={
                "users": [{"_id": 1, "status": "1", "score": "10", "legacy": "u"}],
                "orders": [{"_id": 1, "status": "pending", "score": 2.5, "legacy": "o"}],
                "invoices": [{"_id": 1, "status": 0, "score": "3.5", "legacy": "i"}],
            },
            initial_schema_spec={
                "users": {"status": DataType.STRING, "score": DataType.STRING, "legacy": DataType.STRING},
                "orders": {"status": DataType.STRING, "score": DataType.DOUBLE, "legacy": DataType.STRING},
                "invoices": {"status": DataType.INT, "score": DataType.STRING, "legacy": DataType.STRING},
            },
            ops_factory=lambda: [
                CastAttrOp("users", ("status",), DataType.INT),
                DeleteFeatureOp("orders", "legacy"),
                RenameFeatureOp("invoices", "score", "amount"),
                AddAttrOp("orders", "legacy", DataType.INT, 0),
                RenameFeatureOp("users", "legacy", "status_note"),
                CastAttrOp("invoices", ("amount", "status"), DataType.DOUBLE),
                DeleteFeatureOp("invoices", "legacy"),
                CastAttrOp("orders", ("score",), DataType.INT),
            ],
        ),
        # D09
        CorrectnessWorkload(
            workload_id="D09",
            category="deterministic_independent_verified",
            description="K2 pattern: already-adjacent compatible ADD/CAST/DELETE stages consolidate cleanly",
            a1_tags=("already_adjacent_compatible", "k2_pattern", "multi_attr_delete_cast"),
            initial_docs_by_coll={
                "metrics": [
                    {"_id": "m1", "a": "1", "b": "2.5", "c": 1, "x": 10, "y": 20, "z": 30},
                    {"_id": "m2", "a": None, "b": "0.0", "c": 0, "x": 1},
                ]
            },
            initial_schema_spec={
                "metrics": {
                    "a": DataType.STRING,
                    "b": DataType.STRING,
                    "c": DataType.INT,
                    "x": DataType.INT,
                    "y": DataType.INT,
                    "z": DataType.INT,
                }
            },
            ops_factory=lambda: [
                AddAttrOp("metrics", "f1", DataType.INT, 1),
                AddAttrOp("metrics", "f2", DataType.STRING, "two"),
                AddAttrOp("metrics", "f3", DataType.BOOL, True),
                CastAttrOp("metrics", ("a",), DataType.INT),
                CastAttrOp("metrics", ("b", "c"), DataType.DOUBLE),
                DeleteFeatureOp("metrics", ("x", "y")),
                DeleteFeatureOp("metrics", ("z",)),
            ],
        ),
        # D10
        CorrectnessWorkload(
            workload_id="D10",
            category="deterministic_independent_verified",
            description="Zero/limited consolidation due to interleaved RENAME barriers and same-field hazards",
            a1_tags=("zero_or_limited_consolidation",),
            initial_docs_by_coll={
                "seq": [
                    {"_id": "s1", "a": "10", "b": "20", "stay": 1},
                    {"_id": "s2", "a": "30", "stay": 2},
                ]
            },
            initial_schema_spec={"seq": {"a": DataType.STRING, "b": DataType.STRING, "stay": DataType.INT}},
            ops_factory=lambda: [
                CastAttrOp("seq", ("a",), DataType.INT),
                RenameFeatureOp("seq", "a", "a1"),
                DeleteFeatureOp("seq", "b"),
                RenameFeatureOp("seq", "a1", "a2"),
                CastAttrOp("seq", ("a2",), DataType.STRING),
                RenameFeatureOp("seq", "a2", "a3"),
            ],
        ),
        # D11
        CorrectnessWorkload(
            workload_id="D11",
            category="deterministic_independent_verified",
            description="Long RENAME chain and 3-step swap across protected dependency boundaries",
            a1_tags=("rename_chain_and_protected_boundary", "dep_chain_rename_prop"),
            initial_docs_by_coll={
                "nodes": [
                    {"_id": "n1", "k": 100, "left": 1, "right": "two"},
                    {"_id": "n2", "k": None, "left": None, "right": "only_r"},
                    {"_id": "n3", "left": 3},
                ]
            },
            initial_schema_spec={"nodes": {"k": DataType.INT, "left": DataType.INT, "right": DataType.STRING}},
            ops_factory=lambda: [
                RenameFeatureOp("nodes", "k", "k1"),
                RenameFeatureOp("nodes", "k1", "k2"),
                RenameFeatureOp("nodes", "k2", "k_final"),
                RenameFeatureOp("nodes", "left", "tmp_swap"),
                RenameFeatureOp("nodes", "right", "left"),
                RenameFeatureOp("nodes", "tmp_swap", "right"),
            ],
        ),
        # D12
        CorrectnessWorkload(
            workload_id="D12",
            category="deterministic_independent_verified",
            description="Repeated identical SCO Python object references (id(op0) == id(op2), id(op3) == id(op5))",
            a1_tags=("repeated_sco_object_ref", "repeated_target_same_field"),
            initial_docs_by_coll={
                "items": [{"_id": 1, "x": "12", "flag": True}, {"_id": 2, "x": None}],
                "users": [{"_id": 1, "role": "guest"}],
            },
            initial_schema_spec={
                "items": {"x": DataType.STRING, "flag": DataType.BOOL},
                "users": {"role": DataType.STRING},
            },
            ops_factory=lambda: _build_d12_aliased_ops(),
        ),
        # D13
        CorrectnessWorkload(
            workload_id="D13",
            category="deterministic_independent_verified",
            description="Multi-attribute DELETE and CAST paired with single-field partial overlaps",
            a1_tags=("multi_attr_delete_cast", "mixed_indep_and_dep"),
            initial_docs_by_coll={
                "events": [
                    {"_id": 1, "c1": "7", "c2": "8", "d1": "x", "d2": "y", "d3": "z"},
                    {"_id": 2, "c1": None, "d2": "only_d2"},
                ]
            },
            initial_schema_spec={
                "events": {
                    "c1": DataType.STRING,
                    "c2": DataType.STRING,
                    "d1": DataType.STRING,
                    "d2": DataType.STRING,
                    "d3": DataType.STRING,
                }
            },
            ops_factory=lambda: [
                CastAttrOp("events", ("c1", "c2"), DataType.INT),
                DeleteFeatureOp("events", ("d1", "d2", "d3")),
                RenameFeatureOp("events", "c2", "c2_num"),
                AddAttrOp("events", "d1", DataType.STRING, "reborn"),
                CastAttrOp("events", ("c1", "c2_num"), DataType.DOUBLE),
                AddAttrOp("events", "batch_tag", DataType.INT, 4),
            ],
        ),
        # D14
        CorrectnessWorkload(
            workload_id="D14",
            category="deterministic_independent_verified",
            description="Complex multi-collection diamond DAG exercising C4 rolling barrier and P1 priority tie-breaking",
            a1_tags=("mixed_indep_and_dep", "multi_coll_interleaved", "k1_pattern"),
            initial_docs_by_coll={
                "A": [{"_id": 1, "x": "1", "y": "2", "z": 3}],
                "B": [{"_id": 1, "b1": "5", "b2": 9}],
                "C": [{"_id": 1, "c1": True}],
            },
            initial_schema_spec={
                "A": {"x": DataType.STRING, "y": DataType.STRING, "z": DataType.INT},
                "B": {"b1": DataType.STRING, "b2": DataType.INT},
                "C": {"c1": DataType.BOOL},
            },
            ops_factory=lambda: [
                AddAttrOp("A", "w", DataType.STRING, "10"),
                CastAttrOp("B", ("b1",), DataType.INT),
                CastAttrOp("A", ("x",), DataType.INT),
                DeleteFeatureOp("C", "c1"),
                CastAttrOp("A", ("w",), DataType.INT),
                RenameFeatureOp("A", "y", "y_new"),
                DeleteFeatureOp("B", "b2"),
                RenameFeatureOp("A", "x", "x_new"),
                CastAttrOp("A", ("y_new",), DataType.DOUBLE),
                AddAttrOp("C", "c_ready", DataType.STRING, "ok"),
                DeleteFeatureOp("A", "z"),
                AddAttrOp("A", "done", DataType.BOOL, True),
            ],
        ),
        # D15
        CorrectnessWorkload(
            workload_id="D15",
            category="deterministic_independent_verified",
            description="Missing vs explicit null behavior across DELETE, CAST, RENAME, ADD",
            a2_tags=("missing_vs_null",),
            initial_docs_by_coll={
                "sparse": [
                    {"_id": "present", "c": "11", "d": "bye", "r": "here"},
                    {"_id": "explicit_null", "c": None, "d": None, "r": None},
                    {"_id": "all_missing"},
                ]
            },
            initial_schema_spec={"sparse": {"c": DataType.STRING, "d": DataType.STRING, "r": DataType.STRING}},
            ops_factory=lambda: [
                CastAttrOp("sparse", ("c",), DataType.INT),
                DeleteFeatureOp("sparse", "d"),
                RenameFeatureOp("sparse", "r", "r_moved"),
                AddAttrOp("sparse", "added_null", DataType.STRING, None),
            ],
        ),
        # D16
        CorrectnessWorkload(
            workload_id="D16",
            category="deterministic_independent_verified",
            description="RENAME across present, falsy (0/False), explicit null, missing, and stray unmodeled physical target",
            a2_tags=("rename_present_missing_null_stray_dst", "missing_vs_null"),
            initial_docs_by_coll={
                "rdocs": [
                    {"_id": "d_present", "src": "val"},
                    {"_id": "d_null", "src": None},
                    {"_id": "d_false", "src": False},
                    {"_id": "d_zero", "src": 0},
                    {"_id": "d_missing_both"},
                    {"_id": "d_stray_dst", "dst": "keep_stray_unmodeled"},
                    {"_id": "d_both_phys", "src": "overwrite_with_src", "dst": "stale_dst"},
                ]
            },
            initial_schema_spec={"rdocs": {"src": DataType.STRING}},
            ops_factory=lambda: [
                RenameFeatureOp("rdocs", "src", "dst"),
                AddAttrOp("rdocs", "after_ren", DataType.INT, 1),
            ],
        ),
        # D17
        CorrectnessWorkload(
            workload_id="D17",
            category="deterministic_independent_verified",
            description="DELETE of logically declared attributes when physically absent in subset of documents",
            a2_tags=("delete_physically_absent_declared",),
            initial_docs_by_coll={
                "hetero": [
                    {"_id": 1, "keep": "a", "f1": 10, "f2": "x"},
                    {"_id": 2, "keep": "b", "f1": None},
                    {"_id": 3, "keep": "c"},
                ]
            },
            initial_schema_spec={"hetero": {"keep": DataType.STRING, "f1": DataType.INT, "f2": DataType.STRING}},
            ops_factory=lambda: [
                DeleteFeatureOp("hetero", ("f1", "f2")),
                AddAttrOp("hetero", "cleaned", DataType.BOOL, True),
            ],
        ),
        # D18
        CorrectnessWorkload(
            workload_id="D18",
            category="deterministic_independent_verified",
            description="Comprehensive MongoDB 8.0.38 $convert matrix across Int32, Double, Bool, String, Identifier",
            a2_tags=("convertible_casts",),
            initial_docs_by_coll={
                "conv": [
                    {
                        "_id": "d1",
                        "s_to_i": "-42",
                        "d_to_i": 12.9,
                        "b_to_i": True,
                        "i64_to_i": Int64(99),
                        "s_to_d": "3.25",
                        "i_to_b": 0,
                        "d_to_b": -0.0,
                        "s_to_b": "false",
                        "d_to_s": 12.0,
                        "nz_to_s": -0.0,
                        "hex_to_oid": str(oid_a),
                        "oid_to_s": oid_b,
                    },
                    {
                        "_id": "d2",
                        "s_to_i": None,
                        "d_to_i": -3.7,
                        "b_to_i": False,
                        "i64_to_i": None,
                        "s_to_d": None,
                        "i_to_b": 5,
                        "d_to_b": 2.5,
                        "s_to_b": "",
                        "d_to_s": 12.5,
                        "nz_to_s": 0.0,
                        "hex_to_oid": None,
                    },
                ]
            },
            initial_schema_spec={
                "conv": {
                    "s_to_i": DataType.STRING,
                    "d_to_i": DataType.DOUBLE,
                    "b_to_i": DataType.BOOL,
                    "i64_to_i": DataType.INT,
                    "s_to_d": DataType.STRING,
                    "i_to_b": DataType.INT,
                    "d_to_b": DataType.DOUBLE,
                    "s_to_b": DataType.STRING,
                    "d_to_s": DataType.DOUBLE,
                    "nz_to_s": DataType.DOUBLE,
                    "hex_to_oid": DataType.STRING,
                    "oid_to_s": DataType.IDENTIFIER,
                }
            },
            ops_factory=lambda: [
                CastAttrOp("conv", ("s_to_i", "d_to_i", "b_to_i", "i64_to_i"), DataType.INT),
                CastAttrOp("conv", ("s_to_d",), DataType.DOUBLE),
                CastAttrOp("conv", ("i_to_b", "d_to_b", "s_to_b"), DataType.BOOL),
                CastAttrOp("conv", ("d_to_s", "nz_to_s", "oid_to_s"), DataType.STRING),
                CastAttrOp("conv", ("hex_to_oid",), DataType.IDENTIFIER),
            ],
        ),
        # D19
        CorrectnessWorkload(
            workload_id="D19",
            category="deterministic_independent_verified",
            description="ADD ATTR implicit OMITTED defaults vs explicit None vs explicit typed literals",
            a2_tags=("add_implicit_explicit_null_literals",),
            initial_docs_by_coll={"defs": [{"_id": 1, "base": "row"}]},
            initial_schema_spec={"defs": {"base": DataType.STRING}},
            ops_factory=lambda: [
                AddAttrOp("defs", "imp_int", DataType.INT, OMITTED),
                AddAttrOp("defs", "imp_dbl", DataType.DOUBLE, OMITTED),
                AddAttrOp("defs", "imp_bool", DataType.BOOL, OMITTED),
                AddAttrOp("defs", "imp_str", DataType.STRING, OMITTED),
                AddAttrOp("defs", "imp_list", DataType.LIST, OMITTED),
                AddAttrOp("defs", "imp_set", DataType.SET, OMITTED),
                AddAttrOp("defs", "imp_tup", DataType.TUPLE, OMITTED),
                AddAttrOp("defs", "imp_map", DataType.MAP, OMITTED),
                AddAttrOp("defs", "imp_null", DataType.NULL, OMITTED),
                AddAttrOp("defs", "exp_ts_null", DataType.TIMESTAMP, None),
                AddAttrOp("defs", "exp_oid_null", DataType.IDENTIFIER, None),
                AddAttrOp("defs", "exp_oid_lit", DataType.IDENTIFIER, oid_a),
                AddAttrOp("defs", "exp_int_lit", DataType.NUMBER, -77),
            ],
        ),
        # D20
        CorrectnessWorkload(
            workload_id="D20",
            category="deterministic_independent_verified",
            description="Nested arrays and ordered embedded MAPs with mixed nested BSON values",
            a2_tags=("nested_arrays_ordered_maps",),
            initial_docs_by_coll={
                "nested": [
                    {
                        "_id": 1,
                        "orig_map": {"z_key": 1, "a_key": {"inner_b": "b", "inner_a": "a"}},
                        "orig_arr": ["second", "first", [1, 2]],
                    }
                ]
            },
            initial_schema_spec={"nested": {"orig_map": DataType.MAP, "orig_arr": DataType.LIST}},
            ops_factory=lambda: [
                AddAttrOp(
                    "nested",
                    "cfg_map",
                    DataType.MAP,
                    {
                        "z": 1,
                        "a": {"deep_2": "y", "deep_1": [1, Int64(2), -0.0, True]},
                        "m": oid_b,
                    },
                ),
                AddAttrOp("nested", "ordered_set", DataType.SET, ["charlie", "alpha", "beta"]),
                AddAttrOp("nested", "pair_tuple", DataType.TUPLE, ["first", 2]),
                RenameFeatureOp("nested", "orig_arr", "saved_arr"),
            ],
        ),
        # D21
        CorrectnessWorkload(
            workload_id="D21",
            category="deterministic_independent_verified",
            description="Strict Int32 vs Int64 vs Bool preservation and typed coercion",
            a2_tags=("int32_vs_int64", "bool_vs_int"),
            initial_docs_by_coll={
                "nums": [
                    {
                        "_id": 1,
                        "i32": 1,
                        "i64_small": Int64(1),
                        "i64_big": Int64(2**40),
                        "b_true": True,
                        "b_false": False,
                        "zero_i32": 0,
                        "zero_i64": Int64(0),
                    }
                ]
            },
            initial_schema_spec={
                "nums": {
                    "i32": DataType.INT,
                    "i64_small": DataType.INT,
                    "b_true": DataType.BOOL,
                    "zero_i32": DataType.INT,
                }
            },
            ops_factory=lambda: [
                CastAttrOp("nums", ("i64_small",), DataType.INT),
                CastAttrOp("nums", ("zero_i32",), DataType.BOOL),
                AddAttrOp(
                    "nums",
                    "typed_bag",
                    DataType.MAP,
                    {"one_i32": 1, "one_bool": True, "big": 2**41},
                ),
            ],
        ),
        # D22
        CorrectnessWorkload(
            workload_id="D22",
            category="deterministic_independent_verified",
            description="Signed -0.0 vs +0.0 double preservation in untouched fields, ADD defaults, and Double casts",
            a2_tags=("signed_neg_pos_zero",),
            initial_docs_by_coll={
                "floats": [
                    {
                        "_id": 1,
                        "untouched_neg": -0.0,
                        "untouched_pos": 0.0,
                        "to_cast_neg": -0.0,
                        "str_neg": "-0.0",
                    }
                ]
            },
            initial_schema_spec={"floats": {"to_cast_neg": DataType.DOUBLE, "str_neg": DataType.STRING}},
            ops_factory=lambda: [
                AddAttrOp("floats", "add_neg_zero", DataType.DOUBLE, -0.0),
                AddAttrOp("floats", "add_pos_zero", DataType.DOUBLE, 0.0),
                AddAttrOp("floats", "nested_zeros", DataType.MAP, {"nz": -0.0, "pz": 0.0}),
                CastAttrOp("floats", ("to_cast_neg", "str_neg"), DataType.DOUBLE),
            ],
        ),
        # D23
        CorrectnessWorkload(
            workload_id="D23",
            category="deterministic_independent_verified",
            description="Dollar-prefixed string literals and dollar-keyed map defaults treated as pure literals",
            a2_tags=("dollar_prefixed_literals_maps",),
            initial_docs_by_coll={
                "literals": [
                    {"_id": 1, "existing": "SECRET", "raw$field": "$existing"},
                ]
            },
            initial_schema_spec={"literals": {"existing": DataType.STRING}},
            ops_factory=lambda: [
                AddAttrOp("literals", "str_ref", DataType.STRING, "$existing"),
                AddAttrOp("literals", "str_remove", DataType.STRING, "$$REMOVE"),
                AddAttrOp(
                    "literals",
                    "expr_looking_map",
                    DataType.MAP,
                    {"$add": [1, 2], "$literal": "$existing", "$set": {"nested": "$$CURRENT"}},
                ),
                AddAttrOp("literals", "expr_list", DataType.LIST, ["$existing", "$$REMOVE"]),
            ],
        ),
        # D24
        CorrectnessWorkload(
            workload_id="D24",
            category="deterministic_independent_verified",
            description="Preservation of untouched Decimal128, Binary(0/2/4), DatetimeMS, datetime, Timestamp, ObjectId",
            a2_tags=("untouched_supported_raw_bson",),
            initial_docs_by_coll={
                "bson_types": [
                    {
                        "_id": 1,
                        "dec": Decimal128("123.4500"),
                        "bin0": b"\x00\x01\xff",
                        "bin2": Binary(b"\xaa\xbb", 2),
                        "bin4": Binary(b"uuid-like-bytes!", 4),
                        "dt_utc": utc_dt,
                        "dt_ms": dt_ms,
                        "ts": Timestamp(1700000123, 9),
                        "oid": oid_a,
                        "target": "10",
                    }
                ]
            },
            initial_schema_spec={"bson_types": {"target": DataType.STRING}},
            ops_factory=lambda: [
                CastAttrOp("bson_types", ("target",), DataType.INT),
                AddAttrOp("bson_types", "note", DataType.STRING, "bson_ok"),
            ],
        ),
        # D25
        CorrectnessWorkload(
            workload_id="D25",
            category="deterministic_independent_verified",
            description="Untouched collection in database domain and unmodeled physical fields remain unmodified",
            a2_tags=("untouched_collection_and_unmodeled_fields",),
            initial_docs_by_coll={
                "active": [
                    {
                        "_id": 1,
                        "modeled": "42",
                        "legacy.dotted": "keep_dotted",
                        "$rawDollar": {"k": -0.0},
                        "unmodeled_dec": Decimal128("9.99"),
                    }
                ],
                "untouched_coll": [
                    {
                        "_id": "u1",
                        "sensitive": "must_never_change",
                        "ts": Timestamp(1700000001, 2),
                        "n": Int64(2**45),
                    }
                ],
            },
            initial_schema_spec={
                "active": {"modeled": DataType.STRING},
                "untouched_coll": {"sensitive": DataType.STRING},
            },
            ops_factory=lambda: [
                CastAttrOp("active", ("modeled",), DataType.INT),
                AddAttrOp("active", "touched_flag", DataType.BOOL, True),
            ],
        ),
        # D26
        CorrectnessWorkload(
            workload_id="D26",
            category="deterministic_independent_verified",
            description="Compound document _id with ADD upsert=True and heterogeneous docs",
            a1_tags=("indep_add_delete",),
            a2_tags=("missing_vs_null", "untouched_collection_and_unmodeled_fields"),
            initial_docs_by_coll={
                "tenants": [
                    {"_id": {"tenant": "t1", "seq": 1}, "code": "100", "rm": "a", "extra": [1, 2]},
                    {"_id": {"tenant": "t1", "seq": 2}, "code": None, "extra": {"k": "v"}},
                    {"_id": {"tenant": "t2", "seq": 1}, "rm": "b"},
                ]
            },
            initial_schema_spec={"tenants": {"code": DataType.STRING, "rm": DataType.STRING}},
            ops_factory=lambda: [
                AddAttrOp("tenants", "region", DataType.STRING, "apac"),
                DeleteFeatureOp("tenants", "rm"),
                CastAttrOp("tenants", ("code",), DataType.INT),
            ],
        ),
    ]


def _build_d12_aliased_ops() -> list[SchemaChangeOperation]:
    """Construct ops carrying intentionally shared identical SCO object references."""
    shared_del = DeleteFeatureOp("items", "flag")
    shared_cast = CastAttrOp("items", ("x",), DataType.INT)
    return [
        shared_cast,
        shared_del,
        AddAttrOp("items", "flag", DataType.BOOL, False),
        CastAttrOp("items", ("x",), DataType.STRING),
        AddAttrOp("users", "active", DataType.BOOL, True),
        shared_del,
        shared_cast,
    ]


# ---------------------------------------------------------------------------
# Task C: 20 Deterministic Seeded Generated Workloads (S01-S20, seeds 3301..3320)
# ---------------------------------------------------------------------------

GENERATED_SEEDS: tuple[int, ...] = tuple(3301 + i for i in range(20))


def generate_seeded_workload(seed: int, index: int) -> CorrectnessWorkload:
    """Deterministic seeded correctness generator (Task C, NOT Phase 3.4 benchmark suite).

    Varies collection counts (1-4), op counts (3-15), dependency density, multi-field
    width, initial schema composition, and preserves untouched collections/unmodeled
    fields while keeping all CAST inputs within the verified convertible domain.
    """
    rng = random.Random(seed)
    coll_count = 1 + (index % 4)  # 1, 2, 3, 4
    coll_names = [f"gcoll_{c}" for c in range(coll_count)]
    has_untouched = (index % 3 == 0)
    all_domain_colls = coll_names + (["gcoll_untouched"] if has_untouched else [])

    modes = ("independent", "sparse_dep", "medium_dep", "dense_chain", "interleaved")
    dep_mode = modes[index % len(modes)]
    op_count = 3 + ((index * 3 + rng.randint(0, 4)) % 13)  # 3..15 ops

    # Build initial documents + track value shapes per (coll, field) so casts remain safely convertible
    initial_docs_by_coll: dict[str, list[dict[str, Any]]] = {}
    initial_schema_spec: dict[str, dict[str, DataType | None]] = {}
    # Shape tag per field guarantees generated CASTs match MongoDB $convert domain cleanly:
    # "int_str" | "num_double" | "bool" | "hex_oid" | "plain_str"
    field_shape: dict[str, dict[str, str]] = {}

    sample_oids = [
        ObjectId(f"65{seed:04x}" + f"{j:018x}") for j in range(1, 7)
    ]

    for cname in coll_names:
        num_docs = 2 + rng.randint(0, 3)  # 2..5 heterogeneous docs
        f_specs: dict[str, DataType | None] = {
            "s_int": DataType.STRING,
            "s_flt": DataType.DOUBLE,
            "s_bool": DataType.BOOL,
            "s_oid": DataType.STRING,
            "s_drop": DataType.STRING,
            "s_ren": DataType.STRING,
            "shared": DataType.INT,
        }
        f_shapes: dict[str, str] = {
            "s_int": "int_str",
            "s_flt": "num_double",
            "s_bool": "bool",
            "s_oid": "hex_oid",
            "s_drop": "plain_str",
            "s_ren": "int_str",
            "shared": "int32",
        }
        docs: list[dict[str, Any]] = []
        for d_i in range(num_docs):
            doc: dict[str, Any] = {
                "_id": f"{cname}_{d_i}",
                "unmodeled_dec": Decimal128(f"{d_i + 1}.25"),
                "unmodeled_i64": Int64(2**40 + d_i),
            }
            if d_i == 0:
                doc["stray_dst"] = "preserve_if_src_missing"
            if d_i != num_docs - 1:  # leave partial missingness on last doc
                doc["s_int"] = str(rng.randint(-50, 50)) if d_i != 1 else None
                doc["s_flt"] = -0.0 if d_i == 0 else float(rng.randint(1, 20)) + 0.5
                doc["s_bool"] = (d_i % 2 == 0)
                doc["s_oid"] = str(sample_oids[d_i % len(sample_oids)])
                doc["s_drop"] = f"drop_{d_i}"
                doc["s_ren"] = str(10 + d_i)
                doc["shared"] = rng.randint(0, 10)
            docs.append(doc)
        initial_docs_by_coll[cname] = docs
        initial_schema_spec[cname] = f_specs
        field_shape[cname] = f_shapes

    if has_untouched:
        initial_docs_by_coll["gcoll_untouched"] = [
            {"_id": "keep1", "label": "untouched", "nz": -0.0, "ts": Timestamp(1700000010, 1)}
        ]
        initial_schema_spec["gcoll_untouched"] = {"label": DataType.STRING}

    # Simulate logical schema + safe shape state while generating valid operations
    sim_schema: dict[str, dict[str, DataType | None]] = {
        c: dict(initial_schema_spec[c]) for c in coll_names
    }
    sim_shapes: dict[str, dict[str, str]] = {
        c: dict(field_shape[c]) for c in coll_names
    }
    ops_list: list[SchemaChangeOperation] = []
    add_seq = 0
    ren_seq = 0
    last_target_by_coll: dict[str, str | None] = {c: None for c in coll_names}

    for step in range(op_count):
        if dep_mode == "dense_chain":
            cname = coll_names[0]
        elif dep_mode == "interleaved":
            cname = coll_names[step % coll_count]
        else:
            cname = rng.choice(coll_names)

        cschema = sim_schema[cname]
        cshapes = sim_shapes[cname]
        existing = sorted(cschema.keys())

        # Pick candidate op kind honoring dependency mode and guaranteed-valid preconditions
        prefer_dependent = (
            dep_mode == "dense_chain"
            or (dep_mode == "medium_dep" and step % 2 == 1)
            or (dep_mode == "sparse_dep" and step % 3 == 2)
        )
        candidate_kinds = ["add", "delete", "rename", "cast"]
        rng.shuffle(candidate_kinds)

        chosen: SchemaChangeOperation | None = None
        last_f = last_target_by_coll[cname]

        if prefer_dependent and last_f and last_f in cschema and rng.random() < 0.7:
            shp = cshapes[last_f]
            if shp in ("int_str", "num_double", "int32", "bool") and rng.random() < 0.5:
                target_dt = rng.choice([DataType.INT, DataType.DOUBLE, DataType.BOOL, DataType.STRING])
                chosen = CastAttrOp(cname, (last_f,), target_dt)
            else:
                dst = f"ren_{ren_seq}"
                ren_seq += 1
                if dst not in cschema:
                    chosen = RenameFeatureOp(cname, last_f, dst)

        if chosen is None:
            for kind in candidate_kinds:
                if kind == "add":
                    fname = f"added_{add_seq}"
                    add_seq += 1
                    if fname in cschema:
                        continue
                    dt, val, shp = rng.choice(
                        [
                            (DataType.INT, rng.randint(-10, 50), "int32"),
                            (DataType.DOUBLE, -0.0 if rng.random() < 0.3 else 2.5, "num_double"),
                            (DataType.BOOL, rng.choice([True, False]), "bool"),
                            (DataType.STRING, str(rng.randint(1, 99)), "int_str"),
                            (DataType.STRING, str(rng.choice(sample_oids)), "hex_oid"),
                            (DataType.LIST, [1, Int64(2), "z"], "compound"),
                            (DataType.MAP, {"k": "$v", "nz": -0.0}, "compound"),
                        ]
                    )
                    chosen = AddAttrOp(cname, fname, dt, val)
                    break
                if kind == "delete" and len(existing) >= 2:
                    width = 2 if (len(existing) >= 3 and rng.random() < 0.35) else 1
                    attrs = tuple(rng.sample(existing, width))
                    chosen = DeleteFeatureOp(cname, attrs)
                    break
                if kind == "rename" and existing:
                    src = rng.choice(existing)
                    dst = f"ren_{ren_seq}"
                    ren_seq += 1
                    if dst not in cschema and src != dst:
                        chosen = RenameFeatureOp(cname, src, dst)
                        break
                if kind == "cast":
                    castable = [
                        f for f in existing if cshapes.get(f) in ("int_str", "num_double", "int32", "bool", "hex_oid")
                    ]
                    if castable:
                        pick = rng.choice(castable)
                        shp = cshapes[pick]
                        if shp == "hex_oid":
                            tdt = rng.choice([DataType.IDENTIFIER, DataType.STRING])
                        elif shp in ("int_str", "num_double", "int32", "bool"):
                            tdt = rng.choice([DataType.INT, DataType.DOUBLE, DataType.BOOL, DataType.STRING])
                        else:
                            tdt = DataType.STRING
                        # Optionally batch another field compatible with the same target type
                        same_target_ok = [
                            f
                            for f in castable
                            if f != pick
                            and (
                                (tdt != DataType.IDENTIFIER and cshapes[f] in ("int_str", "num_double", "int32", "bool"))
                                or (tdt == DataType.IDENTIFIER and cshapes[f] == "hex_oid")
                                or (tdt == DataType.STRING and cshapes[f] in ("int_str", "num_double", "int32", "bool", "hex_oid"))
                            )
                        ]
                        attrs = (pick, same_target_ok[0]) if (same_target_ok and rng.random() < 0.3) else (pick,)
                        chosen = CastAttrOp(cname, attrs, tdt)
                        break

        if chosen is None:
            fname = f"fallback_add_{add_seq}"
            add_seq += 1
            chosen = AddAttrOp(cname, fname, DataType.INT, add_seq)

        # Update simulator state to keep remaining generated ops valid
        if isinstance(chosen, AddAttrOp):
            cschema[chosen.attribute] = chosen.data_type
            if chosen.data_type == DataType.STRING and _OID_HEX_RE.fullmatch(str(chosen.default_value)):
                cshapes[chosen.attribute] = "hex_oid"
            elif chosen.data_type == DataType.STRING:
                cshapes[chosen.attribute] = "int_str"
            elif chosen.data_type in (DataType.INT, DataType.NUMBER):
                cshapes[chosen.attribute] = "int32"
            elif chosen.data_type == DataType.DOUBLE:
                cshapes[chosen.attribute] = "num_double"
            elif chosen.data_type == DataType.BOOL:
                cshapes[chosen.attribute] = "bool"
            else:
                cshapes[chosen.attribute] = "compound"
            last_target_by_coll[cname] = chosen.attribute
        elif isinstance(chosen, DeleteFeatureOp):
            for a in chosen.attributes:
                del cschema[a]
                del cshapes[a]
            last_target_by_coll[cname] = None
        elif isinstance(chosen, RenameFeatureOp):
            cschema[chosen.target_attribute] = cschema.pop(chosen.source_attribute)
            cshapes[chosen.target_attribute] = cshapes.pop(chosen.source_attribute)
            last_target_by_coll[cname] = chosen.target_attribute
        elif isinstance(chosen, CastAttrOp):
            for a in chosen.attributes:
                cschema[a] = chosen.target_type
                grp = chosen.target_type.canonical_group
                if grp == "int32":
                    cshapes[a] = "int32"
                elif grp == "double":
                    cshapes[a] = "num_double"
                elif grp == "bool":
                    cshapes[a] = "bool"
                elif grp == "identifier":
                    cshapes[a] = "hex_oid"
                elif grp == "string":
                    # Preserve hex_oid if old shape was hex_oid, int_str if old shape was int32/bool/int_str,
                    # otherwise plain_str (e.g. "12.5" from float cannot safely re-cast directly to Int32).
                    if cshapes[a] in ("hex_oid",):
                        cshapes[a] = "hex_oid"
                    elif cshapes[a] in ("int32", "int_str"):
                        cshapes[a] = "int_str"
                    elif cshapes[a] == "bool":
                        cshapes[a] = "plain_str"  # "true"/"false" -> not numeric
                    else:
                        cshapes[a] = "plain_str"
            last_target_by_coll[cname] = chosen.attributes[0]

        ops_list.append(chosen)

    wid = f"S{index + 1:02d}"
    return CorrectnessWorkload(
        workload_id=wid,
        category="generated_seeded_independent_verified",
        description=(
            f"Seeded workload {wid} (seed={seed}, mode={dep_mode}, colls={coll_count}, "
            f"ops={len(ops_list)}, untouched={has_untouched})"
        ),
        seed=seed,
        initial_docs_by_coll=initial_docs_by_coll,
        initial_schema_spec=initial_schema_spec,
        ops_factory=lambda frozen_ops=list(ops_list): list(frozen_ops),
        assumptions="Values constrained to verified convertible MongoDB 8.0.38 subset for independent oracle.",
    )


def build_seeded_workloads() -> list[CorrectnessWorkload]:
    return [generate_seeded_workload(seed, idx) for idx, seed in enumerate(GENERATED_SEEDS)]


# ---------------------------------------------------------------------------
# Task E: Strict dataset restoration, verification & per-config execution harness
# ---------------------------------------------------------------------------


class WriteTraceListener(CommandListener):
    """Captures MongoDB write commands (insert/update/bulkWrite) to verify zero-write rejections."""

    def __init__(self, target_db: str) -> None:
        self.target_db = target_db
        self.events: list[tuple[str, dict[str, Any]]] = []

    def started(self, event: CommandStartedEvent) -> None:
        if event.database_name == self.target_db:
            self.events.append((event.command_name, dict(event.command)))

    def succeeded(self, event: CommandSucceededEvent) -> None:
        return None

    def failed(self, event: CommandFailedEvent) -> None:
        return None

    def clear(self) -> None:
        self.events.clear()

    def write_commands(self) -> list[dict[str, Any]]:
        return [cmd for name, cmd in self.events if name in ("insert", "update", "delete", "bulkWrite")]

    def update_commands(self) -> list[dict[str, Any]]:
        return [cmd for name, cmd in self.events if name == "update"]


def restore_and_verify_workload_collections(
    db: Database[Any],
    coll_mapping: Mapping[str, str],
    initial_docs_by_coll: Mapping[str, Sequence[Mapping[str, Any]]],
    initial_schema: LogicalSchema,
) -> dict[str, list[dict[str, Any]]]:
    """Drop, re-insert, and verify exact initial BSON state before running a config."""
    phys_initial_docs: dict[str, list[dict[str, Any]]] = {}
    for logical_coll, docs in initial_docs_by_coll.items():
        phys_name = coll_mapping[logical_coll]
        db.drop_collection(phys_name)
        copied_docs = [deep_copy_bson_value(dict(d)) for d in docs]
        if copied_docs:
            db[phys_name].insert_many([deep_copy_bson_value(dict(d)) for d in copied_docs])
        else:
            db.create_collection(phys_name)
        phys_initial_docs[phys_name] = copied_docs

    # Verify reset cleanly before executing migration
    restored_docs = {
        phys_name: read_collection_documents(db, phys_name)
        for phys_name in phys_initial_docs
    }
    reset_report = compare_complete_migration_states(
        left_docs_by_coll=restored_docs,
        right_docs_by_coll=phys_initial_docs,
        left_schema=initial_schema,
        right_schema=initial_schema.copy(),
        initial_docs_by_coll=phys_initial_docs,
        touched_fields_by_coll={pname: set() for pname in phys_initial_docs},
        target_collections=tuple(sorted(phys_initial_docs.keys())),
    )
    if not reset_report.complete_migration_verified or not reset_report.equivalent:
        raise AssertionError(
            f"Collection restoration failed before execution: {reset_report.mismatches}"
        )
    return phys_initial_docs


@dataclass(frozen=True)
class ConfigExecutionRecord:
    """Detailed structured result for one (workload, config) execution."""

    workload_id: str
    category: str
    seed: int | None
    doc_count_total: int
    doc_counts_by_coll: dict[str, int]
    collection_count: int
    logical_sco_count: int
    requested_config: str
    actual_config: str | None
    requested_scheduler_representation: str | None
    actual_scheduler_representation: str | None
    expected_outcome: str
    actual_outcome: str
    complete_migration_verified: bool
    independent_complete_verified: bool
    b1_complete_verified: bool
    p1_equivalence_verified: bool | None
    mismatch_details: list[str]
    fallback_used: bool
    fallback_reason: str | None
    fault_injected: bool
    planned_client_call_count: int | None
    planned_update_entry_count: int | None
    aggregation_stage_count: int | None
    aggregation_stages_eliminated: int | None
    classification: str


def verify_workload_across_seven_configs(
    db: Database[Any],
    workload: CorrectnessWorkload,
    *,
    run_tag: str | None = None,
) -> list[ConfigExecutionRecord]:
    """Run one successful workload across all 7 active DB configs (executing P1 once after equivalence check)."""
    tag = run_tag or uuid.uuid4().hex[:8]
    coll_mapping = {
        lc: f"p33_{tag}_{workload.workload_id}_{lc}"
        for lc in workload.initial_docs_by_coll
    }
    ops, init_schema, phys_init_docs = retarget_workload(workload, db.name, coll_mapping)
    target_colls_tuple = tuple(sorted(coll_mapping.values()))
    doc_counts = {lc: len(docs) for lc, docs in workload.initial_docs_by_coll.items()}
    total_docs = sum(doc_counts.values())

    records: list[ConfigExecutionRecord] = []
    b1_actual_docs: dict[str, list[dict[str, Any]]] | None = None
    b1_actual_schema: LogicalSchema | None = None

    try:
        # Step 1: Independently compute expected end state from first principles
        independent = compute_independent_expected_state(
            db.name, ops, init_schema, phys_init_docs
        )

        # Step 2: Verify exact 8-level P1 equivalence between explicit_dag and prefix_ready
        p1_eq_report = assert_p1_representations_equivalent(ops, init_schema)
        p1_eq_ok = bool(p1_eq_report.equivalent)
        # Execute the verified equivalent P1 plan once via EXPLICIT_DAG (and verify PREFIX_READY plan matches identically)
        assert p1_eq_report.prefix_ready_plan.accounting.dag_node_count == 0
        assert p1_eq_report.prefix_ready_plan.accounting.dag_edge_count == 0

        for cfg in ACTIVE_SEVEN_CONFIGS:
            restore_and_verify_workload_collections(db, coll_mapping, workload.initial_docs_by_coll, init_schema)
            p1_rep = P1Representation.EXPLICIT_DAG if cfg == MigrationConfig.P1 else None
            plan = build_execution_plan(cfg, ops, init_schema, p1_representation=p1_rep)
            res: ExecutedPlanResult = execute_execution_plan(
                db,
                plan,
                expected_initial_schema=init_schema,
                expected_operations=ops,
                expected_config=cfg,
                expected_p1_representation=p1_rep,
            )

            actual_docs = {
                pname: read_collection_documents(db, pname)
                for pname in target_colls_tuple
            }

            # Compare against independent expected state
            rep_indep: EquivalenceReport = compare_complete_migration_states(
                left_docs_by_coll=actual_docs,
                right_docs_by_coll=independent.final_docs_by_coll,
                left_schema=res.final_schema,
                right_schema=independent.final_schema,
                initial_docs_by_coll=phys_init_docs,
                touched_fields_by_coll=independent.touched_fields_by_coll,
                target_collections=target_colls_tuple,
            )

            if cfg == MigrationConfig.B1:
                b1_actual_docs = actual_docs
                b1_actual_schema = res.final_schema
                rep_b1 = compare_complete_migration_states(
                    left_docs_by_coll=actual_docs,
                    right_docs_by_coll=b1_actual_docs,
                    left_schema=res.final_schema,
                    right_schema=b1_actual_schema,
                    initial_docs_by_coll=phys_init_docs,
                    touched_fields_by_coll=independent.touched_fields_by_coll,
                    target_collections=target_colls_tuple,
                )
            else:
                assert b1_actual_docs is not None and b1_actual_schema is not None
                rep_b1 = compare_complete_migration_states(
                    left_docs_by_coll=actual_docs,
                    right_docs_by_coll=b1_actual_docs,
                    left_schema=res.final_schema,
                    right_schema=b1_actual_schema,
                    initial_docs_by_coll=phys_init_docs,
                    touched_fields_by_coll=independent.touched_fields_by_coll,
                    target_collections=target_colls_tuple,
                )

            mismatches: list[str] = []
            if not rep_indep.equivalent or not rep_indep.complete_migration_verified:
                mismatches.extend([f"[indep] {m}" for m in rep_indep.mismatches])
            if not rep_b1.equivalent or not rep_b1.complete_migration_verified:
                mismatches.extend([f"[vs_B1] {m}" for m in rep_b1.mismatches])
            if res.fallback_used:
                mismatches.append(f"Unexpected fallback_used=True: {res.fallback_reason}")
            if res.actual_config != cfg:
                mismatches.append(f"actual_config {res.actual_config.value} != requested {cfg.value}")

            indep_ok = bool(rep_indep.equivalent and rep_indep.complete_migration_verified)
            b1_ok = bool(rep_b1.equivalent and rep_b1.complete_migration_verified)
            all_ok = indep_ok and b1_ok and not res.fallback_used and res.actual_config == cfg

            if all_ok:
                classification = "independent_expected_state_verified"
                actual_outcome = "applied"
            elif b1_ok and not indep_ok:
                classification = "unexpected_failures"
                actual_outcome = "independent_mismatch"
            else:
                classification = "unexpected_failures"
                actual_outcome = "unexpected_failure"

            records.append(
                ConfigExecutionRecord(
                    workload_id=workload.workload_id,
                    category=workload.category,
                    seed=workload.seed,
                    doc_count_total=total_docs,
                    doc_counts_by_coll=doc_counts,
                    collection_count=len(coll_mapping),
                    logical_sco_count=len(ops),
                    requested_config=cfg.value,
                    actual_config=res.actual_config.value,
                    requested_scheduler_representation=res.requested_scheduler_representation,
                    actual_scheduler_representation=res.scheduler_representation,
                    expected_outcome="applied",
                    actual_outcome=actual_outcome,
                    complete_migration_verified=bool(indep_ok and b1_ok),
                    independent_complete_verified=indep_ok,
                    b1_complete_verified=b1_ok,
                    p1_equivalence_verified=p1_eq_ok if cfg == MigrationConfig.P1 else None,
                    mismatch_details=mismatches,
                    fallback_used=res.fallback_used,
                    fallback_reason=res.fallback_reason,
                    fault_injected=False,
                    planned_client_call_count=res.accounting.planned_client_call_count,
                    planned_update_entry_count=res.accounting.planned_update_entry_count,
                    aggregation_stage_count=res.accounting.aggregation_stage_count,
                    aggregation_stages_eliminated=res.accounting.aggregation_stages_eliminated,
                    classification=classification,
                )
            )
    finally:
        for pname in coll_mapping.values():
            db.drop_collection(pname)

    return records


# ---------------------------------------------------------------------------
# Task D: Negative & boundary cases (N01-N12)
# ---------------------------------------------------------------------------


def _make_n_record(
    *,
    case_id: str,
    requested_config: str,
    actual_config: str | None,
    requested_rep: str | None = None,
    actual_rep: str | None = None,
    expected_outcome: str,
    actual_outcome: str,
    complete_migration_verified: bool = False,
    fallback_used: bool = False,
    fallback_reason: str | None = None,
    fault_injected: bool = False,
    doc_count_total: int = 0,
    doc_counts_by_coll: dict[str, int] | None = None,
    collection_count: int = 1,
    logical_sco_count: int = 1,
    mismatch_details: list[str] | None = None,
    classification: str,
    planned_client_call_count: int | None = None,
    planned_update_entry_count: int | None = None,
    aggregation_stage_count: int | None = None,
    aggregation_stages_eliminated: int | None = None,
) -> ConfigExecutionRecord:
    return ConfigExecutionRecord(
        workload_id=case_id,
        category=classification,
        seed=None,
        doc_count_total=doc_count_total,
        doc_counts_by_coll=doc_counts_by_coll or {},
        collection_count=collection_count,
        logical_sco_count=logical_sco_count,
        requested_config=requested_config,
        actual_config=actual_config,
        requested_scheduler_representation=requested_rep,
        actual_scheduler_representation=actual_rep,
        expected_outcome=expected_outcome,
        actual_outcome=actual_outcome,
        complete_migration_verified=complete_migration_verified,
        independent_complete_verified=False,
        b1_complete_verified=False,
        p1_equivalence_verified=None,
        mismatch_details=mismatch_details or [],
        fallback_used=fallback_used,
        fallback_reason=fallback_reason,
        fault_injected=fault_injected,
        planned_client_call_count=planned_client_call_count,
        planned_update_entry_count=planned_update_entry_count,
        aggregation_stage_count=aggregation_stage_count,
        aggregation_stages_eliminated=aggregation_stages_eliminated,
        classification=classification,
    )


def run_negative_and_boundary_suite(
    db: Database[Any],
    trace: WriteTraceListener,
    *,
    run_tag: str | None = None,
) -> list[ConfigExecutionRecord]:
    """Execute negative validation & runtime/server-limit boundary cases (N01-N12)."""
    from src.execution_plans import (
        FALLBACK_REASON_PREFIX,
        PlanExecutionError,
        PlanIntegrityError,
        execute_migration,
    )
    from src.schema import (
        LogicalSchemaValidator,
        SchemaValidationError,
        UnsupportedOperationError,
    )

    tag = run_tag or uuid.uuid4().hex[:8]
    created_colls: list[str] = []
    records: list[ConfigExecutionRecord] = []

    def _sandbox(datasets: dict[str, list[dict[str, Any]]], case_tag: str) -> dict[str, str]:
        cmap = {lc: f"p33_{tag}_{case_tag}_{lc}" for lc in datasets}
        created_colls.extend(cmap.values())
        return cmap

    try:
        # N01: Late invalid SCO after valid prefix (zero writes across all 7 configs)
        n01_docs = {"c": [{"_id": 1, "a": "10", "b": 2}]}
        n01_map = _sandbox(n01_docs, "N01")
        cname = n01_map["c"]
        n01_schema = LogicalSchema.from_dict(db.name, {cname: {"a": DataType.STRING, "b": DataType.INT}})
        n01_init = {cname: list(n01_docs["c"])}
        n01_ops: list[SchemaChangeOperation] = [
            AddAttrOp(cname, "new1", DataType.INT, 1),
            CastAttrOp(cname, ("a",), DataType.INT),
            DeleteFeatureOp(cname, "b"),
            AddAttrOp(cname, "new1", DataType.INT, 2),  # late invalid duplicate ADD
        ]
        for cfg in ACTIVE_SEVEN_CONFIGS:
            restore_and_verify_workload_collections(db, n01_map, n01_docs, n01_schema)
            p1_rep = P1Representation.EXPLICIT_DAG if cfg == MigrationConfig.P1 else None
            trace.clear()
            err_msg = ""
            ok = False
            try:
                execute_migration(db, cfg, n01_ops, n01_schema, p1_representation=p1_rep)
            except SchemaValidationError as exc:
                ok = len(trace.write_commands()) == 0
                err_msg = str(exc)
            post_docs = read_collection_documents(db, cname)
            state_intact = compare_complete_migration_states(
                left_docs_by_coll={cname: post_docs},
                right_docs_by_coll=n01_init,
                left_schema=n01_schema,
                right_schema=n01_schema,
                initial_docs_by_coll=n01_init,
                touched_fields_by_coll={cname: set()},
                target_collections=(cname,),
            ).complete_migration_verified
            records.append(
                _make_n_record(
                    case_id="N01_late_invalid_after_valid_prefix",
                    requested_config=cfg.value,
                    actual_config=None,
                    requested_rep=p1_rep.value if p1_rep else None,
                    expected_outcome="reject_SchemaValidationError_0_writes",
                    actual_outcome="rejected_0_writes" if (ok and state_intact) else "unexpected_failure",
                    complete_migration_verified=False,
                    doc_count_total=1,
                    doc_counts_by_coll={"c": 1},
                    logical_sco_count=len(n01_ops),
                    mismatch_details=[] if (ok and state_intact) else [err_msg or "Late invalid op allowed writes"],
                    classification="expected_invalid_input_rejections" if (ok and state_intact) else "unexpected_failures",
                )
            )

        # N02: Unsupported scope & illegal field/selector forms
        n02_docs = {"c": [{"_id": 1, "a": "x"}]}
        n02_map = _sandbox(n02_docs, "N02")
        c2n = n02_map["c"]
        n02_schema = LogicalSchema.from_dict(db.name, {c2n: {"a": DataType.STRING}})
        restore_and_verify_workload_collections(db, n02_map, n02_docs, n02_schema)
        bad_scope_ops: list[tuple[str, SchemaChangeOperation, type[Exception]]] = [
            ("for_all_true", AddAttrOp(c2n, "k", DataType.INT, 1, for_all=True), UnsupportedOperationError),
            ("wildcard_coll", AddAttrOp("*", "k", DataType.INT, 1), UnsupportedOperationError),
            ("variation_sel", AddAttrOp(c2n, "k", DataType.INT, 1, selector_variations=("v1",)), UnsupportedOperationError),
            ("nested_dot", AddAttrOp(c2n, "a.b", DataType.INT, 1), UnsupportedOperationError),
            ("id_edit", DeleteFeatureOp(c2n, "_id"), UnsupportedOperationError),
            ("dollar_field", AddAttrOp(c2n, "$bad", DataType.INT, 1), SchemaValidationError),
            ("self_rename", RenameFeatureOp(c2n, "a", "a"), SchemaValidationError),
        ]
        for sub_name, bad_op, exc_cls in bad_scope_ops:
            trace.clear()
            ok = False
            try:
                execute_migration(db, MigrationConfig.P1, [bad_op], n02_schema, p1_representation=P1Representation.EXPLICIT_DAG)
            except exc_cls:
                ok = len(trace.write_commands()) == 0
            records.append(
                _make_n_record(
                    case_id=f"N02_{sub_name}",
                    requested_config="P1",
                    actual_config=None,
                    requested_rep="explicit_dag",
                    expected_outcome=f"reject_{exc_cls.__name__}_0_writes",
                    actual_outcome="rejected_0_writes" if ok else "unexpected_failure",
                    doc_count_total=1,
                    doc_counts_by_coll={"c": 1},
                    classification="expected_invalid_input_rejections" if ok else "unexpected_failures",
                )
            )

        # N03-N06: Schema preconditions & typed defaults & UTF-8 boundaries (zero writes)
        n03_docs = {"c": [{"_id": 1, "existing": "x"}]}
        n03_map = _sandbox(n03_docs, "N03")
        c3n = n03_map["c"]
        n03_schema = LogicalSchema.from_dict(db.name, {c3n: {"existing": DataType.STRING}})
        restore_and_verify_workload_collections(db, n03_map, n03_docs, n03_schema)
        precond_cases: list[tuple[str, list[SchemaChangeOperation], type[Exception]]] = [
            ("N03_duplicate_add", [AddAttrOp(c3n, "existing", DataType.STRING, "y")], SchemaValidationError),
            ("N04_rename_missing_src", [RenameFeatureOp(c3n, "absent", "dst")], SchemaValidationError),
            ("N04_rename_existing_dst", [AddAttrOp(c3n, "dst", DataType.INT, 1), RenameFeatureOp(c3n, "existing", "dst")], SchemaValidationError),
            ("N05_cast_timestamp_unsupported", [CastAttrOp(c3n, ("existing",), DataType.TIMESTAMP)], UnsupportedOperationError),
            ("N06_add_bool_for_int", [AddAttrOp(c3n, "b_bad", DataType.INT, True)], SchemaValidationError),
            ("N06_add_int64_for_int", [AddAttrOp(c3n, "i64_bad", DataType.INT, Int64(1))], SchemaValidationError),
            ("N06_add_ts_literal", [AddAttrOp(c3n, "ts_bad", DataType.TIMESTAMP, Timestamp(1, 1))], SchemaValidationError),
            ("N06_add_nul_map_key", [AddAttrOp(c3n, "m_bad", DataType.MAP, {"a\x00b": 1})], SchemaValidationError),
            ("N06_add_lone_surrogate", [AddAttrOp(c3n, "sur\ud800", DataType.INT, 1)], SchemaValidationError),
        ]
        for cid, bad_ops, exc_cls in precond_cases:
            trace.clear()
            ok = False
            try:
                execute_migration(db, MigrationConfig.C4, bad_ops, n03_schema)
            except exc_cls:
                ok = len(trace.write_commands()) == 0
            records.append(
                _make_n_record(
                    case_id=cid,
                    requested_config="C4",
                    actual_config=None,
                    expected_outcome=f"reject_{exc_cls.__name__}_0_writes",
                    actual_outcome="rejected_0_writes" if ok else "unexpected_failure",
                    doc_count_total=1,
                    doc_counts_by_coll={"c": 1},
                    logical_sco_count=len(bad_ops),
                    classification="expected_invalid_input_rejections" if ok else "unexpected_failures",
                )
            )

        # N07: Missing schema collection & physically empty target collection (across B1..P1)
        n07_docs = {"empty": []}
        n07_map = _sandbox(n07_docs, "N07")
        c7n = n07_map["empty"]
        n07_schema = LogicalSchema.from_dict(db.name, {c7n: {"x": DataType.STRING}})
        trace.clear()
        missing_coll_ok = False
        try:
            execute_migration(db, MigrationConfig.B1, [AddAttrOp(f"missing_{tag}", "x", DataType.INT, 1)], n07_schema)
        except SchemaValidationError:
            missing_coll_ok = len(trace.write_commands()) == 0
        records.append(
            _make_n_record(
                case_id="N07_missing_collection_in_schema",
                requested_config="B1",
                actual_config=None,
                expected_outcome="reject_SchemaValidationError_0_writes",
                actual_outcome="rejected_0_writes" if missing_coll_ok else "unexpected_failure",
                classification="expected_invalid_input_rejections" if missing_coll_ok else "unexpected_failures",
            )
        )
        for cfg in ACTIVE_SEVEN_CONFIGS:
            restore_and_verify_workload_collections(db, n07_map, n07_docs, n07_schema)
            p1_rep = P1Representation.PREFIX_READY if cfg == MigrationConfig.P1 else None
            trace.clear()
            ok = False
            try:
                execute_migration(
                    db,
                    cfg,
                    [CastAttrOp(c7n, ("x",), DataType.INT)],
                    n07_schema,
                    p1_representation=p1_rep,
                    require_non_empty_collections=True,
                )
            except SchemaValidationError:
                ok = len(trace.write_commands()) == 0
            records.append(
                _make_n_record(
                    case_id="N07_empty_target_collection",
                    requested_config=cfg.value,
                    actual_config=None,
                    requested_rep=p1_rep.value if p1_rep else None,
                    expected_outcome="reject_empty_collection_0_writes",
                    actual_outcome="rejected_0_writes" if ok else "unexpected_failure",
                    classification="expected_invalid_input_rejections" if ok else "unexpected_failures",
                )
            )

        # N08: Runtime CAST conversion failure across ALL 7 configs (fail-fast, rolled_back=False, NO fallback)
        n08_docs = {
            "badcast": [
                {"_id": 1, "raw": "10"},
                {"_id": 2, "raw": "not_an_int"},
            ]
        }
        n08_map = _sandbox(n08_docs, "N08")
        c8n = n08_map["badcast"]
        n08_schema = LogicalSchema.from_dict(db.name, {c8n: {"raw": DataType.STRING}})
        n08_ops: list[SchemaChangeOperation] = [CastAttrOp(c8n, ("raw",), DataType.INT)]
        for cfg in ACTIVE_SEVEN_CONFIGS:
            restore_and_verify_workload_collections(db, n08_map, n08_docs, n08_schema)
            p1_rep = P1Representation.EXPLICIT_DAG if cfg == MigrationConfig.P1 else None
            ok = False
            try:
                execute_migration(db, cfg, n08_ops, n08_schema, p1_representation=p1_rep)
            except PlanExecutionError as exc:
                ok = (exc.rolled_back is False) and (exc.config == cfg) and (exc.failed_call_index == 0)
            records.append(
                _make_n_record(
                    case_id="N08_runtime_cast_failure_unconvertible",
                    requested_config=cfg.value,
                    actual_config=cfg.value,
                    requested_rep=p1_rep.value if p1_rep else None,
                    expected_outcome="PlanExecutionError_rolled_back_False",
                    actual_outcome="failed_runtime_as_expected" if ok else "unexpected_failure",
                    doc_count_total=2,
                    doc_counts_by_coll={"badcast": 2},
                    classification="runtime_and_server_limit_boundaries" if ok else "unexpected_failures",
                )
            )

        # N09: Genuine fault-injected pre-write C2 fallback (explicitly labeled fault_injected=True)
        n09_docs = {
            "C": [{"_id": 1, "a": "10", "d1": 1}],
            "U": [{"_id": 2, "u": "5"}],
        }
        n09_map = _sandbox(n09_docs, "N09")
        c9, u9 = n09_map["C"], n09_map["U"]
        n09_schema = LogicalSchema.from_dict(
            db.name,
            {c9: {"a": DataType.STRING, "d1": DataType.INT}, u9: {"u": DataType.STRING}},
        )
        n09_ops: list[SchemaChangeOperation] = [
            AddAttrOp(c9, "n1", DataType.INT, 1),
            CastAttrOp(u9, ("u",), DataType.DOUBLE),
            DeleteFeatureOp(c9, "d1"),
            AddAttrOp(c9, "n2", DataType.INT, 2),
            CastAttrOp(c9, ("a",), DataType.INT),
        ]
        restore_and_verify_workload_collections(db, n09_map, n09_docs, n09_schema)
        c2_ref = execute_migration(db, MigrationConfig.C2, n09_ops, n09_schema)
        c2_docs = {c9: read_collection_documents(db, c9), u9: read_collection_documents(db, u9)}
        c2_idxs = list(c2_ref.actual_emitted_occurrence_indices)

        for cfg, p1_rep, expected_lbl in (
            (MigrationConfig.C4, None, "C4"),
            (MigrationConfig.P1, P1Representation.EXPLICIT_DAG, "P1(explicit_dag)"),
            (MigrationConfig.P1, P1Representation.PREFIX_READY, "P1(prefix_ready)"),
        ):
            class _FaultInjectedRevalidationValidator(LogicalSchemaValidator):
                def validate_and_apply_sequence(self, initial_schema, operations):
                    idxs = [o.original_index for o in operations if hasattr(o, "original_index")]
                    if idxs not in (list(range(len(operations))), c2_idxs):
                        raise SchemaValidationError(f"Injected post-reorder rejection for {expected_lbl}")
                    return super().validate_and_apply_sequence(initial_schema, operations)

            restore_and_verify_workload_collections(db, n09_map, n09_docs, n09_schema)
            res = execute_migration(
                db,
                cfg,
                n09_ops,
                n09_schema,
                validator=_FaultInjectedRevalidationValidator(),
                p1_representation=p1_rep,
                verify_policy_schedule=True,
            )
            act_docs = {c9: read_collection_documents(db, c9), u9: read_collection_documents(db, u9)}
            indep = compute_independent_expected_state(
                db.name,
                n09_ops,
                n09_schema,
                {c9: n09_docs["C"], u9: n09_docs["U"]},
            )
            rep_c2 = compare_complete_migration_states(
                left_docs_by_coll=act_docs,
                right_docs_by_coll=c2_docs,
                left_schema=res.final_schema,
                right_schema=c2_ref.final_schema,
                initial_docs_by_coll={c9: n09_docs["C"], u9: n09_docs["U"]},
                touched_fields_by_coll=indep.touched_fields_by_coll,
                target_collections=(c9, u9),
            )
            rep_ind = compare_complete_migration_states(
                left_docs_by_coll=act_docs,
                right_docs_by_coll=indep.final_docs_by_coll,
                left_schema=res.final_schema,
                right_schema=indep.final_schema,
                initial_docs_by_coll={c9: n09_docs["C"], u9: n09_docs["U"]},
                touched_fields_by_coll=indep.touched_fields_by_coll,
                target_collections=(c9, u9),
            )
            ok = (
                res.requested_config == cfg
                and res.actual_config == MigrationConfig.C2
                and res.fallback_used is True
                and res.fallback_reason is not None
                and res.fallback_reason.startswith(f"{FALLBACK_REASON_PREFIX}[{expected_lbl}]: ")
                and rep_c2.complete_migration_verified
                and rep_ind.complete_migration_verified
            )
            records.append(
                ConfigExecutionRecord(
                    workload_id="N09_fault_injected_c2_fallback",
                    category="runtime_and_server_limit_boundaries",
                    seed=None,
                    doc_count_total=2,
                    doc_counts_by_coll={"C": 1, "U": 1},
                    collection_count=2,
                    logical_sco_count=len(n09_ops),
                    requested_config=cfg.value,
                    actual_config=res.actual_config.value,
                    requested_scheduler_representation=res.requested_scheduler_representation,
                    actual_scheduler_representation=res.scheduler_representation,
                    expected_outcome="fault_injected_fallback_to_C2_verified",
                    actual_outcome="fault_injected_fallback_to_C2" if ok else "unexpected_failure",
                    complete_migration_verified=bool(rep_c2.complete_migration_verified and rep_ind.complete_migration_verified),
                    independent_complete_verified=bool(rep_ind.complete_migration_verified),
                    b1_complete_verified=bool(rep_c2.complete_migration_verified),
                    p1_equivalence_verified=None,
                    mismatch_details=[] if ok else ["Fault-injected C2 fallback assertion mismatch"],
                    fallback_used=res.fallback_used,
                    fallback_reason=res.fallback_reason,
                    fault_injected=True,
                    planned_client_call_count=res.accounting.planned_client_call_count,
                    planned_update_entry_count=res.accounting.planned_update_entry_count,
                    aggregation_stage_count=res.accounting.aggregation_stage_count,
                    aggregation_stages_eliminated=res.accounting.aggregation_stages_eliminated,
                    classification="runtime_and_server_limit_boundaries" if ok else "unexpected_failures",
                )
            )

        # N10: Plan integrity boundary (wrong DB identity & unaccepted copy rejected with 0 writes)
        n10_docs = {"c": [{"_id": 1, "x": "10"}]}
        n10_map = _sandbox(n10_docs, "N10")
        c10 = n10_map["c"]
        n10_schema = LogicalSchema.from_dict(db.name, {c10: {"x": DataType.STRING}})
        restore_and_verify_workload_collections(db, n10_map, n10_docs, n10_schema)
        wrong_db_schema = LogicalSchema.from_dict("wrong_db_name", {c10: {"x": DataType.STRING}})
        wrong_db_plan = build_execution_plan(MigrationConfig.C4, [CastAttrOp(c10, ("x",), DataType.INT)], wrong_db_schema)
        trace.clear()
        wrong_db_ok = False
        try:
            execute_execution_plan(db, wrong_db_plan)
        except PlanIntegrityError:
            wrong_db_ok = len(trace.write_commands()) == 0
        records.append(
            _make_n_record(
                case_id="N10_wrong_db_plan_integrity_rejected",
                requested_config="C4",
                actual_config=None,
                expected_outcome="PlanIntegrityError_0_writes",
                actual_outcome="rejected_0_writes" if wrong_db_ok else "unexpected_failure",
                doc_count_total=1,
                doc_counts_by_coll={"c": 1},
                classification="expected_invalid_input_rejections" if wrong_db_ok else "unexpected_failures",
            )
        )

        accepted_plan = build_execution_plan(MigrationConfig.C4, [CastAttrOp(c10, ("x",), DataType.INT)], n10_schema)
        unaccepted_copy = ReusableExecutionPlan(
            requested_config=accepted_plan.requested_config,
            actual_config=accepted_plan.actual_config,
            frozen_initial_schema=accepted_plan.frozen_initial_schema,
            original_occurrences=accepted_plan.original_occurrences,
            scheduled_occurrences=accepted_plan.scheduled_occurrences,
            frozen_final_schema=accepted_plan.frozen_final_schema,
            client_calls=accepted_plan.client_calls,
            accounting=accepted_plan.accounting,
            scheduler_representation=accepted_plan.scheduler_representation,
            fallback_used=accepted_plan.fallback_used,
            fallback_reason=accepted_plan.fallback_reason,
            actual_emitted_occurrence_indices=accepted_plan.actual_emitted_occurrence_indices,
            requested_scheduler_representation=accepted_plan.requested_scheduler_representation,
        )
        trace.clear()
        unaccepted_ok = False
        try:
            execute_execution_plan(db, unaccepted_copy)
        except PlanIntegrityError:
            unaccepted_ok = len(trace.write_commands()) == 0
        records.append(
            _make_n_record(
                case_id="N10_unaccepted_plan_copy_rejected",
                requested_config="C4",
                actual_config=None,
                expected_outcome="PlanIntegrityError_0_writes",
                actual_outcome="rejected_0_writes" if unaccepted_ok else "unexpected_failure",
                doc_count_total=1,
                doc_counts_by_coll={"c": 1},
                classification="expected_invalid_input_rejections" if unaccepted_ok else "unexpected_failures",
            )
        )

        # N11: Runtime failure AFTER earlier committed writes across multiple collections
        n11_docs = {
            "c0": [{"_id": 1, "x": "10"}],
            "c1": [{"_id": 2, "bad": "not_an_int"}],
            "c2": [{"_id": 3, "z": 1}],
        }
        n11_map = _sandbox(n11_docs, "N11")
        fc0, fc1, fc2 = n11_map["c0"], n11_map["c1"], n11_map["c2"]
        n11_schema = LogicalSchema.from_dict(
            db.name,
            {fc0: {"x": DataType.STRING}, fc1: {"bad": DataType.STRING}, fc2: {"z": DataType.INT}},
        )
        n11_ops: list[SchemaChangeOperation] = [
            CastAttrOp(fc0, ("x",), DataType.INT),
            CastAttrOp(fc1, ("bad",), DataType.INT),
            AddAttrOp(fc2, "after_fail", DataType.INT, 7),
        ]
        for cfg in (MigrationConfig.B1, MigrationConfig.C4, MigrationConfig.P1):
            restore_and_verify_workload_collections(db, n11_map, n11_docs, n11_schema)
            p1_rep = P1Representation.PREFIX_READY if cfg == MigrationConfig.P1 else None
            trace.clear()
            ok = False
            try:
                execute_migration(db, cfg, n11_ops, n11_schema, p1_representation=p1_rep)
            except PlanExecutionError as exc:
                sent_colls = [cmd["update"] for cmd in trace.update_commands()]
                c0_post = read_collection_documents(db, fc0)
                c1_post = read_collection_documents(db, fc1)
                c2_post = read_collection_documents(db, fc2)
                ok = (
                    exc.rolled_back is False
                    and exc.failed_call_index == 1
                    and exc.collection == fc1
                    and len(exc.completed_call_results) == 1
                    and exc.completed_call_results[0].collection == fc0
                    and sent_colls == [fc0, fc1]
                    and c0_post == [{"_id": 1, "x": 10}]
                    and c1_post == [{"_id": 2, "bad": "not_an_int"}]
                    and c2_post == [{"_id": 3, "z": 1}]
                )
            records.append(
                _make_n_record(
                    case_id="N11_runtime_failure_after_earlier_committed_writes",
                    requested_config=cfg.value,
                    actual_config=cfg.value,
                    requested_rep=p1_rep.value if p1_rep else None,
                    expected_outcome="PlanExecutionError_fail_fast_call1_committed_call0",
                    actual_outcome="failed_runtime_as_expected" if ok else "unexpected_failure",
                    doc_count_total=3,
                    doc_counts_by_coll={"c0": 1, "c1": 1, "c2": 1},
                    collection_count=3,
                    logical_sco_count=3,
                    classification="runtime_and_server_limit_boundaries" if ok else "unexpected_failures",
                )
            )

        # N12: Server Int32 overflow limit when casting Int64(2**40) -> DataType.INT
        n12_docs = {"ovf": [{"_id": 1, "big": Int64(2**40)}]}
        n12_map = _sandbox(n12_docs, "N12")
        c12 = n12_map["ovf"]
        n12_schema = LogicalSchema.from_dict(db.name, {c12: {"big": DataType.INT}})
        for cfg in (MigrationConfig.B1, MigrationConfig.C4, MigrationConfig.P1):
            restore_and_verify_workload_collections(db, n12_map, n12_docs, n12_schema)
            p1_rep = P1Representation.EXPLICIT_DAG if cfg == MigrationConfig.P1 else None
            ok = False
            try:
                execute_migration(db, cfg, [CastAttrOp(c12, ("big",), DataType.INT)], n12_schema, p1_representation=p1_rep)
            except PlanExecutionError as exc:
                ok = exc.rolled_back is False and exc.collection == c12
            records.append(
                _make_n_record(
                    case_id="N12_server_int32_overflow_boundary",
                    requested_config=cfg.value,
                    actual_config=cfg.value,
                    requested_rep=p1_rep.value if p1_rep else None,
                    expected_outcome="PlanExecutionError_int32_overflow_rolled_back_False",
                    actual_outcome="failed_runtime_as_expected" if ok else "unexpected_failure",
                    doc_count_total=1,
                    doc_counts_by_coll={"ovf": 1},
                    classification="runtime_and_server_limit_boundaries" if ok else "unexpected_failures",
                )
            )
    finally:
        for cname in created_colls:
            db.drop_collection(cname)

    return records

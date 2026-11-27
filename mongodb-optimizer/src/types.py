"""Orion-inspired logical data types, BSON type mappings, and deterministic defaults."""

from __future__ import annotations

import math
from enum import Enum
from typing import Any

from bson import ObjectId

from .operations import OMITTED

INT32_MIN = -(2**31)
INT32_MAX = 2**31 - 1


class DataType(str, Enum):
    """Logical data types adapted from Athena / Orion."""

    INTEGER = "Integer"
    INT = "Int"
    NUMBER = "Number"
    FLOAT = "Float"
    DOUBLE = "Double"
    BOOL = "Bool"
    BOOLEAN = "Boolean"
    STRING = "String"
    IDENTIFIER = "Identifier"
    TIMESTAMP = "Timestamp"
    NULL = "Null"
    LIST = "List"
    SET = "Set"
    TUPLE = "Tuple"
    MAP = "Map"

    @property
    def canonical_group(self) -> str:
        """Group equivalent type aliases for compatibility comparisons."""
        if self in (DataType.INTEGER, DataType.INT, DataType.NUMBER):
            return "int32"
        if self in (DataType.FLOAT, DataType.DOUBLE):
            return "double"
        if self in (DataType.BOOL, DataType.BOOLEAN):
            return "bool"
        return self.value.lower()


# Preserved from TypeConverter.xtend lines 34-45.
# Note: MongoDB 8.0.38 $convert rejects BSON type 17 (Timestamp) with error code 241.
ORION_BSON_TYPE_CODES: dict[DataType, int] = {
    DataType.INTEGER: 16,
    DataType.INT: 16,
    DataType.NUMBER: 16,
    DataType.FLOAT: 1,
    DataType.DOUBLE: 1,
    DataType.BOOL: 8,
    DataType.BOOLEAN: 8,
    DataType.STRING: 2,
    DataType.IDENTIFIER: 7,
    DataType.TIMESTAMP: 17,
}

# Verified against MongoDB Community Server 8.0.38 via $convert probes.
SUPPORTED_CAST_BSON_TYPES: dict[DataType, int] = {
    DataType.INTEGER: 16,
    DataType.INT: 16,
    DataType.NUMBER: 16,
    DataType.FLOAT: 1,
    DataType.DOUBLE: 1,
    DataType.BOOL: 8,
    DataType.BOOLEAN: 8,
    DataType.STRING: 2,
    DataType.IDENTIFIER: 7,
}

EXPECTED_BSON_TYPE_NAMES: dict[DataType, str] = {
    DataType.INTEGER: "int",
    DataType.INT: "int",
    DataType.NUMBER: "int",
    DataType.FLOAT: "double",
    DataType.DOUBLE: "double",
    DataType.BOOL: "bool",
    DataType.BOOLEAN: "bool",
    DataType.STRING: "string",
    DataType.IDENTIFIER: "objectId",
    DataType.TIMESTAMP: "timestamp",
    DataType.NULL: "null",
    DataType.LIST: "array",
    DataType.SET: "array",
    DataType.TUPLE: "array",
    DataType.MAP: "object",
}

_CASE_INSENSITIVE_MAP: dict[str, DataType] = {
    dt.value.lower(): dt for dt in DataType
}


def parse_data_type(raw: DataType | str | None) -> DataType | None:
    """Parse a DataType enum or string alias (case-insensitive)."""
    if raw is None or isinstance(raw, DataType):
        return raw
    if not isinstance(raw, str):
        raise ValueError(f"Unsupported data type specification: {raw!r}")
    key = raw.strip().lower()
    if key not in _CASE_INSENSITIVE_MAP:
        raise ValueError(f"Unknown Orion data type: {raw!r}")
    return _CASE_INSENSITIVE_MAP[key]


def get_cast_bson_type_code(target_type: DataType) -> int:
    """Return the verified MongoDB numeric BSON type code for CAST ATTR."""
    if target_type == DataType.TIMESTAMP:
        raise ValueError(
            "CAST ATTR to Timestamp (Orion BSON type 17) is unsupported on MongoDB "
            "8.0.38 $convert (fails with error code 241; BSON Timestamp is distinct "
            "from BSON Date type 9)."
        )
    if target_type not in SUPPORTED_CAST_BSON_TYPES:
        raise ValueError(
            f"Unsupported CAST target type: {target_type.value}. "
            "Only primitive types supported by MongoDB $convert are allowed."
        )
    return SUPPORTED_CAST_BSON_TYPES[target_type]


def resolve_add_default(data_type: DataType | None, default_value: Any) -> Any:
    """Resolve and validate deterministic default values for ADD ATTR.

    Distinguishes OMITTED (use Orion-style implicit base default for the type)
    from explicit None (explicit BSON null default).
    """
    if default_value is OMITTED:
        return _resolve_implicit_default(data_type)

    if default_value is None:
        return None

    if data_type is None:
        raise ValueError(
            "Typed explicit default value cannot be paired with untyped ADD ATTR "
            "unless default_value is OMITTED or None."
        )

    if data_type == DataType.NULL:
        raise ValueError("DataType.Null only permits OMITTED or None as default_value.")

    if data_type in (DataType.INTEGER, DataType.INT, DataType.NUMBER):
        if isinstance(default_value, bool) or not isinstance(default_value, int):
            raise ValueError(
                f"Expected int (not bool) default for {data_type.value}, "
                f"got {type(default_value).__name__}."
            )
        if not (INT32_MIN <= default_value <= INT32_MAX):
            raise ValueError(
                f"Integer default {default_value} exceeds 32-bit signed int range "
                f"[{INT32_MIN}, {INT32_MAX}] required for BSON int (type 16)."
            )
        return default_value

    if data_type in (DataType.FLOAT, DataType.DOUBLE):
        if isinstance(default_value, bool) or not isinstance(default_value, (int, float)):
            raise ValueError(
                f"Expected float/int default for {data_type.value}, "
                f"got {type(default_value).__name__}."
            )
        val = float(default_value)
        if not math.isfinite(val):
            raise ValueError(f"Non-finite float default is not allowed: {default_value!r}")
        return val

    if data_type in (DataType.BOOL, DataType.BOOLEAN):
        if not isinstance(default_value, bool):
            raise ValueError(
                f"Expected bool default for {data_type.value}, "
                f"got {type(default_value).__name__}."
            )
        return default_value

    if data_type == DataType.STRING:
        if not isinstance(default_value, str):
            raise ValueError(
                f"Expected str default for String, got {type(default_value).__name__}."
            )
        return default_value

    if data_type == DataType.IDENTIFIER:
        if not isinstance(default_value, ObjectId):
            raise ValueError(
                "Expected explicit bson.ObjectId for deterministic Identifier default; "
                f"got {type(default_value).__name__}."
            )
        return default_value

    if data_type == DataType.TIMESTAMP:
        raise ValueError(
            "Timestamp defaults are excluded from the Phase 2.2 deterministic scope "
            "(Orion's ADD ATTR generator falls back to empty string '' rather than BSON Timestamp)."
        )

    if data_type in (DataType.LIST, DataType.SET, DataType.TUPLE):
        if not isinstance(default_value, list):
            raise ValueError(
                f"Expected list default for {data_type.value}, "
                f"got {type(default_value).__name__}."
            )
        return list(default_value)

    if data_type == DataType.MAP:
        if not isinstance(default_value, dict):
            raise ValueError(
                f"Expected dict default for Map, got {type(default_value).__name__}."
            )
        for k in default_value:
            if not isinstance(k, str):
                raise ValueError("MongoDB Map document keys must be strings.")
        return dict(default_value)

    raise ValueError(f"Unsupported data type for ADD ATTR: {data_type!r}")


def _resolve_implicit_default(data_type: DataType | None) -> Any:
    """Match Orion2MongoDB.xtend lines 543-615 deterministic implicit defaults."""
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
    if data_type == DataType.IDENTIFIER:
        raise ValueError(
            "Implicit default for Identifier (Orion ObjectId()) is non-deterministic "
            "and excluded from deterministic Phase 2.2 workloads unless an explicit "
            "bson.ObjectId is supplied."
        )
    if data_type == DataType.TIMESTAMP:
        raise ValueError(
            "Implicit default for Timestamp is excluded from Phase 2.2 scope "
            "(Orion2MongoDB falls through to '' string, mismatching Timestamp type)."
        )
    raise ValueError(f"Unsupported data type: {data_type!r}")

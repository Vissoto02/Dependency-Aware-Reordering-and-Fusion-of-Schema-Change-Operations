"""Orion-inspired logical data types, BSON type mappings, and deterministic defaults."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from bson import Binary, Decimal128, Int64, ObjectId, Timestamp
from bson.datetime_ms import DatetimeMS

from .operations import OMITTED

INT32_MIN = -(2**31)
INT32_MAX = 2**31 - 1
INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1
MAX_DEFAULT_DEPTH = 32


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


def validate_utf8_str(
    value: Any,
    *,
    label: str = "string",
    forbid_nul: bool = False,
) -> str:
    """Validate that a value is an exact Python str with valid strict UTF-8 bytes."""
    if type(value) is not str:
        raise ValueError(f"Expected {label} to be str, got {type(value).__name__}.")
    if forbid_nul and "\x00" in value:
        raise ValueError(f"Embedded NUL byte is not allowed in {label}: {value!r}.")
    try:
        value.encode("utf-8", errors="strict")
    except UnicodeEncodeError as exc:
        raise ValueError(f"Invalid UTF-8 characters in {label}: {exc}.") from exc
    return value


def _reject_reinit(instance: object, marker_slot: str, label: str) -> None:
    """Block repeat __init__ calls from mutating already-constructed frozen objects."""
    try:
        object.__getattribute__(instance, marker_slot)
    except AttributeError:
        return
    raise AttributeError(f"{label} is immutable and cannot be re-initialized.")


class _FrozenObjectId:
    """Immutable snapshot representation of an exact bson.ObjectId."""

    __slots__ = ("_binary",)

    def __init__(self, binary: bytes) -> None:
        _reject_reinit(self, "_binary", "_FrozenObjectId")
        if type(binary) is not bytes or len(binary) != 12:
            raise ValueError("Invalid ObjectId snapshot payload.")
        object.__setattr__(self, "_binary", binary)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("_FrozenObjectId is immutable.")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("_FrozenObjectId is immutable.")

    def detach(self) -> ObjectId:
        return ObjectId(self._binary)


class _FrozenDecimal128:
    """Immutable snapshot representation of an exact bson.Decimal128 BID."""

    __slots__ = ("_bid",)

    def __init__(self, bid: bytes) -> None:
        _reject_reinit(self, "_bid", "_FrozenDecimal128")
        if type(bid) is not bytes or len(bid) != 16:
            raise ValueError("Invalid Decimal128 snapshot payload.")
        object.__setattr__(self, "_bid", bid)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("_FrozenDecimal128 is immutable.")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("_FrozenDecimal128 is immutable.")

    def detach(self) -> Decimal128:
        return Decimal128.from_bid(self._bid)


class _FrozenBinary:
    """Immutable snapshot representation of an exact bson.Binary."""

    __slots__ = ("_subtype", "_data")

    def __init__(self, subtype: int, data: bytes) -> None:
        _reject_reinit(self, "_data", "_FrozenBinary")
        if type(subtype) is not int or not (0 <= subtype <= 255) or type(data) is not bytes:
            raise ValueError("Invalid Binary snapshot payload.")
        object.__setattr__(self, "_subtype", subtype)
        object.__setattr__(self, "_data", data)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("_FrozenBinary is immutable.")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("_FrozenBinary is immutable.")

    def detach(self) -> Binary:
        return Binary(self._data, self._subtype)


class _FrozenTimestamp:
    """Immutable snapshot representation of an exact bson.Timestamp."""

    __slots__ = ("_time", "_inc")

    def __init__(self, time: int, inc: int) -> None:
        _reject_reinit(self, "_time", "_FrozenTimestamp")
        if type(time) is not int or type(inc) is not int:
            raise ValueError("Invalid Timestamp snapshot payload.")
        object.__setattr__(self, "_time", time)
        object.__setattr__(self, "_inc", inc)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("_FrozenTimestamp is immutable.")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("_FrozenTimestamp is immutable.")

    def detach(self) -> Timestamp:
        return Timestamp(self._time, self._inc)


class _FrozenDatetimeMS:
    """Immutable snapshot representation of an exact bson.datetime_ms.DatetimeMS."""

    __slots__ = ("_ms",)

    def __init__(self, ms: int) -> None:
        _reject_reinit(self, "_ms", "_FrozenDatetimeMS")
        if type(ms) is not int or not (INT64_MIN <= ms <= INT64_MAX):
            raise ValueError("Invalid DatetimeMS snapshot payload.")
        object.__setattr__(self, "_ms", ms)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("_FrozenDatetimeMS is immutable.")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("_FrozenDatetimeMS is immutable.")

    def detach(self) -> DatetimeMS:
        return DatetimeMS(self._ms)


def wrap_immutable_bson(value: Any) -> Any:
    """Wrap exact mutable PyMongo BSON wrappers into immutable snapshot holders."""
    val_type = type(value)
    if val_type is ObjectId:
        return _FrozenObjectId(bytes(value.binary))
    if val_type is Decimal128:
        return _FrozenDecimal128(bytes(value.bid))
    if val_type is Binary:
        return _FrozenBinary(int(value.subtype), bytes(value))
    if val_type is Timestamp:
        return _FrozenTimestamp(int(value.time), int(value.inc))
    if val_type is DatetimeMS:
        return _FrozenDatetimeMS(int(value))
    return value


def unwrap_detached_bson(value: Any) -> Any:
    """Materialize fresh detached PyMongo BSON wrapper objects from snapshot holders."""
    if isinstance(
        value,
        (
            _FrozenObjectId,
            _FrozenDecimal128,
            _FrozenBinary,
            _FrozenTimestamp,
            _FrozenDatetimeMS,
        ),
    ):
        return value.detach()
    val_type = type(value)
    if val_type is ObjectId:
        return ObjectId(value.binary)
    if val_type is Decimal128:
        return Decimal128.from_bid(value.bid)
    if val_type is Binary:
        return Binary(bytes(value), value.subtype)
    if val_type is Timestamp:
        return Timestamp(value.time, value.inc)
    if val_type is DatetimeMS:
        return DatetimeMS(int(value))
    if val_type is Int64:
        return Int64(int(value))
    return value


def _datetime_utc_key(dt: datetime) -> tuple[bool, int]:
    """Return BSON millisecond key distinguishing naive-UTC vs tz-aware representation."""
    if dt.tzinfo is None:
        delta = dt - datetime(1970, 1, 1)
    else:
        delta = dt.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    ms = (delta.days * 86_400 + delta.seconds) * 1000 + (delta.microseconds // 1000)
    return (dt.tzinfo is not None, ms)


def frozen_bson_value_equals(left: Any, right: Any) -> bool:
    """Exact type-preserving recursive equality for BSON values & snapshots.

    Distinguishes bool vs int, Int32 int vs bson.Int64, int vs float,
    +0.0 vs -0.0, embedded key order, Binary subtypes, and OMITTED vs None.
    """
    if left is OMITTED or right is OMITTED:
        return left is right
    l_unwrapped = unwrap_detached_bson(left)
    r_unwrapped = unwrap_detached_bson(right)
    if type(l_unwrapped) is not type(r_unwrapped):
        return False
    if l_unwrapped is None or type(l_unwrapped) in (bool, Int64, int, str, ObjectId):
        return l_unwrapped == r_unwrapped
    if type(l_unwrapped) is float:
        if math.isnan(l_unwrapped) and math.isnan(r_unwrapped):
            return True
        return l_unwrapped == r_unwrapped and math.copysign(
            1.0, l_unwrapped
        ) == math.copysign(1.0, r_unwrapped)
    if type(l_unwrapped) is Decimal128:
        return l_unwrapped.bid == r_unwrapped.bid
    if type(l_unwrapped) is Binary:
        return l_unwrapped.subtype == r_unwrapped.subtype and bytes(
            l_unwrapped
        ) == bytes(r_unwrapped)
    if type(l_unwrapped) is bytes:
        return l_unwrapped == r_unwrapped
    if type(l_unwrapped) is Timestamp:
        return (
            l_unwrapped.time == r_unwrapped.time
            and l_unwrapped.inc == r_unwrapped.inc
        )
    if type(l_unwrapped) is datetime:
        return _datetime_utc_key(l_unwrapped) == _datetime_utc_key(r_unwrapped)
    if type(l_unwrapped) is DatetimeMS:
        return int(l_unwrapped) == int(r_unwrapped)
    if isinstance(l_unwrapped, FrozenBsonArray):
        if len(l_unwrapped) != len(r_unwrapped):
            return False
        return all(
            frozen_bson_value_equals(a, b)
            for a, b in zip(l_unwrapped._items, r_unwrapped._items)
        )
    if isinstance(l_unwrapped, FrozenBsonMap):
        left_entries = l_unwrapped._entries
        right_entries = r_unwrapped._entries
        if len(left_entries) != len(right_entries):
            return False
        return all(
            k1 == k2 and frozen_bson_value_equals(v1, v2)
            for (k1, v1), (k2, v2) in zip(left_entries, right_entries)
        )
    if type(l_unwrapped) is list:
        return len(l_unwrapped) == len(r_unwrapped) and all(
            frozen_bson_value_equals(a, b) for a, b in zip(l_unwrapped, r_unwrapped)
        )
    if type(l_unwrapped) is dict:
        left_items = list(l_unwrapped.items())
        right_items = list(r_unwrapped.items())
        return len(left_items) == len(right_items) and all(
            k1 == k2 and frozen_bson_value_equals(v1, v2)
            for (k1, v1), (k2, v2) in zip(left_items, right_items)
        )
    return l_unwrapped == r_unwrapped


def frozen_bson_value_hash(value: Any) -> int:
    """Hash aligned strictly with frozen_bson_value_equals."""
    if value is OMITTED:
        return hash(("OMITTED",))
    val = unwrap_detached_bson(value)
    if val is None:
        return hash(("null", None))
    val_type = type(val)
    if val_type is bool:
        return hash(("bool", val))
    if val_type is Int64:
        return hash(("int64", int(val)))
    if val_type is int:
        return hash(("int", val))
    if val_type is float:
        if math.isnan(val):
            return hash(("float_nan",))
        return hash(("float", val, math.copysign(1.0, val)))
    if val_type is str:
        return hash(("str", val))
    if val_type is ObjectId:
        return hash(("oid", val.binary))
    if val_type is Decimal128:
        return hash(("dec128", val.bid))
    if val_type is Binary:
        return hash(("binary", val.subtype, bytes(val)))
    if val_type is bytes:
        return hash(("bytes", val))
    if val_type is Timestamp:
        return hash(("ts", val.time, val.inc))
    if val_type is datetime:
        return hash(("dt", _datetime_utc_key(val)))
    if val_type is DatetimeMS:
        return hash(("datetime_ms", int(val)))
    if isinstance(val, FrozenBsonArray):
        return hash(("arr", tuple(frozen_bson_value_hash(x) for x in val._items)))
    if isinstance(val, FrozenBsonMap):
        return hash(
            ("map", tuple((k, frozen_bson_value_hash(v)) for k, v in val._entries))
        )
    return hash((val_type.__name__, val))


class FrozenBsonArray(Sequence[Any]):
    """Immutable ordered sequence of validated nested BSON values."""

    __slots__ = ("_items",)

    def __init__(self, items: Sequence[Any] = ()) -> None:
        _reject_reinit(self, "_items", "FrozenBsonArray")
        object.__setattr__(
            self, "_items", tuple(wrap_immutable_bson(item) for item in items)
        )

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("FrozenBsonArray is immutable.")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("FrozenBsonArray is immutable.")

    def __getitem__(self, index: int | slice) -> Any:
        result = self._items[index]
        if isinstance(index, slice):
            return FrozenBsonArray(result)
        return unwrap_detached_bson(result)

    def __iter__(self):
        return (unwrap_detached_bson(item) for item in self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, FrozenBsonArray):
            return False
        return frozen_bson_value_equals(self, other)

    def __hash__(self) -> int:
        return frozen_bson_value_hash(self)

    def thaw(
        self,
        *,
        container_depth: int = 0,
        active_ancestors: set[int] | None = None,
    ) -> list[Any]:
        """Materialize a fresh mutable Python list for BSON command generation."""
        next_depth = container_depth + 1
        if next_depth > MAX_DEFAULT_DEPTH:
            raise ValueError(
                f"Default container nesting depth exceeds maximum of {MAX_DEFAULT_DEPTH}."
            )
        return [
            thaw_bson_value(
                item,
                container_depth=next_depth,
                active_ancestors=active_ancestors,
            )
            for item in self._items
        ]

    def __repr__(self) -> str:
        return f"FrozenBsonArray({[unwrap_detached_bson(x) for x in self._items]!r})"


class FrozenBsonMap(Mapping[str, Any]):
    """Immutable ordered mapping preserving exact embedded BSON field key order."""

    __slots__ = ("_entries", "_lookup")

    def __init__(self, entries: Sequence[tuple[str, Any]] = ()) -> None:
        _reject_reinit(self, "_entries", "FrozenBsonMap")
        pairs = tuple((k, wrap_immutable_bson(v)) for k, v in entries)
        lookup: dict[str, Any] = {}
        for k, v in pairs:
            if k in lookup:
                raise ValueError(f"Duplicate key in FrozenBsonMap: {k!r}")
            lookup[k] = v
        object.__setattr__(self, "_entries", pairs)
        object.__setattr__(self, "_lookup", lookup)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("FrozenBsonMap is immutable.")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("FrozenBsonMap is immutable.")

    def entries(self) -> tuple[tuple[str, Any], ...]:
        return tuple((k, unwrap_detached_bson(v)) for k, v in self._entries)

    def __getitem__(self, key: str) -> Any:
        return unwrap_detached_bson(self._lookup[key])

    def __iter__(self):
        return (k for k, _ in self._entries)

    def __len__(self) -> int:
        return len(self._entries)

    def __contains__(self, key: object) -> bool:
        return key in self._lookup

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, FrozenBsonMap):
            return False
        return frozen_bson_value_equals(self, other)

    def __hash__(self) -> int:
        return frozen_bson_value_hash(self)

    def thaw(
        self,
        *,
        container_depth: int = 0,
        active_ancestors: set[int] | None = None,
    ) -> dict[str, Any]:
        """Materialize a fresh ordered Python dict for BSON command generation."""
        next_depth = container_depth + 1
        if next_depth > MAX_DEFAULT_DEPTH:
            raise ValueError(
                f"Default container nesting depth exceeds maximum of {MAX_DEFAULT_DEPTH}."
            )
        return {
            k: thaw_bson_value(
                v,
                container_depth=next_depth,
                active_ancestors=active_ancestors,
            )
            for k, v in self._entries
        }

    def __repr__(self) -> str:
        raw_dict = {k: unwrap_detached_bson(v) for k, v in self._entries}
        return f"FrozenBsonMap({raw_dict!r})"


def thaw_bson_value(
    value: Any,
    *,
    container_depth: int = 0,
    active_ancestors: set[int] | None = None,
) -> Any:
    """Convert FrozenBsonArray/FrozenBsonMap snapshots into fresh BSON-encodable objects.

    Enforces active-ancestor cycle checks and MAX_DEFAULT_DEPTH guards so malformed
    caller-constructed containers cannot trigger uncontrolled RecursionError.
    """
    if isinstance(value, FrozenBsonArray):
        return value.thaw(
            container_depth=container_depth,
            active_ancestors=active_ancestors,
        )
    if isinstance(value, FrozenBsonMap):
        return value.thaw(
            container_depth=container_depth,
            active_ancestors=active_ancestors,
        )
    if active_ancestors is None:
        active_ancestors = set()
    if type(value) is list:
        next_depth = container_depth + 1
        if next_depth > MAX_DEFAULT_DEPTH:
            raise ValueError(
                f"Default container nesting depth exceeds maximum of {MAX_DEFAULT_DEPTH}."
            )
        obj_id = id(value)
        if obj_id in active_ancestors:
            raise ValueError("Cyclic container reference cannot be thawed.")
        active_ancestors.add(obj_id)
        try:
            return [
                thaw_bson_value(
                    item,
                    container_depth=next_depth,
                    active_ancestors=active_ancestors,
                )
                for item in value
            ]
        finally:
            active_ancestors.remove(obj_id)
    if type(value) is dict:
        next_depth = container_depth + 1
        if next_depth > MAX_DEFAULT_DEPTH:
            raise ValueError(
                f"Default container nesting depth exceeds maximum of {MAX_DEFAULT_DEPTH}."
            )
        obj_id = id(value)
        if obj_id in active_ancestors:
            raise ValueError("Cyclic container reference cannot be thawed.")
        active_ancestors.add(obj_id)
        try:
            return {
                k: thaw_bson_value(
                    v,
                    container_depth=next_depth,
                    active_ancestors=active_ancestors,
                )
                for k, v in value.items()
            }
        finally:
            active_ancestors.remove(obj_id)
    return unwrap_detached_bson(value)


def _validate_and_copy_nested_value(
    value: Any,
    *,
    container_depth: int,
    active_ancestors: set[int],
    freeze: bool,
) -> Any:
    """Validate and clone/freeze a value in the admitted nested BSON default domain.

    Admitted nested domain (Document 10 Section 4.2):
    - None, bool, ordinary int in signed Int64, bson.Int64 in signed Int64,
      finite IEEE float (signed zero preserved), strict UTF-8 str, bson.ObjectId,
      acyclic list, and acyclic ordered dict with strict UTF-8 NUL-free keys.
    - Maximum nested container depth is MAX_DEFAULT_DEPTH (32).
    - Non-cyclic repeated references to shared child containers are allowed and cloned
      independently by popping containers from active_ancestors on return.
    """
    if value is None:
        return None
    if type(value) is bool:
        return value
    if type(value) is Int64:
        iv = int(value)
        if not (INT64_MIN <= iv <= INT64_MAX):
            raise ValueError(
                f"Nested bson.Int64 value {iv} exceeds signed 64-bit integer range."
            )
        return Int64(iv)
    if type(value) is int:
        if not (INT64_MIN <= value <= INT64_MAX):
            raise ValueError(
                f"Nested integer value {value} exceeds signed 64-bit integer range "
                f"[{INT64_MIN}, {INT64_MAX}]."
            )
        return value
    if type(value) is float:
        if not math.isfinite(value):
            raise ValueError(f"Non-finite nested float is not allowed: {value!r}.")
        return float(value)
    if type(value) is str:
        return validate_utf8_str(value, label="nested string", forbid_nul=False)
    if isinstance(value, ObjectId):
        if type(value) is not ObjectId:
            raise ValueError(f"Unsupported ObjectId subclass: {type(value).__name__}.")
        return ObjectId(value.binary)

    if type(value) is list or isinstance(value, FrozenBsonArray):
        next_depth = container_depth + 1
        if next_depth > MAX_DEFAULT_DEPTH:
            raise ValueError(
                f"Default container nesting depth exceeds maximum of {MAX_DEFAULT_DEPTH}."
            )
        obj_id = id(value)
        if obj_id in active_ancestors:
            raise ValueError("Cyclic container reference is not allowed in ADD ATTR default.")
        active_ancestors.add(obj_id)
        try:
            items = [
                _validate_and_copy_nested_value(
                    item,
                    container_depth=next_depth,
                    active_ancestors=active_ancestors,
                    freeze=freeze,
                )
                for item in value
            ]
        finally:
            active_ancestors.remove(obj_id)
        return FrozenBsonArray(items) if freeze else items

    if type(value) is dict or isinstance(value, FrozenBsonMap):
        next_depth = container_depth + 1
        if next_depth > MAX_DEFAULT_DEPTH:
            raise ValueError(
                f"Default container nesting depth exceeds maximum of {MAX_DEFAULT_DEPTH}."
            )
        obj_id = id(value)
        if obj_id in active_ancestors:
            raise ValueError("Cyclic container reference is not allowed in ADD ATTR default.")
        active_ancestors.add(obj_id)
        try:
            entries_iter = (
                value.entries() if isinstance(value, FrozenBsonMap) else value.items()
            )
            pairs: list[tuple[str, Any]] = []
            for k, v in entries_iter:
                key_str = validate_utf8_str(k, label="Map key", forbid_nul=True)
                clean_val = _validate_and_copy_nested_value(
                    v,
                    container_depth=next_depth,
                    active_ancestors=active_ancestors,
                    freeze=freeze,
                )
                pairs.append((key_str, clean_val))
        finally:
            active_ancestors.remove(obj_id)
        if freeze:
            return FrozenBsonMap(pairs)
        return {k: v for k, v in pairs}

    raise ValueError(
        f"Unsupported value type {type(value).__name__!r} inside nested ADD ATTR default."
    )


def validate_declared_add_type(data_type: Any) -> DataType | None:
    """Validate that an ADD ATTR declared type is None or an exact DataType member."""
    if data_type is None:
        return None
    if type(data_type) is DataType:
        return data_type
    raise ValueError(
        f"Invalid declared ADD ATTR data type {data_type!r}: "
        "expected DataType enum member or None."
    )


def validate_cast_target_type(target_type: Any) -> DataType:
    """Validate that a CAST ATTR target_type is an exact DataType enum member."""
    if type(target_type) is not DataType:
        raise ValueError(
            f"Invalid CAST ATTR target type {target_type!r}: "
            "expected DataType enum member."
        )
    return target_type


def parse_data_type(raw: DataType | str | None) -> DataType | None:
    """Parse a DataType enum or string alias (case-insensitive)."""
    if raw is None or type(raw) is DataType:
        return raw
    if type(raw) is not str:
        raise ValueError(f"Unsupported data type specification: {raw!r}")
    key = raw.strip().lower()
    if key not in _CASE_INSENSITIVE_MAP:
        raise ValueError(f"Unknown Orion data type: {raw!r}")
    return _CASE_INSENSITIVE_MAP[key]


def get_cast_bson_type_code(target_type: DataType) -> int:
    """Return the verified MongoDB numeric BSON type code for CAST ATTR."""
    target_type = validate_cast_target_type(target_type)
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


def resolve_add_default(
    data_type: DataType | None,
    default_value: Any,
    *,
    freeze: bool = False,
) -> Any:
    """Resolve and validate deterministic default values for ADD ATTR.

    Validates declared data_type BEFORE resolving OMITTED or None so unknown
    declared types (including explicit None or string aliases) never bypass
    validation. Declared Int32 types strictly reject bool and bson.Int64.
    Declared LIST/SET/TUPLE preserve the prototype's deterministic ordered-list
    representation and reject raw unordered Python set/tuple inputs.
    """
    data_type = validate_declared_add_type(data_type)
    default_value = unwrap_detached_bson(default_value)

    if default_value is OMITTED:
        return _resolve_implicit_default(data_type, freeze=freeze)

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
        if type(default_value) is not int:
            raise ValueError(
                f"Expected exact Python int (not bool or bson.Int64) default for "
                f"{data_type.value}, got {type(default_value).__name__}."
            )
        if not (INT32_MIN <= default_value <= INT32_MAX):
            raise ValueError(
                f"Integer default {default_value} exceeds 32-bit signed int range "
                f"[{INT32_MIN}, {INT32_MAX}] required for BSON int (type 16)."
            )
        return default_value

    if data_type in (DataType.FLOAT, DataType.DOUBLE):
        if type(default_value) not in (int, float):
            raise ValueError(
                f"Expected float or exact int (not bool or bson.Int64) default for "
                f"{data_type.value}, got {type(default_value).__name__}."
            )
        try:
            val = float(default_value)
        except OverflowError as exc:
            raise ValueError(
                f"Numeric default overflows IEEE-754 Double range: {default_value!r}"
            ) from exc
        if not math.isfinite(val):
            raise ValueError(f"Non-finite float default is not allowed: {default_value!r}")
        return val

    if data_type in (DataType.BOOL, DataType.BOOLEAN):
        if type(default_value) is not bool:
            raise ValueError(
                f"Expected bool default for {data_type.value}, "
                f"got {type(default_value).__name__}."
            )
        return default_value

    if data_type == DataType.STRING:
        return validate_utf8_str(default_value, label="String default", forbid_nul=False)

    if data_type == DataType.IDENTIFIER:
        if type(default_value) is not ObjectId:
            raise ValueError(
                "Expected explicit bson.ObjectId for deterministic Identifier default; "
                f"got {type(default_value).__name__}."
            )
        return ObjectId(default_value.binary)

    if data_type == DataType.TIMESTAMP:
        raise ValueError(
            "Non-null Timestamp defaults are excluded from scope "
            "(only explicit None (null) is permitted for ADD ATTR Timestamp)."
        )

    if data_type in (DataType.LIST, DataType.SET, DataType.TUPLE):
        if type(default_value) is not list and not isinstance(default_value, FrozenBsonArray):
            raise ValueError(
                f"Expected ordered list default for {data_type.value} "
                f"(unordered Python sets/tuples are rejected for deterministic BSON order), "
                f"got {type(default_value).__name__}."
            )
        return _validate_and_copy_nested_value(
            default_value,
            container_depth=0,
            active_ancestors=set(),
            freeze=freeze,
        )

    if data_type == DataType.MAP:
        if type(default_value) is not dict and not isinstance(default_value, FrozenBsonMap):
            raise ValueError(
                f"Expected dict default for Map, got {type(default_value).__name__}."
            )
        return _validate_and_copy_nested_value(
            default_value,
            container_depth=0,
            active_ancestors=set(),
            freeze=freeze,
        )

    raise ValueError(f"Unsupported data type for ADD ATTR: {data_type!r}")


def _resolve_implicit_default(
    data_type: DataType | None,
    *,
    freeze: bool = False,
) -> Any:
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
        return FrozenBsonArray(()) if freeze else []
    if data_type == DataType.MAP:
        return FrozenBsonMap(()) if freeze else {}
    if data_type == DataType.IDENTIFIER:
        raise ValueError(
            "Implicit default for Identifier (Orion ObjectId()) is non-deterministic "
            "and excluded from deterministic Phase 2.2 workloads unless an explicit "
            "bson.ObjectId is supplied."
        )
    if data_type == DataType.TIMESTAMP:
        raise ValueError(
            "Implicit default for Timestamp is excluded from scope "
            "(only explicit None (null) is permitted for ADD ATTR Timestamp)."
        )
    raise ValueError(f"Unsupported data type: {data_type!r}")

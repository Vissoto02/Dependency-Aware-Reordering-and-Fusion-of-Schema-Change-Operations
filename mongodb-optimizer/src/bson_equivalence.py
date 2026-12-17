"""Recursive BSON equivalence oracle for Phase 3.1/3.1R correctness verification.

Enforces exact recursive BSON type tags, scalar payloads, array ordering, and
embedded-document key order while excluding ONLY outer root-level document key
serialization order (Document 10 Section 3.3).

Authoritative raw BSON wire guarantees vs decoded Python dictionary limits:
1. When documents are read from MongoDB via ``read_collection_documents`` (which
   inspects ``RawBSONDocument.raw`` bytes directly without lossy PyMongo decoding)
   or passed as ``RawBSONDocument`` instances:
   - Recursive duplicate BSON keys are rejected before comparison.
   - Excluded BSON wire type tags (e.g., ``0x06`` Undefined, ``0x0e`` Symbol,
     Regex, DBPointer, JavaScript, MaxKey, MinKey) are rejected before lossy
     decoding into Python ``None`` or ``str``.
   - Embedded documents matching ``{"$ref": ..., "$id": ...}`` remain ordered
     ``dict`` values rather than losing key order through ``bson.DBRef`` coercion.
2. When a caller passes ordinary pre-decoded Python ``dict`` objects directly to
   ``compare_bson_values``, ``compare_collections``, or ``compare_final_states``,
   duplicate keys or excluded BSON wire types already collapsed by an external
   decoder cannot be retroactively reconstructed from the Python objects alone.
   Document-only two-state comparison without ``initial_docs_by_coll`` and paired
   ``LogicalSchema`` inputs is weaker than complete migration verification.
"""

from __future__ import annotations

import math
import struct
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Mapping, Sequence

from bson import BSON, Binary, Decimal128, Int64, ObjectId, Timestamp
from bson.codec_options import CodecOptions
from bson.datetime_ms import DatetimeMS
from bson.raw_bson import RawBSONDocument
from bson.son import SON
from pymongo.database import Database

from .schema import LogicalSchema
from .types import INT32_MAX, INT32_MIN, INT64_MAX, INT64_MIN, validate_utf8_str

_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
_ONE_MS = timedelta(milliseconds=1)
_MIN_DATETIME_MS = int((datetime.min.replace(tzinfo=timezone.utc) - _EPOCH_UTC) // _ONE_MS)
_MAX_DATETIME_MS = int((datetime.max.replace(tzinfo=timezone.utc) - _EPOCH_UTC) // _ONE_MS)
_MAX_BSON_WIRE_DEPTH = 100


class BsonOracleError(ValueError):
    """Raised when documents or IDs fall outside the admissible BSON oracle domain."""


@dataclass(frozen=True)
class EquivalenceMismatch:
    """Structured mismatch diagnostic produced by recursive BSON comparison."""

    path: str
    reason: str
    left_repr: str
    right_repr: str


@dataclass(frozen=True)
class EquivalenceReport:
    """Structured outcome of comparing two final states (optionally + initial state)."""

    equivalent: bool
    mismatches: tuple[EquivalenceMismatch, ...]
    collections_checked: int
    documents_checked: int
    initial_state_verified: bool = False
    schemas_verified: bool = False
    complete_migration_verified: bool = False

    def format_summary(self, max_items: int = 10) -> str:
        if self.equivalent:
            return (
                f"Equivalent ({self.collections_checked} collection(s), "
                f"{self.documents_checked} document(s), "
                f"complete_migration_verified={self.complete_migration_verified})."
            )
        lines = [
            f"Found {len(self.mismatches)} mismatch(es) across "
            f"{self.collections_checked} collection(s), {self.documents_checked} doc(s):"
        ]
        for mm in self.mismatches[:max_items]:
            lines.append(
                f"  - [{mm.reason}] {mm.path}: left={mm.left_repr} vs right={mm.right_repr}"
            )
        if len(self.mismatches) > max_items:
            lines.append(f"  ... ({len(self.mismatches) - max_items} more)")
        return "\n".join(lines)


def _decode_raw_bson_container(
    raw_bytes: bytes,
    *,
    path: str,
    is_array: bool,
    check_duplicate_keys: bool,
    depth: int,
) -> dict[str, Any] | list[Any]:
    """Bounds-checked raw BSON scanner & type-preserving decoder for V_adm."""
    if depth > _MAX_BSON_WIRE_DEPTH:
        raise BsonOracleError(
            f"Raw BSON nesting depth exceeds maximum of {_MAX_BSON_WIRE_DEPTH} at {path}"
        )
    if len(raw_bytes) < 5:
        raise BsonOracleError(f"Invalid BSON payload length at {path}: {len(raw_bytes)}")
    doc_len = struct.unpack_from("<i", raw_bytes, 0)[0]
    if doc_len != len(raw_bytes) or raw_bytes[-1] != 0:
        raise BsonOracleError(
            f"Malformed BSON document header/terminator at {path}: "
            f"declared={doc_len}, actual={len(raw_bytes)}"
        )

    pos = 4
    limit = doc_len - 1
    seen_keys: set[str] = set()
    entries: list[tuple[str, Any]] = []

    while pos < limit:
        btype = raw_bytes[pos]
        pos += 1
        try:
            nul = raw_bytes.index(b"\x00", pos, limit)
        except ValueError as exc:
            raise BsonOracleError(f"Unterminated BSON key C-string at {path}") from exc
        raw_key = raw_bytes[pos:nul]
        pos = nul + 1
        try:
            key = raw_key.decode("utf-8", errors="strict")
        except UnicodeDecodeError as exc:
            raise BsonOracleError(f"Invalid UTF-8 BSON key at {path}: {exc}") from exc
        if check_duplicate_keys and key in seen_keys:
            raise BsonOracleError(
                f"Duplicate BSON key {key!r} detected at {path}."
            )
        seen_keys.add(key)

        child_path = f"{path}[{key}]" if is_array else f"{path}.{key}"
        if is_array:
            expected_key = str(len(entries))
            if key != expected_key:
                raise BsonOracleError(
                    f"Non-sequential BSON array key {key!r} (expected {expected_key!r}) at {path}."
                )

        if btype == 0x01:  # Double
            if pos + 8 > limit:
                raise BsonOracleError(f"Truncated BSON double at {child_path}")
            val_dbl = struct.unpack_from("<d", raw_bytes, pos)[0]
            if not math.isfinite(val_dbl):
                raise BsonOracleError(
                    f"Non-finite float outside admitted domain at {child_path}: {val_dbl!r}"
                )
            val: Any = val_dbl
            pos += 8
        elif btype == 0x02:  # UTF-8 String
            if pos + 4 > limit:
                raise BsonOracleError(f"Truncated BSON string header at {child_path}")
            slen = struct.unpack_from("<i", raw_bytes, pos)[0]
            if slen < 1 or pos + 4 + slen > limit:
                raise BsonOracleError(f"Invalid BSON string length at {child_path}")
            if raw_bytes[pos + 4 + slen - 1] != 0:
                raise BsonOracleError(f"Unterminated BSON string at {child_path}")
            try:
                val = raw_bytes[pos + 4 : pos + 4 + slen - 1].decode(
                    "utf-8", errors="strict"
                )
            except UnicodeDecodeError as exc:
                raise BsonOracleError(
                    f"Invalid UTF-8 string bytes at {child_path}: {exc}"
                ) from exc
            pos += 4 + slen
        elif btype in (0x03, 0x04):  # Embedded document or Array (no DBRef rewriting)
            if pos + 4 > limit:
                raise BsonOracleError(f"Truncated nested BSON header at {child_path}")
            sub_len = struct.unpack_from("<i", raw_bytes, pos)[0]
            if sub_len < 5 or pos + sub_len > limit:
                raise BsonOracleError(f"Invalid nested BSON length at {child_path}")
            val = _decode_raw_bson_container(
                raw_bytes[pos : pos + sub_len],
                path=child_path,
                is_array=(btype == 0x04),
                check_duplicate_keys=check_duplicate_keys,
                depth=depth + 1,
            )
            pos += sub_len
        elif btype == 0x05:  # Binary
            if pos + 5 > limit:
                raise BsonOracleError(f"Truncated BSON binary header at {child_path}")
            blen = struct.unpack_from("<i", raw_bytes, pos)[0]
            if blen < 0 or pos + 5 + blen > limit:
                raise BsonOracleError(f"Invalid BSON binary length at {child_path}")
            subtype = raw_bytes[pos + 4]
            payload_start = pos + 5
            payload_end = pos + 5 + blen
            if subtype == 2:
                if blen < 4:
                    raise BsonOracleError(
                        f"Truncated BSON binary subtype 2 inner length at {child_path}: "
                        f"outer length {blen} < 4"
                    )
                inner_len = struct.unpack_from("<i", raw_bytes, payload_start)[0]
                if inner_len < 0 or inner_len != blen - 4:
                    raise BsonOracleError(
                        f"Invalid BSON binary subtype 2 inner length at {child_path}: "
                        f"inner={inner_len}, outer={blen}"
                    )
                payload = raw_bytes[payload_start + 4 : payload_end]
                val = Binary(payload, 2)
            else:
                payload = raw_bytes[payload_start:payload_end]
                val = payload if subtype == 0 else Binary(payload, subtype)
            pos = payload_end
        elif btype == 0x07:  # ObjectId
            if pos + 12 > limit:
                raise BsonOracleError(f"Truncated BSON ObjectId at {child_path}")
            val = ObjectId(raw_bytes[pos : pos + 12])
            pos += 12
        elif btype == 0x08:  # Boolean
            if pos + 1 > limit:
                raise BsonOracleError(f"Truncated BSON bool at {child_path}")
            bflag = raw_bytes[pos]
            if bflag not in (0, 1):
                raise BsonOracleError(
                    f"Invalid BSON boolean byte 0x{bflag:02x} at {child_path}"
                )
            val = bflag == 1
            pos += 1
        elif btype == 0x09:  # UTC datetime (full signed 64-bit BSON ms range)
            if pos + 8 > limit:
                raise BsonOracleError(f"Truncated BSON datetime at {child_path}")
            ms = struct.unpack_from("<q", raw_bytes, pos)[0]
            if _MIN_DATETIME_MS <= ms <= _MAX_DATETIME_MS:
                val = _EPOCH_UTC + timedelta(milliseconds=ms)
            else:
                val = DatetimeMS(ms)
            pos += 8
        elif btype == 0x0A:  # Null
            val = None
        elif btype == 0x10:  # Int32
            if pos + 4 > limit:
                raise BsonOracleError(f"Truncated BSON int32 at {child_path}")
            val = struct.unpack_from("<i", raw_bytes, pos)[0]
            pos += 4
        elif btype == 0x11:  # Timestamp (BSON wire order: uint32 inc, uint32 time)
            if pos + 8 > limit:
                raise BsonOracleError(f"Truncated BSON Timestamp at {child_path}")
            inc, ts_time = struct.unpack_from("<II", raw_bytes, pos)
            val = Timestamp(ts_time, inc)
            pos += 8
        elif btype == 0x12:  # Int64
            if pos + 8 > limit:
                raise BsonOracleError(f"Truncated BSON int64 at {child_path}")
            val = Int64(struct.unpack_from("<q", raw_bytes, pos)[0])
            pos += 8
        elif btype == 0x13:  # Decimal128
            if pos + 16 > limit:
                raise BsonOracleError(f"Truncated BSON Decimal128 at {child_path}")
            val = Decimal128.from_bid(raw_bytes[pos : pos + 16])
            pos += 16
        else:
            # Includes excluded BSON wire types: 0x06 Undefined, 0x0B Regex,
            # 0x0C DBPointer, 0x0D JSCode, 0x0E Symbol, 0x0F CodeWScope,
            # 0x7F MaxKey, 0xFF MinKey.
            raise BsonOracleError(
                f"Excluded or unsupported raw BSON wire type 0x{btype:02x} at {child_path}"
            )

        entries.append((key, val))

    if pos != limit:
        raise BsonOracleError(
            f"Corrupt raw BSON framing at {path}: ended at {pos} != {limit}"
        )

    if is_array:
        return [v for _, v in entries]
    return {k: v for k, v in entries}


def decode_raw_bson_document(
    raw_bytes: bytes | bytearray | memoryview,
    *,
    path: str = "<root>",
    check_duplicate_keys: bool = True,
) -> dict[str, Any]:
    """Scan and decode a top-level raw BSON document preserving all admitted types.

    Rejects duplicate keys, excluded wire types (such as 0x06 Undefined and
    0x0e Symbol), and preserves ``{"$ref": ..., "$id": ...}`` embedded documents as
    ordered ``dict`` values rather than lossy ``bson.DBRef`` objects.
    """
    if isinstance(raw_bytes, (memoryview, bytearray)):
        raw_bytes = bytes(raw_bytes)
    result = _decode_raw_bson_container(
        raw_bytes,
        path=path,
        is_array=False,
        check_duplicate_keys=check_duplicate_keys,
        depth=0,
    )
    assert isinstance(result, dict)
    return result


def scan_raw_bson_no_duplicate_keys(
    raw_bytes: bytes,
    *,
    path: str = "<root>",
) -> None:
    """Validate raw wire BSON framing, admitted wire type tags, and unique field keys."""
    decode_raw_bson_document(raw_bytes, path=path, check_duplicate_keys=True)


def _datetime_to_utc_ms(dt: datetime | DatetimeMS) -> int:
    """Convert naive-UTC datetime, tz-aware datetime, or DatetimeMS to integer UTC ms."""
    if type(dt) is DatetimeMS:
        ms = int(dt)
        if not (INT64_MIN <= ms <= INT64_MAX):
            raise BsonOracleError(f"DatetimeMS out of signed Int64 ms range: {ms}")
        return ms
    aware = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return int((aware - _EPOCH_UTC) // _ONE_MS)


def _format_datetime_repr(dt: datetime | DatetimeMS, utc_ms: int) -> str:
    if type(dt) is DatetimeMS:
        return f"DatetimeMS({utc_ms}) (utc_ms={utc_ms})"
    return f"{dt.isoformat()} (utc_ms={utc_ms})"


def bson_type_tag(value: Any, *, path: str = "value") -> str:
    """Classify a decoded Python/BSON object strictly into its exact BSON type tag."""
    if value is None:
        return "null"
    if type(value) is bool:
        return "bool"
    if type(value) is Int64:
        iv = int(value)
        if not (INT64_MIN <= iv <= INT64_MAX):
            raise BsonOracleError(f"Int64 out of range at {path}: {iv}")
        return "int64"
    if type(value) is int:
        if INT32_MIN <= value <= INT32_MAX:
            return "int32"
        if INT64_MIN <= value <= INT64_MAX:
            return "int64"
        raise BsonOracleError(f"Integer out of signed BSON int64 range at {path}: {value}")
    if type(value) is float:
        if not math.isfinite(value):
            raise BsonOracleError(f"Non-finite float outside admitted domain at {path}: {value!r}")
        return "double"
    if type(value) is str:
        try:
            validate_utf8_str(value, label=path, forbid_nul=False)
        except ValueError as exc:
            raise BsonOracleError(str(exc)) from exc
        return "string"
    if type(value) is ObjectId:
        return "objectId"
    if isinstance(value, Binary):
        return "binary"
    if type(value) is bytes:
        return "binary"
    if isinstance(value, Decimal128):
        return "decimal128"
    if isinstance(value, Timestamp):
        return "timestamp"
    if type(value) is datetime:
        return "datetime"
    if type(value) is DatetimeMS:
        ms = int(value)
        if not (INT64_MIN <= ms <= INT64_MAX):
            raise BsonOracleError(f"DatetimeMS out of range at {path}: {ms}")
        return "datetime"
    if type(value) is list:
        return "array"
    if type(value) in (dict, SON):
        return "object"
    raise BsonOracleError(
        f"Unsupported BSON value type {type(value).__name__!r} at {path}."
    )


def _binary_payload(value: Binary | bytes) -> tuple[int, bytes]:
    if isinstance(value, Binary):
        return (value.subtype, bytes(value))
    return (0, value)


def validate_valid_id(id_value: Any, *, path: str = "_id") -> None:
    """Ensure _id belongs to valid non-array MongoDB _id types in V_adm."""
    tag = bson_type_tag(id_value, path=path)
    if tag == "array":
        raise BsonOracleError(
            f"BSON array is not a valid MongoDB _id identifier at {path}."
        )
    if tag == "object":
        for k, v in id_value.items():
            try:
                validate_utf8_str(k, label=f"{path}.{k!r}", forbid_nul=True)
            except ValueError as exc:
                raise BsonOracleError(str(exc)) from exc
            bson_type_tag(v, path=f"{path}.{k}")
            if type(v) in (dict, SON):
                validate_valid_id_child(v, path=f"{path}.{k}")
            elif type(v) is list:
                _validate_admissible_container(v, path=f"{path}.{k}")


def validate_valid_id_child(doc: dict[str, Any], *, path: str) -> None:
    for k, v in doc.items():
        try:
            validate_utf8_str(k, label=f"{path}.{k!r}", forbid_nul=True)
        except ValueError as exc:
            raise BsonOracleError(str(exc)) from exc
        _validate_admissible_container(v, path=f"{path}.{k}")


def _validate_admissible_container(value: Any, *, path: str) -> None:
    tag = bson_type_tag(value, path=path)
    if tag == "array":
        for idx, item in enumerate(value):
            _validate_admissible_container(item, path=f"{path}[{idx}]")
    elif tag == "object":
        for k, v in value.items():
            try:
                validate_utf8_str(k, label=f"{path}.{k!r}", forbid_nul=True)
            except ValueError as exc:
                raise BsonOracleError(str(exc)) from exc
            _validate_admissible_container(v, path=f"{path}.{k}")


def canonical_id_key(id_value: Any, *, path: str = "_id") -> bytes:
    """Compute a deterministic hashable byte key preserving exact _id type and embedded order.

    Enables safe 1-to-1 document alignment even when _id is an unhashable embedded document,
    without using Python dict indexing on raw _id objects or Python == comparisons.
    """
    validate_valid_id(id_value, path=path)
    return bytes(BSON.encode({"_id": id_value}))


def _coerce_doc_or_raw(doc: Any, *, path: str) -> Any:
    if isinstance(doc, RawBSONDocument):
        return decode_raw_bson_document(doc.raw, path=path, check_duplicate_keys=True)
    return doc


def compare_bson_values(
    left: Any,
    right: Any,
    *,
    path: str = "value",
    embedded: bool = True,
) -> list[EquivalenceMismatch]:
    """Compare two BSON values recursively with exact type, signed-zero, and key-order rules.

    Accepts ``RawBSONDocument`` instances at root or nested objects and decodes them
    authoritatively without lossy PyMongo ``DBRef`` or Undefined/Symbol coercion.
    When pre-decoded Python ``dict`` objects are supplied directly, any duplicate
    keys or excluded wire tags already discarded by an external decoder cannot be
    retroactively detected.

    Args:
        embedded: When False (root outer document depth 0), top-level key order is
            ignored while key presence, missing-vs-null, values, arrays, and nested
            embedded-document key orders are strictly checked. When True (depth >= 1),
            embedded document key insertion order is strictly enforced.
    """
    left = _coerce_doc_or_raw(left, path=f"{path}[left]")
    right = _coerce_doc_or_raw(right, path=f"{path}[right]")
    left_tag = bson_type_tag(left, path=path)
    right_tag = bson_type_tag(right, path=path)
    if left_tag != right_tag:
        return [
            EquivalenceMismatch(
                path=path,
                reason="scalar_type_mismatch"
                if left_tag not in ("array", "object") or right_tag not in ("array", "object")
                else "bson_type_mismatch",
                left_repr=f"{left_tag}({left!r})",
                right_repr=f"{right_tag}({right!r})",
            )
        ]

    if left_tag in ("null", "bool", "int32", "int64", "string", "objectId"):
        if left != right:
            return [
                EquivalenceMismatch(
                    path=path,
                    reason="scalar_payload_mismatch",
                    left_repr=repr(left),
                    right_repr=repr(right),
                )
            ]
        return []

    if left_tag == "double":
        if left != right:
            return [
                EquivalenceMismatch(
                    path=path,
                    reason="scalar_payload_mismatch",
                    left_repr=repr(left),
                    right_repr=repr(right),
                )
            ]
        if math.copysign(1.0, left) != math.copysign(1.0, right):
            return [
                EquivalenceMismatch(
                    path=path,
                    reason="signed_zero_mismatch",
                    left_repr=f"{left!r} (sign={math.copysign(1.0, left):+.0f})",
                    right_repr=f"{right!r} (sign={math.copysign(1.0, right):+.0f})",
                )
            ]
        return []

    if left_tag == "decimal128":
        if left.bid != right.bid:
            return [
                EquivalenceMismatch(
                    path=path,
                    reason="scalar_payload_mismatch",
                    left_repr=f"Decimal128({left!s}, bid={left.bid.hex()})",
                    right_repr=f"Decimal128({right!s}, bid={right.bid.hex()})",
                )
            ]
        return []

    if left_tag == "binary":
        lp = _binary_payload(left)
        rp = _binary_payload(right)
        if lp != rp:
            return [
                EquivalenceMismatch(
                    path=path,
                    reason="binary_subtype_or_payload_mismatch",
                    left_repr=f"Binary(subtype={lp[0]}, len={len(lp[1])}, bytes={lp[1]!r})",
                    right_repr=f"Binary(subtype={rp[0]}, len={len(rp[1])}, bytes={rp[1]!r})",
                )
            ]
        return []

    if left_tag == "timestamp":
        if (left.time, left.inc) != (right.time, right.inc):
            return [
                EquivalenceMismatch(
                    path=path,
                    reason="timestamp_component_mismatch",
                    left_repr=f"Timestamp({left.time}, {left.inc})",
                    right_repr=f"Timestamp({right.time}, {right.inc})",
                )
            ]
        return []

    if left_tag == "datetime":
        lm = _datetime_to_utc_ms(left)
        rm = _datetime_to_utc_ms(right)
        if lm != rm:
            return [
                EquivalenceMismatch(
                    path=path,
                    reason="datetime_ms_mismatch",
                    left_repr=_format_datetime_repr(left, lm),
                    right_repr=_format_datetime_repr(right, rm),
                )
            ]
        return []

    if left_tag == "array":
        if len(left) != len(right):
            return [
                EquivalenceMismatch(
                    path=path,
                    reason="array_length_mismatch",
                    left_repr=f"len={len(left)} {left!r}",
                    right_repr=f"len={len(right)} {right!r}",
                )
            ]
        mismatches: list[EquivalenceMismatch] = []
        for idx, (li, ri) in enumerate(zip(left, right)):
            mismatches.extend(
                compare_bson_values(li, ri, path=f"{path}[{idx}]", embedded=True)
            )
        return mismatches

    # tag == "object"
    for k in left:
        try:
            validate_utf8_str(k, label=f"{path}.{k!r}", forbid_nul=True)
        except ValueError as exc:
            raise BsonOracleError(str(exc)) from exc
    for k in right:
        try:
            validate_utf8_str(k, label=f"{path}.{k!r}", forbid_nul=True)
        except ValueError as exc:
            raise BsonOracleError(str(exc)) from exc

    left_keys = list(left.keys())
    right_keys = list(right.keys())
    if set(left_keys) != set(right_keys):
        only_left = sorted(set(left_keys) - set(right_keys))
        only_right = sorted(set(right_keys) - set(left_keys))
        null_vs_missing = any(left[k] is None for k in only_left) or any(
            right[k] is None for k in only_right
        )
        return [
            EquivalenceMismatch(
                path=path,
                reason="missing_vs_null_mismatch"
                if null_vs_missing
                else ("top_level_key_set_mismatch" if not embedded else "embedded_key_set_mismatch"),
                left_repr=repr(left_keys),
                right_repr=repr(right_keys),
            )
        ]

    if embedded and left_keys != right_keys:
        return [
            EquivalenceMismatch(
                path=f"{path}.<key_order>",
                reason="embedded_key_order_mismatch",
                left_repr=repr(left_keys),
                right_repr=repr(right_keys),
            )
        ]

    mismatches = []
    # For top-level documents, sort iteration deterministically; for embedded docs, preserve key order
    iter_keys = left_keys if embedded else sorted(left_keys)
    for k in iter_keys:
        # _id at root compares as an embedded value if dict (embedded key order preserved)
        mismatches.extend(
            compare_bson_values(
                left[k],
                right[k],
                path=f"{path}.{k}",
                embedded=True,
            )
        )
    return mismatches


def _index_collection_by_id(
    docs: Sequence[dict[str, Any] | RawBSONDocument],
    *,
    collection_name: str,
    side_label: str,
) -> dict[bytes, tuple[dict[str, Any], str]]:
    """Index documents cleanly by canonical hashable BSON _id byte keys."""
    indexed: dict[bytes, tuple[dict[str, Any], str]] = {}
    for pos, raw_doc in enumerate(docs):
        doc_path = f"{collection_name}.{side_label}_doc[{pos}]"
        doc = _coerce_doc_or_raw(raw_doc, path=doc_path)
        if not isinstance(doc, Mapping):
            raise BsonOracleError(
                f"{side_label} document[{pos}] in {collection_name!r} must be a document mapping."
            )
        if "_id" not in doc:
            raise BsonOracleError(
                f"{side_label} document[{pos}] in {collection_name!r} is missing '_id'."
            )
        key = canonical_id_key(doc["_id"], path=f"{collection_name}.doc[{pos}]._id")
        id_label = f"{bson_type_tag(doc['_id'])}({doc['_id']!r})"
        if key in indexed:
            raise BsonOracleError(
                f"Duplicate document _id {id_label} in {side_label} collection {collection_name!r}."
            )
        indexed[key] = (dict(doc), id_label)
    return indexed


def compare_collections(
    left_docs: Sequence[dict[str, Any] | RawBSONDocument],
    right_docs: Sequence[dict[str, Any] | RawBSONDocument],
    *,
    collection_name: str,
    initial_docs: Sequence[dict[str, Any] | RawBSONDocument] | None = None,
    touched_fields: Iterable[str] | None = None,
) -> list[EquivalenceMismatch]:
    """Compare two concrete snapshots of one MongoDB collection under recursive BSON rules.

    Note: Calling without ``initial_docs`` (and without logical schema verification)
    performs an explicitly weaker two-state document comparison only, which cannot
    detect symmetric corruption across both final states on untouched fields.
    When ``initial_docs`` is supplied, an omitted/``None`` ``touched_fields`` argument
    is treated strictly as an empty touched-field set (all physical fields except
    ``_id`` are verified unchanged against ``initial_docs``).
    """
    mismatches: list[EquivalenceMismatch] = []

    if len(left_docs) != len(right_docs):
        mismatches.append(
            EquivalenceMismatch(
                path=f"{collection_name}.<count>",
                reason="document_count_mismatch",
                left_repr=str(len(left_docs)),
                right_repr=str(len(right_docs)),
            )
        )

    left_map = _index_collection_by_id(
        left_docs, collection_name=collection_name, side_label="left"
    )
    right_map = _index_collection_by_id(
        right_docs, collection_name=collection_name, side_label="right"
    )

    left_only_keys = [k for k in left_map if k not in right_map]
    right_only_keys = [k for k in right_map if k not in left_map]
    if left_only_keys or right_only_keys:
        mismatches.append(
            EquivalenceMismatch(
                path=f"{collection_name}.<_ids>",
                reason="document_id_mismatch",
                left_repr=repr([left_map[k][1] for k in left_only_keys]),
                right_repr=repr([right_map[k][1] for k in right_only_keys]),
            )
        )

    common_keys = [k for k in left_map if k in right_map]
    for id_key in common_keys:
        ldoc, id_label = left_map[id_key]
        rdoc, _ = right_map[id_key]
        mismatches.extend(
            compare_bson_values(
                ldoc,
                rdoc,
                path=f"{collection_name}.doc[_id={id_label}]",
                embedded=False,
            )
        )

    # Independent check against initial physical state for untouched physical fields.
    # Never silently skip when initial_docs is provided: absent touched_fields == empty set.
    if initial_docs is not None:
        effective_touched = (
            frozenset() if touched_fields is None else frozenset(touched_fields)
        )
        protected_exclude = effective_touched | {"_id"}
        init_map = _index_collection_by_id(
            initial_docs, collection_name=collection_name, side_label="initial"
        )
        if len(init_map) != len(left_map) or len(init_map) != len(right_map):
            mismatches.append(
                EquivalenceMismatch(
                    path=f"{collection_name}.<initial_count>",
                    reason="initial_vs_final_count_mismatch",
                    left_repr=f"initial={len(init_map)}, left={len(left_map)}",
                    right_repr=f"right={len(right_map)}",
                )
            )
        if set(init_map.keys()) != set(left_map.keys()) or set(init_map.keys()) != set(
            right_map.keys()
        ):
            init_missing_left = [
                init_map[k][1] for k in init_map if k not in left_map
            ]
            init_missing_right = [
                init_map[k][1] for k in init_map if k not in right_map
            ]
            unexpected_left = [left_map[k][1] for k in left_map if k not in init_map]
            unexpected_right = [right_map[k][1] for k in right_map if k not in init_map]
            mismatches.append(
                EquivalenceMismatch(
                    path=f"{collection_name}.<initial_ids>",
                    reason="initial_vs_final_id_mismatch",
                    left_repr=(
                        f"missing_from_left={init_missing_left!r}, "
                        f"unexpected_left={unexpected_left!r}"
                    ),
                    right_repr=(
                        f"missing_from_right={init_missing_right!r}, "
                        f"unexpected_right={unexpected_right!r}"
                    ),
                )
            )
        else:
            for id_key, (idoc, id_label) in init_map.items():
                ldoc, _ = left_map[id_key]
                rdoc, _ = right_map[id_key]
                init_untouched = {k for k in idoc if k not in protected_exclude}
                left_untouched = {k for k in ldoc if k not in protected_exclude}
                right_untouched = {k for k in rdoc if k not in protected_exclude}
                all_untouched = sorted(
                    init_untouched | left_untouched | right_untouched
                )
                for field_key in all_untouched:
                    fpath = f"{collection_name}.doc[_id={id_label}].{field_key}"
                    if (
                        field_key not in idoc
                        or field_key not in ldoc
                        or field_key not in rdoc
                    ):
                        mismatches.append(
                            EquivalenceMismatch(
                                path=fpath,
                                reason="untouched_field_mutated",
                                left_repr=(
                                    f"init={'present' if field_key in idoc else 'missing'}, "
                                    f"left={'present' if field_key in ldoc else 'missing'}"
                                ),
                                right_repr=(
                                    f"right={'present' if field_key in rdoc else 'missing'}"
                                ),
                            )
                        )
                        continue
                    mm_init_left = compare_bson_values(
                        idoc[field_key],
                        ldoc[field_key],
                        path=f"{fpath}[init_vs_left]",
                        embedded=True,
                    )
                    mm_init_right = compare_bson_values(
                        idoc[field_key],
                        rdoc[field_key],
                        path=f"{fpath}[init_vs_right]",
                        embedded=True,
                    )
                    for mm in mm_init_left + mm_init_right:
                        mismatches.append(
                            EquivalenceMismatch(
                                path=mm.path,
                                reason=f"untouched_field_mutated ({mm.reason})",
                                left_repr=mm.left_repr,
                                right_repr=mm.right_repr,
                            )
                        )

    return mismatches


def compare_logical_schemas(
    left: LogicalSchema,
    right: LogicalSchema,
    *,
    target_collections: Iterable[str] | None = None,
) -> list[EquivalenceMismatch]:
    """Compare final LogicalSchema states across materialized target collections."""
    mismatches: list[EquivalenceMismatch] = []
    if target_collections is not None:
        targets = sorted(set(target_collections))
        common_targets: list[str] = []
        for cname in targets:
            in_left = cname in left.collections
            in_right = cname in right.collections
            if not in_left or not in_right:
                mismatches.append(
                    EquivalenceMismatch(
                        path=f"schema.{cname}",
                        reason="missing_target_schema_collection",
                        left_repr=repr(in_left),
                        right_repr=repr(in_right),
                    )
                )
            else:
                common_targets.append(cname)
        left_names = common_targets
    else:
        left_names = sorted(left.collections.keys())
        right_names = sorted(right.collections.keys())
        if left_names != right_names:
            mismatches.append(
                EquivalenceMismatch(
                    path="schema.<collections>",
                    reason="logical_schema_mismatch",
                    left_repr=repr(left_names),
                    right_repr=repr(right_names),
                )
            )
            return mismatches

    for cname in left_names:
        lfields = left.collections[cname].fields
        rfields = right.collections[cname].fields
        lkeys = sorted(lfields.keys())
        rkeys = sorted(rfields.keys())
        if lkeys != rkeys:
            mismatches.append(
                EquivalenceMismatch(
                    path=f"schema.{cname}.<fields>",
                    reason="logical_schema_mismatch",
                    left_repr=repr(lkeys),
                    right_repr=repr(rkeys),
                )
            )
            continue
        for fname in lkeys:
            lt = lfields[fname].data_type
            rt = rfields[fname].data_type
            if lt is not rt:
                mismatches.append(
                    EquivalenceMismatch(
                        path=f"schema.{cname}.{fname}",
                        reason="logical_schema_mismatch",
                        left_repr=repr(lt.value if lt else None),
                        right_repr=repr(rt.value if rt else None),
                    )
                )
    return mismatches


def compare_final_states(
    *,
    left_docs_by_coll: dict[str, Sequence[dict[str, Any] | RawBSONDocument]],
    right_docs_by_coll: dict[str, Sequence[dict[str, Any] | RawBSONDocument]],
    left_schema: LogicalSchema | None = None,
    right_schema: LogicalSchema | None = None,
    initial_docs_by_coll: dict[str, Sequence[dict[str, Any] | RawBSONDocument]]
    | None = None,
    touched_fields_by_coll: dict[str, Iterable[str]] | None = None,
    target_collections: Iterable[str] | None = None,
    require_complete_verification: bool = False,
) -> EquivalenceReport:
    """Compare database document states and (when provided) paired logical schemas.

    When ``require_complete_verification=False`` and either ``initial_docs_by_coll``
    or paired schemas are omitted, reports only the weaker document-only/partial
    checks (`complete_migration_verified=False`). Supplying only ONE of
    ``left_schema`` or ``right_schema`` always fails equivalence cleanly.
    """
    mismatches: list[EquivalenceMismatch] = []
    materialized_targets: tuple[str, ...] | None = (
        tuple(dict.fromkeys(target_collections))
        if target_collections is not None
        else None
    )

    left_colls = sorted(left_docs_by_coll.keys())
    right_colls = sorted(right_docs_by_coll.keys())
    if left_colls != right_colls:
        mismatches.append(
            EquivalenceMismatch(
                path="<collections>",
                reason="collection_set_mismatch",
                left_repr=repr(left_colls),
                right_repr=repr(right_colls),
            )
        )

    if initial_docs_by_coll is not None:
        init_colls = sorted(initial_docs_by_coll.keys())
        if left_colls != init_colls or right_colls != init_colls:
            mismatches.append(
                EquivalenceMismatch(
                    path="<initial_collections>",
                    reason="initial_vs_final_collection_set_mismatch",
                    left_repr=f"init={init_colls!r}, left={left_colls!r}",
                    right_repr=f"right={right_colls!r}",
                )
            )
        if touched_fields_by_coll is not None:
            for extra_tk in sorted(set(touched_fields_by_coll.keys()) - set(init_colls)):
                mismatches.append(
                    EquivalenceMismatch(
                        path=f"touched_fields.{extra_tk}",
                        reason="unknown_touched_collection",
                        left_repr=repr(init_colls),
                        right_repr=repr(extra_tk),
                    )
                )
    elif require_complete_verification:
        mismatches.append(
            EquivalenceMismatch(
                path="<initial_state>",
                reason="missing_initial_state",
                left_repr="None",
                right_repr="required",
            )
        )

    common_colls = [c for c in left_colls if c in right_docs_by_coll]
    total_docs = 0
    for cname in common_colls:
        ldocs = left_docs_by_coll[cname]
        rdocs = right_docs_by_coll[cname]
        total_docs += max(len(ldocs), len(rdocs))
        init_docs = (
            initial_docs_by_coll.get(cname)
            if initial_docs_by_coll is not None
            else None
        )
        # Never skip untouched checks when initial_docs_by_coll exists: absent -> empty set
        touched = (
            touched_fields_by_coll.get(cname, ())
            if touched_fields_by_coll is not None
            else ()
        )
        mismatches.extend(
            compare_collections(
                ldocs,
                rdocs,
                collection_name=cname,
                initial_docs=init_docs,
                touched_fields=touched,
            )
        )

    schemas_paired = left_schema is not None and right_schema is not None
    init_colls = (
        sorted(initial_docs_by_coll.keys()) if initial_docs_by_coll is not None else None
    )
    target_colls = (
        sorted(set(materialized_targets)) if materialized_targets is not None else None
    )
    left_schema_colls = (
        sorted(left_schema.collections.keys()) if left_schema is not None else None
    )
    right_schema_colls = (
        sorted(right_schema.collections.keys()) if right_schema is not None else None
    )
    full_schema_mismatches: list[EquivalenceMismatch] = []

    if (left_schema is None) != (right_schema is None):
        mismatches.append(
            EquivalenceMismatch(
                path="schema.<pair>",
                reason="incomplete_logical_schema_pair",
                left_repr="present" if left_schema is not None else "missing",
                right_repr="present" if right_schema is not None else "missing",
            )
        )
    elif schemas_paired:
        assert left_schema is not None and right_schema is not None
        assert left_schema_colls is not None and right_schema_colls is not None
        full_schema_mismatches = compare_logical_schemas(
            left_schema,
            right_schema,
            target_collections=None,
        )
        if require_complete_verification:
            if (
                left_schema_colls != left_colls
                or right_schema_colls != right_colls
                or (
                    init_colls is not None
                    and (
                        left_schema_colls != init_colls
                        or right_schema_colls != init_colls
                    )
                )
            ):
                mismatches.append(
                    EquivalenceMismatch(
                        path="schema.<domain>",
                        reason="schema_vs_document_collection_domain_mismatch",
                        left_repr=f"left_schema={left_schema_colls!r}, right_schema={right_schema_colls!r}",
                        right_repr=f"left_docs={left_colls!r}, right_docs={right_colls!r}, init={init_colls!r}",
                    )
                )
            if target_colls is not None and (
                target_colls != left_colls
                or target_colls != right_colls
                or (init_colls is not None and target_colls != init_colls)
                or target_colls != left_schema_colls
                or target_colls != right_schema_colls
            ):
                mismatches.append(
                    EquivalenceMismatch(
                        path="<target_collections>",
                        reason="target_collection_domain_mismatch",
                        left_repr=repr(target_colls),
                        right_repr=(
                            f"left_docs={left_colls!r}, right_docs={right_colls!r}, "
                            f"init={init_colls!r}, left_schema={left_schema_colls!r}, "
                            f"right_schema={right_schema_colls!r}"
                        ),
                    )
                )
            # Never allow target_collections projection to hide schema mismatches in strict mode.
            mismatches.extend(full_schema_mismatches)
        else:
            mismatches.extend(
                compare_logical_schemas(
                    left_schema,
                    right_schema,
                    target_collections=materialized_targets,
                )
            )
    elif require_complete_verification:
        mismatches.append(
            EquivalenceMismatch(
                path="schema.<pair>",
                reason="missing_logical_schemas",
                left_repr="None",
                right_repr="required",
            )
        )

    if require_complete_verification and not schemas_paired and target_colls is not None:
        if target_colls != left_colls or target_colls != right_colls or (
            init_colls is not None and target_colls != init_colls
        ):
            mismatches.append(
                EquivalenceMismatch(
                    path="<target_collections>",
                    reason="target_collection_domain_mismatch",
                    left_repr=repr(target_colls),
                    right_repr=f"left_docs={left_colls!r}, right_docs={right_colls!r}, init={init_colls!r}",
                )
            )

    complete_domain_verified = (
        len(mismatches) == 0
        and initial_docs_by_coll is not None
        and init_colls is not None
        and schemas_paired
        and left_schema_colls is not None
        and right_schema_colls is not None
        and left_colls == right_colls == init_colls == left_schema_colls == right_schema_colls
        and (target_colls is None or target_colls == left_colls)
        and len(full_schema_mismatches) == 0
    )
    return EquivalenceReport(
        equivalent=(len(mismatches) == 0),
        mismatches=tuple(mismatches),
        collections_checked=len(common_colls),
        documents_checked=total_docs,
        initial_state_verified=(initial_docs_by_coll is not None),
        schemas_verified=schemas_paired,
        complete_migration_verified=complete_domain_verified,
    )


def assert_equivalent_states(
    *,
    left_docs_by_coll: dict[str, Sequence[dict[str, Any] | RawBSONDocument]],
    right_docs_by_coll: dict[str, Sequence[dict[str, Any] | RawBSONDocument]],
    left_schema: LogicalSchema | None = None,
    right_schema: LogicalSchema | None = None,
    initial_docs_by_coll: dict[str, Sequence[dict[str, Any] | RawBSONDocument]]
    | None = None,
    touched_fields_by_coll: dict[str, Iterable[str]] | None = None,
    target_collections: Iterable[str] | None = None,
    require_complete_verification: bool = False,
) -> EquivalenceReport:
    """Assert exact final-state equivalence or raise AssertionError with full diagnostics."""
    report = compare_final_states(
        left_docs_by_coll=left_docs_by_coll,
        right_docs_by_coll=right_docs_by_coll,
        left_schema=left_schema,
        right_schema=right_schema,
        initial_docs_by_coll=initial_docs_by_coll,
        touched_fields_by_coll=touched_fields_by_coll,
        target_collections=target_collections,
        require_complete_verification=require_complete_verification,
    )
    if not report.equivalent:
        raise AssertionError(report.format_summary())
    return report


def compare_complete_migration_states(
    *,
    left_docs_by_coll: dict[str, Sequence[dict[str, Any] | RawBSONDocument]],
    right_docs_by_coll: dict[str, Sequence[dict[str, Any] | RawBSONDocument]],
    left_schema: LogicalSchema,
    right_schema: LogicalSchema,
    initial_docs_by_coll: dict[str, Sequence[dict[str, Any] | RawBSONDocument]],
    touched_fields_by_coll: dict[str, Iterable[str]],
    target_collections: Iterable[str] | None = None,
) -> EquivalenceReport:
    """Strict full migration correctness comparison requiring initial state and schemas."""
    return compare_final_states(
        left_docs_by_coll=left_docs_by_coll,
        right_docs_by_coll=right_docs_by_coll,
        left_schema=left_schema,
        right_schema=right_schema,
        initial_docs_by_coll=initial_docs_by_coll,
        touched_fields_by_coll=touched_fields_by_coll,
        target_collections=target_collections,
        require_complete_verification=True,
    )


def assert_complete_migration_states(
    *,
    left_docs_by_coll: dict[str, Sequence[dict[str, Any] | RawBSONDocument]],
    right_docs_by_coll: dict[str, Sequence[dict[str, Any] | RawBSONDocument]],
    left_schema: LogicalSchema,
    right_schema: LogicalSchema,
    initial_docs_by_coll: dict[str, Sequence[dict[str, Any] | RawBSONDocument]],
    touched_fields_by_coll: dict[str, Iterable[str]],
    target_collections: Iterable[str] | None = None,
) -> EquivalenceReport:
    """Strict full migration assertion requiring initial state and paired schemas."""
    report = compare_complete_migration_states(
        left_docs_by_coll=left_docs_by_coll,
        right_docs_by_coll=right_docs_by_coll,
        left_schema=left_schema,
        right_schema=right_schema,
        initial_docs_by_coll=initial_docs_by_coll,
        touched_fields_by_coll=touched_fields_by_coll,
        target_collections=target_collections,
    )
    if not report.equivalent:
        raise AssertionError(report.format_summary())
    return report


def read_collection_documents(
    db: Database[Any],
    collection_name: str,
    *,
    verify_no_duplicate_keys: bool = True,
) -> list[dict[str, Any]]:
    """Read documents from MongoDB via RawBSONDocument preserving raw wire types.

    Rejects excluded BSON wire type bytes (0x06 Undefined, 0x0e Symbol, etc.)
    and duplicate field keys before constructing plain ordered Python dicts,
    preventing lossy PyMongo ``DBRef`` or Undefined/Symbol type coercion.
    """
    raw_coll = db.get_collection(
        collection_name,
        codec_options=CodecOptions(document_class=RawBSONDocument),
    )
    decoded: list[dict[str, Any]] = []
    for idx, raw_doc in enumerate(raw_coll.find()):
        decoded.append(
            decode_raw_bson_document(
                raw_doc.raw,
                path=f"{collection_name}.raw_doc[{idx}]",
                check_duplicate_keys=verify_no_duplicate_keys,
            )
        )
    return decoded

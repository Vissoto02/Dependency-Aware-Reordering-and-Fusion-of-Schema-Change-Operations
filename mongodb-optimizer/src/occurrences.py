"""Immutable indexed SCO occurrences, typed raw provenance, and resolved execution data."""

from __future__ import annotations

from collections.abc import Sequence as AbcSequence
from dataclasses import dataclass
from functools import wraps
from typing import Any, Sequence

from bson import Binary, Decimal128, Int64, ObjectId, Timestamp
from bson.datetime_ms import DatetimeMS

from .operations import (
    OMITTED,
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from .types import (
    MAX_DEFAULT_DEPTH,
    DataType,
    FrozenBsonArray,
    FrozenBsonMap,
    _FrozenBinary,
    _FrozenDatetimeMS,
    _FrozenDecimal128,
    _FrozenObjectId,
    _FrozenTimestamp,
    frozen_bson_value_equals,
    frozen_bson_value_hash,
    get_cast_bson_type_code,
    resolve_add_default,
    thaw_bson_value,
    unwrap_detached_bson,
    validate_cast_target_type,
    validate_declared_add_type,
    wrap_immutable_bson,
)


def _freeze_raw_snapshot_value(
    value: Any,
    *,
    container_depth: int = 0,
    active_ancestors: set[int] | None = None,
) -> Any:
    """Recursively capture an immutable, type-exact snapshot of a raw default value."""
    if value is OMITTED or value is None:
        return value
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
        return value
    val_type = type(value)
    if val_type in (bool, Int64, int, float, str, bytes):
        return value
    # Exact BSON types only: custom subclasses (e.g., ObjectId subclasses) MUST NOT
    # be coerced to base BSON classes here so downstream type checks reject them.
    if val_type in (ObjectId, Decimal128, Binary, Timestamp, DatetimeMS):
        return wrap_immutable_bson(value)
    if isinstance(value, FrozenBsonArray):
        next_depth = container_depth + 1
        if next_depth > MAX_DEFAULT_DEPTH:
            raise ValueError(
                f"Snapshot container nesting depth exceeds maximum of {MAX_DEFAULT_DEPTH}."
            )
        return FrozenBsonArray(
            [
                _freeze_raw_snapshot_value(
                    item,
                    container_depth=next_depth,
                    active_ancestors=active_ancestors,
                )
                for item in value
            ]
        )
    if isinstance(value, FrozenBsonMap):
        next_depth = container_depth + 1
        if next_depth > MAX_DEFAULT_DEPTH:
            raise ValueError(
                f"Snapshot container nesting depth exceeds maximum of {MAX_DEFAULT_DEPTH}."
            )
        return FrozenBsonMap(
            [
                (
                    k,
                    _freeze_raw_snapshot_value(
                        v,
                        container_depth=next_depth,
                        active_ancestors=active_ancestors,
                    ),
                )
                for k, v in value.entries()
            ]
        )

    if active_ancestors is None:
        active_ancestors = set()

    if val_type is list:
        next_depth = container_depth + 1
        if next_depth > MAX_DEFAULT_DEPTH:
            raise ValueError(
                f"Snapshot container nesting depth exceeds maximum of {MAX_DEFAULT_DEPTH}."
            )
        obj_id = id(value)
        if obj_id in active_ancestors:
            raise ValueError("Cyclic container reference cannot be snapshotted.")
        active_ancestors.add(obj_id)
        try:
            return FrozenBsonArray(
                [
                    _freeze_raw_snapshot_value(
                        item,
                        container_depth=next_depth,
                        active_ancestors=active_ancestors,
                    )
                    for item in value
                ]
            )
        finally:
            active_ancestors.remove(obj_id)

    if val_type is dict:
        next_depth = container_depth + 1
        if next_depth > MAX_DEFAULT_DEPTH:
            raise ValueError(
                f"Snapshot container nesting depth exceeds maximum of {MAX_DEFAULT_DEPTH}."
            )
        obj_id = id(value)
        if obj_id in active_ancestors:
            raise ValueError("Cyclic container reference cannot be snapshotted.")
        active_ancestors.add(obj_id)
        try:
            pairs: list[tuple[str, Any]] = []
            for k, v in value.items():
                if type(k) is not str:
                    raise ValueError(
                        f"Map snapshot keys must be str, got {type(k).__name__}."
                    )
                pairs.append(
                    (
                        k,
                        _freeze_raw_snapshot_value(
                            v,
                            container_depth=next_depth,
                            active_ancestors=active_ancestors,
                        ),
                    )
                )
            return FrozenBsonMap(pairs)
        finally:
            active_ancestors.remove(obj_id)

    # Preserve non-standard objects in raw unvalidated snapshots so domain
    # validation rejects subclasses/unsupported values uniformly.
    return value


def _canonicalize_str_tuple(raw: Any, *, field_label: str) -> tuple[str, ...]:
    """Validate and copy sequence-of-str metadata into an immutable tuple."""
    if type(raw) is str or not isinstance(raw, AbcSequence):
        raise ValueError(
            f"OperationSnapshot.{field_label} must be a sequence of strings, "
            f"got {type(raw).__name__}."
        )
    items = tuple(raw)
    for item in items:
        if type(item) is not str:
            raise ValueError(
                f"OperationSnapshot.{field_label} elements must be exact str, "
                f"got {type(item).__name__}."
            )
    return items


def _guard_frozen_dataclass_reinit(cls: type[Any]) -> type[Any]:
    """Prevent repeat __init__ calls from mutating frozen dataclass instances."""
    orig_init = cls.__init__

    @wraps(orig_init)
    def guarded_init(self: Any, *args: Any, **kwargs: Any) -> None:
        try:
            state = object.__getattribute__(self, "__dict__")
        except AttributeError:
            state = {}
        if "_frozen_dataclass_initialized" in state:
            raise AttributeError(
                f"{cls.__name__} is immutable and cannot be re-initialized."
            )
        orig_init(self, *args, **kwargs)
        object.__setattr__(self, "_frozen_dataclass_initialized", True)

    cls.__init__ = guarded_init
    return cls


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class OperationSnapshot:
    """Immutable, BSON-type-preserving provenance snapshot of one SCO occurrence."""

    operation_kind: str
    collection: str
    selector_variations: tuple[str, ...] = ()
    for_all: bool = False
    attribute: str | None = None
    data_type: DataType | None = None
    default_value: Any = OMITTED
    attributes: tuple[str, ...] = ()
    source_attribute: str | None = None
    target_attribute: str | None = None

    def __post_init__(self) -> None:
        if self.operation_kind not in ("ADD_ATTR", "DELETE", "RENAME", "CAST_ATTR"):
            raise ValueError(f"Unknown snapshot operation_kind: {self.operation_kind!r}")
        if type(self.collection) is not str:
            raise ValueError(
                f"OperationSnapshot.collection must be str, got {type(self.collection).__name__}."
            )
        if type(self.for_all) is not bool:
            raise ValueError(
                f"OperationSnapshot.for_all must be bool, got {type(self.for_all).__name__}."
            )
        object.__setattr__(
            self,
            "selector_variations",
            _canonicalize_str_tuple(
                self.selector_variations, field_label="selector_variations"
            ),
        )
        object.__setattr__(
            self,
            "attributes",
            _canonicalize_str_tuple(self.attributes, field_label="attributes"),
        )
        if self.operation_kind == "ADD_ATTR":
            validate_declared_add_type(self.data_type)
            if self.attribute is not None and type(self.attribute) is not str:
                raise ValueError("OperationSnapshot.attribute must be str.")
        elif self.operation_kind == "CAST_ATTR":
            validate_cast_target_type(self.data_type)
        elif self.data_type is not None:
            raise ValueError(
                f"Unexpected data_type {self.data_type!r} for {self.operation_kind}."
            )

        raw_default = object.__getattribute__(self, "default_value")
        frozen_default = _freeze_raw_snapshot_value(raw_default)
        object.__setattr__(self, "default_value", frozen_default)

    def __getattribute__(self, name: str) -> Any:
        val = object.__getattribute__(self, name)
        if name == "default_value":
            return unwrap_detached_bson(val)
        return val

    def _raw_default_value(self) -> Any:
        return object.__getattribute__(self, "default_value")

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, OperationSnapshot):
            return False
        return operation_snapshots_equal(self, other)

    def __hash__(self) -> int:
        raw_default = self._raw_default_value()
        return hash(
            (
                self.operation_kind,
                self.collection,
                self.selector_variations,
                self.for_all,
                self.attribute,
                self.data_type.value if type(self.data_type) is DataType else self.data_type,
                frozen_bson_value_hash(raw_default),
                self.attributes,
                self.source_attribute,
                self.target_attribute,
            )
        )

    def to_operation(self) -> SchemaChangeOperation:
        """Materialize a detached SCO dataclass preserving exact raw provenance."""
        raw_default = self._raw_default_value()
        if self.operation_kind == "ADD_ATTR":
            assert self.attribute is not None
            thawed_default = (
                OMITTED if raw_default is OMITTED else thaw_bson_value(raw_default)
            )
            return AddAttrOp(
                collection=self.collection,
                attribute=self.attribute,
                data_type=self.data_type,
                default_value=thawed_default,
                selector_variations=self.selector_variations,
                for_all=self.for_all,
            )
        if self.operation_kind == "DELETE":
            return DeleteFeatureOp(
                collection=self.collection,
                attributes=self.attributes,
                selector_variations=self.selector_variations,
                for_all=self.for_all,
            )
        if self.operation_kind == "RENAME":
            assert self.source_attribute is not None and self.target_attribute is not None
            return RenameFeatureOp(
                collection=self.collection,
                source_attribute=self.source_attribute,
                target_attribute=self.target_attribute,
                selector_variations=self.selector_variations,
                for_all=self.for_all,
            )
        if self.operation_kind == "CAST_ATTR":
            assert self.data_type is not None
            return CastAttrOp(
                collection=self.collection,
                attributes=self.attributes,
                target_type=self.data_type,
                selector_variations=self.selector_variations,
                for_all=self.for_all,
            )
        raise ValueError(f"Unknown snapshot operation_kind: {self.operation_kind!r}")


def operation_snapshots_equal(
    left: OperationSnapshot,
    right: OperationSnapshot,
) -> bool:
    """Compare two OperationSnapshots using exact type/key-order BSON equality."""
    if not isinstance(left, OperationSnapshot) or not isinstance(right, OperationSnapshot):
        return False
    return (
        left.operation_kind == right.operation_kind
        and left.collection == right.collection
        and left.selector_variations == right.selector_variations
        and left.for_all is right.for_all
        and left.attribute == right.attribute
        and left.data_type is right.data_type
        and frozen_bson_value_equals(
            left._raw_default_value(), right._raw_default_value()
        )
        and left.attributes == right.attributes
        and left.source_attribute == right.source_attribute
        and left.target_attribute == right.target_attribute
    )


def _derive_resolved_execution_default(snap: OperationSnapshot) -> Any:
    """Deterministically derive validated+frozen execution default from provenance."""
    if snap.operation_kind != "ADD_ATTR":
        return OMITTED
    resolved = resolve_add_default(snap.data_type, snap.default_value, freeze=True)
    return _freeze_raw_snapshot_value(resolved)


def capture_operation_snapshot(
    op: SchemaChangeOperation | OperationSnapshot,
    *,
    validate_add_default: bool = False,
) -> OperationSnapshot:
    """Create an immutable, type-preserving raw provenance OperationSnapshot.

    When validate_add_default=True, defaults and declared types are validated upfront
    before storing raw provenance—never overwriting original provenance (such as
    OMITTED, int-for-Double, signed zero, or container defaults).
    """
    if isinstance(op, OperationSnapshot):
        canonical = OperationSnapshot(
            operation_kind=op.operation_kind,
            collection=op.collection,
            selector_variations=op.selector_variations,
            for_all=op.for_all,
            attribute=op.attribute,
            data_type=op.data_type,
            default_value=op._raw_default_value(),
            attributes=op.attributes,
            source_attribute=op.source_attribute,
            target_attribute=op.target_attribute,
        )
        if validate_add_default:
            if canonical.operation_kind == "ADD_ATTR":
                resolve_add_default(canonical.data_type, canonical.default_value, freeze=True)
            elif canonical.operation_kind == "CAST_ATTR":
                assert canonical.data_type is not None
                get_cast_bson_type_code(canonical.data_type)
        return canonical

    if isinstance(op, AddAttrOp):
        validate_declared_add_type(op.data_type)
        if validate_add_default:
            resolve_add_default(op.data_type, op.default_value, freeze=True)
        frozen_default = _freeze_raw_snapshot_value(op.default_value)
        return OperationSnapshot(
            operation_kind="ADD_ATTR",
            collection=op.collection,
            selector_variations=op.selector_variations,
            for_all=op.for_all,
            attribute=op.attribute,
            data_type=op.data_type,
            default_value=frozen_default,
        )

    if isinstance(op, DeleteFeatureOp):
        return OperationSnapshot(
            operation_kind="DELETE",
            collection=op.collection,
            selector_variations=op.selector_variations,
            for_all=op.for_all,
            attributes=op.attributes,
        )

    if isinstance(op, RenameFeatureOp):
        return OperationSnapshot(
            operation_kind="RENAME",
            collection=op.collection,
            selector_variations=op.selector_variations,
            for_all=op.for_all,
            source_attribute=op.source_attribute,
            target_attribute=op.target_attribute,
        )

    if isinstance(op, CastAttrOp):
        validate_cast_target_type(op.target_type)
        if validate_add_default:
            get_cast_bson_type_code(op.target_type)
        return OperationSnapshot(
            operation_kind="CAST_ATTR",
            collection=op.collection,
            selector_variations=op.selector_variations,
            for_all=op.for_all,
            attributes=op.attributes,
            data_type=op.target_type,
        )

    raise TypeError(f"Unsupported operation type for snapshot: {type(op).__name__}")


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class IndexedOccurrence:
    """Stable indexed SCO occurrence separating raw provenance & resolved execution."""

    original_index: int
    operation_snapshot: OperationSnapshot
    resolved_default_value: Any = OMITTED
    has_resolved_execution_data: bool = False

    def __post_init__(self) -> None:
        if type(self.original_index) is not int or self.original_index < 0:
            raise ValueError(
                f"IndexedOccurrence original_index must be a non-negative int, "
                f"got {self.original_index!r}."
            )
        if not isinstance(self.operation_snapshot, OperationSnapshot):
            raise TypeError(
                "IndexedOccurrence operation_snapshot must be an OperationSnapshot."
            )
        if type(self.has_resolved_execution_data) is not bool:
            raise ValueError(
                "IndexedOccurrence.has_resolved_execution_data must be bool."
            )
        canonical_snap = capture_operation_snapshot(
            self.operation_snapshot,
            validate_add_default=self.has_resolved_execution_data,
        )
        object.__setattr__(self, "operation_snapshot", canonical_snap)

        raw_resolved = _freeze_raw_snapshot_value(
            object.__getattribute__(self, "resolved_default_value")
        )
        object.__setattr__(self, "resolved_default_value", raw_resolved)

        if self.has_resolved_execution_data:
            expected_resolved = _derive_resolved_execution_default(canonical_snap)
            if not frozen_bson_value_equals(raw_resolved, expected_resolved):
                raise ValueError(
                    f"IndexedOccurrence[{self.original_index}] resolved_default_value "
                    "does not match original operation_snapshot provenance."
                )
        elif raw_resolved is not OMITTED:
            raise ValueError(
                "IndexedOccurrence.resolved_default_value must remain OMITTED unless "
                "has_resolved_execution_data is True."
            )

    def __getattribute__(self, name: str) -> Any:
        val = object.__getattribute__(self, name)
        if name == "resolved_default_value":
            return unwrap_detached_bson(val)
        return val

    def _raw_resolved_default_value(self) -> Any:
        return object.__getattribute__(self, "resolved_default_value")

    @property
    def index(self) -> int:
        return self.original_index

    @property
    def collection(self) -> str:
        return self.operation_snapshot.collection

    @property
    def operation_kind(self) -> str:
        return self.operation_snapshot.operation_kind

    def to_operation(self) -> SchemaChangeOperation:
        """Materialize original raw SCO provenance."""
        return self.operation_snapshot.to_operation()

    def to_execution_operation(self) -> SchemaChangeOperation:
        """Materialize validated SCO carrying deterministically resolved execution defaults."""
        if self.operation_snapshot.operation_kind == "ADD_ATTR":
            expected_resolved = _derive_resolved_execution_default(
                self.operation_snapshot
            )
            if self.has_resolved_execution_data:
                if not frozen_bson_value_equals(
                    self._raw_resolved_default_value(), expected_resolved
                ):
                    raise ValueError(
                        f"Occurrence[{self.original_index}] resolved execution default "
                        "failed provenance correspondence check."
                    )
            resolved_thawed = thaw_bson_value(expected_resolved)
            snap = self.operation_snapshot
            assert snap.attribute is not None
            return AddAttrOp(
                collection=snap.collection,
                attribute=snap.attribute,
                data_type=snap.data_type,
                default_value=resolved_thawed,
                selector_variations=snap.selector_variations,
                for_all=snap.for_all,
            )
        return self.operation_snapshot.to_operation()

    def with_resolved_execution_data(self) -> IndexedOccurrence:
        """Validate provenance and attach derived resolved execution data."""
        return IndexedOccurrence.from_operation(
            self.original_index,
            self.operation_snapshot,
            validate_add_default=True,
        )

    @classmethod
    def from_operation(
        cls,
        original_index: int,
        operation: SchemaChangeOperation | OperationSnapshot,
        *,
        validate_add_default: bool = False,
    ) -> IndexedOccurrence:
        snap = capture_operation_snapshot(
            operation, validate_add_default=validate_add_default
        )
        if validate_add_default:
            resolved = _derive_resolved_execution_default(snap)
            return cls(
                original_index=original_index,
                operation_snapshot=snap,
                resolved_default_value=resolved,
                has_resolved_execution_data=True,
            )
        return cls(
            original_index=original_index,
            operation_snapshot=snap,
        )


def build_indexed_occurrences(
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    *,
    validate_add_defaults: bool = False,
) -> tuple[IndexedOccurrence, ...]:
    """Bind each item in an input migration sequence to unique indices 0..n-1."""
    if not operations:
        return ()

    all_indexed = all(isinstance(item, IndexedOccurrence) for item in operations)
    any_indexed = any(isinstance(item, IndexedOccurrence) for item in operations)
    if any_indexed and not all_indexed:
        raise ValueError("Cannot mix IndexedOccurrence and raw operation inputs.")

    if all_indexed:
        canonical_items: list[IndexedOccurrence] = []
        for expected_idx, item in enumerate(operations):
            assert isinstance(item, IndexedOccurrence)
            if item.original_index != expected_idx:
                raise ValueError(
                    f"Input IndexedOccurrence at position {expected_idx} has "
                    f"unexpected original_index {item.original_index}."
                )
            # Re-canonicalize/verify caller-supplied indexed occurrences so stale/mutated
            # snapshots or mismatched resolved execution values cannot bypass boundaries.
            canonical_items.append(
                IndexedOccurrence.from_operation(
                    expected_idx,
                    item.operation_snapshot,
                    validate_add_default=validate_add_defaults,
                )
            )
        return tuple(canonical_items)

    return tuple(
        IndexedOccurrence.from_operation(
            idx,
            op,  # type: ignore[arg-type]
            validate_add_default=validate_add_defaults,
        )
        for idx, op in enumerate(operations)
    )

"""Lightweight logical schema model and adapted precondition/postcondition validator."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field
from typing import Iterable, Sequence

from .occurrences import IndexedOccurrence, OperationSnapshot, build_indexed_occurrences
from .operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from .types import (
    DataType,
    get_cast_bson_type_code,
    resolve_add_default,
    validate_cast_target_type,
    validate_declared_add_type,
    validate_utf8_str,
)


class SchemaValidationError(ValueError):
    """Raised when an SCO violates logical schema preconditions or research scope."""


class UnsupportedOperationError(SchemaValidationError):
    """Raised when an unsupported SCO type or selector construct is encountered."""


def validate_collection_name(
    collection: str,
    *,
    validation_error_cls: type[ValueError] = SchemaValidationError,
    unsupported_error_cls: type[ValueError] = UnsupportedOperationError,
) -> str:
    """Validate that a collection name is a legal non-empty, trimmed UTF-8 identifier."""
    if type(collection) is not str:
        raise validation_error_cls("Collection name must be a non-empty string.")
    if not collection or collection.strip() != collection:
        raise validation_error_cls("Collection name must be a non-empty trimmed string.")
    if collection == "*":
        raise unsupported_error_cls(
            "Wildcard ('*') selectors are excluded from supported research scope."
        )
    try:
        validate_utf8_str(collection, label="collection name", forbid_nul=True)
    except ValueError as exc:
        raise validation_error_cls(str(exc)) from exc
    return collection


def validate_top_level_field_name(
    field_name: str,
    *,
    validation_error_cls: type[ValueError] = SchemaValidationError,
    unsupported_error_cls: type[ValueError] = UnsupportedOperationError,
) -> str:
    """Validate one top-level SCO field name under the unified research policy."""
    if type(field_name) is not str:
        raise validation_error_cls(f"Invalid field name: {field_name!r}")
    if not field_name or field_name.strip() != field_name:
        raise validation_error_cls(f"Invalid field name: {field_name!r}")
    try:
        validate_utf8_str(field_name, label="field name", forbid_nul=True)
    except ValueError as exc:
        raise validation_error_cls(str(exc)) from exc
    if "." in field_name:
        raise unsupported_error_cls(
            f"Nested field paths are excluded from supported scope: {field_name!r}"
        )
    if field_name == "_id":
        raise unsupported_error_cls(
            "Modifying '_id' is excluded from supported scope."
        )
    if field_name.startswith("$"):
        raise validation_error_cls(
            f"Top-level field names starting with '$' are invalid: {field_name!r}"
        )
    return field_name


def validate_distinct_attribute_list(
    attributes: Iterable[str],
    *,
    validation_error_cls: type[ValueError] = SchemaValidationError,
    unsupported_error_cls: type[ValueError] = UnsupportedOperationError,
) -> list[str]:
    """Validate non-empty attribute tuple with no duplicates or illegal field names."""
    attrs = list(attributes)
    if not attrs:
        raise validation_error_cls("Operation must specify at least one attribute.")
    seen: set[str] = set()
    for attr in attrs:
        validate_top_level_field_name(
            attr,
            validation_error_cls=validation_error_cls,
            unsupported_error_cls=unsupported_error_cls,
        )
        if attr in seen:
            raise validation_error_cls(
                f"Duplicate attribute {attr!r} in single operation target list."
            )
        seen.add(attr)
    return attrs


def validate_sco_scope(
    op: SchemaChangeOperation,
    *,
    validation_error_cls: type[ValueError] = SchemaValidationError,
    unsupported_error_cls: type[ValueError] = UnsupportedOperationError,
) -> list[str]:
    """Shared structural scope validator across validator, fusion, and generators.

    Enforces supported SCO types, excludes wildcards/variations, validates
    collection identifiers and legal top-level field names cleanly in one place.
    """
    if not isinstance(
        op, (AddAttrOp, DeleteFeatureOp, RenameFeatureOp, CastAttrOp)
    ):
        raise unsupported_error_cls(
            f"Unsupported operation / Unsupported SCO type: {type(op).__name__}"
        )
    if op.for_all or op.collection == "*":
        raise unsupported_error_cls(
            "Wildcard ('*') selectors are excluded from supported scope."
        )
    if op.selector_variations:
        raise unsupported_error_cls(
            "Variation-specific selectors are excluded from supported scope."
        )
    validate_collection_name(
        op.collection,
        validation_error_cls=validation_error_cls,
        unsupported_error_cls=unsupported_error_cls,
    )

    if isinstance(op, AddAttrOp):
        validate_top_level_field_name(
            op.attribute,
            validation_error_cls=validation_error_cls,
            unsupported_error_cls=unsupported_error_cls,
        )
        try:
            validate_declared_add_type(op.data_type)
        except ValueError as exc:
            raise validation_error_cls(str(exc)) from exc
        return [op.attribute]

    if isinstance(op, DeleteFeatureOp):
        return validate_distinct_attribute_list(
            op.attributes,
            validation_error_cls=validation_error_cls,
            unsupported_error_cls=unsupported_error_cls,
        )

    if isinstance(op, RenameFeatureOp):
        validate_top_level_field_name(
            op.source_attribute,
            validation_error_cls=validation_error_cls,
            unsupported_error_cls=unsupported_error_cls,
        )
        validate_top_level_field_name(
            op.target_attribute,
            validation_error_cls=validation_error_cls,
            unsupported_error_cls=unsupported_error_cls,
        )
        if op.source_attribute == op.target_attribute:
            raise validation_error_cls(
                f"Self-rename rejected: source and target attribute names are identical "
                f"({op.source_attribute!r} -> {op.target_attribute!r})."
            )
        return [op.source_attribute, op.target_attribute]

    if isinstance(op, CastAttrOp):
        try:
            validate_cast_target_type(op.target_type)
        except ValueError as exc:
            raise unsupported_error_cls(str(exc)) from exc
        return validate_distinct_attribute_list(
            op.attributes,
            validation_error_cls=validation_error_cls,
            unsupported_error_cls=unsupported_error_cls,
        )

    raise unsupported_error_cls(f"Unsupported operation: {type(op).__name__}")  # pragma: no cover


@dataclass
class LogicalField:
    """Logical representation of a top-level field in a collection."""

    name: str
    data_type: DataType | None = None


@dataclass
class LogicalCollection:
    """Logical representation of a MongoDB collection's top-level fields."""

    name: str
    fields: dict[str, LogicalField] = field(default_factory=dict)

    def has_field(self, field_name: str) -> bool:
        return field_name in self.fields

    def get_field(self, field_name: str) -> LogicalField | None:
        return self.fields.get(field_name)


@dataclass
class LogicalSchema:
    """Lightweight logical schema for a MongoDB database."""

    name: str
    collections: dict[str, LogicalCollection] = field(default_factory=dict)

    def copy(self) -> LogicalSchema:
        return deepcopy(self)

    @classmethod
    def from_dict(
        cls,
        name: str,
        spec: dict[str, dict[str, DataType | None]],
    ) -> LogicalSchema:
        collections: dict[str, LogicalCollection] = {}
        for coll_name, fields_spec in spec.items():
            validate_collection_name(coll_name)
            fields: dict[str, LogicalField] = {}
            for fname, ftype in fields_spec.items():
                validate_top_level_field_name(fname)
                try:
                    validate_declared_add_type(ftype)
                except ValueError as exc:
                    raise SchemaValidationError(str(exc)) from exc
                fields[fname] = LogicalField(name=fname, data_type=ftype)
            collections[coll_name] = LogicalCollection(name=coll_name, fields=fields)
        return cls(name=name, collections=collections)


class LogicalSchemaValidator:
    """Adapted logical schema validator (NOT the original AthenaSchemaUpdater).

    Enforces research scope constraints and conservative SCO preconditions:
    - Duplicate ADD ATTR operations are rejected.
    - Invalid field/collection identifiers, NUL characters, invalid UTF-8,
      nested paths, wildcard (*), variation selectors, and _id edits are rejected.
    """

    def validate_and_apply_sequence(
        self,
        initial_schema: LogicalSchema,
        operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    ) -> LogicalSchema:
        """Validate all operations sequentially against a copy of initial_schema."""
        working = initial_schema.copy()
        for idx, item in enumerate(operations):
            try:
                op = (
                    item.to_operation()
                    if isinstance(item, IndexedOccurrence)
                    else item
                )
            except (ValueError, TypeError) as exc:
                raise SchemaValidationError(f"Operation[{idx}]: {exc}") from exc
            try:
                self.validate_and_apply(working, op)
            except SchemaValidationError as exc:
                raise type(exc)(f"Operation[{idx}] ({type(op).__name__}): {exc}") from exc
        return working

    def validate_and_snapshot_sequence(
        self,
        initial_schema: LogicalSchema,
        operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    ) -> tuple[tuple[IndexedOccurrence, ...], LogicalSchema]:
        """Validate sequence sequentially and return immutable snapshots + final schema.

        Preserves exact raw operation provenance on ``operation_snapshot`` while
        separately deriving validated resolved execution defaults.
        """
        raw_items: list[SchemaChangeOperation | IndexedOccurrence] = []
        for idx, item in enumerate(operations):
            if isinstance(item, IndexedOccurrence):
                if item.original_index != idx:
                    raise SchemaValidationError(
                        f"Input IndexedOccurrence at position {idx} has unexpected "
                        f"original_index {item.original_index}."
                    )
                try:
                    canonical = IndexedOccurrence.from_operation(
                        idx, item.operation_snapshot, validate_add_default=False
                    )
                    validate_sco_scope(canonical.to_operation())
                except SchemaValidationError:
                    raise
                except (ValueError, TypeError) as exc:
                    raise SchemaValidationError(str(exc)) from exc
                raw_items.append(canonical)
            else:
                validate_sco_scope(item)
                raw_items.append(item)

        try:
            raw_indexed = build_indexed_occurrences(
                raw_items, validate_add_defaults=False
            )
        except SchemaValidationError:
            raise
        except (ValueError, TypeError) as exc:
            raise SchemaValidationError(str(exc)) from exc

        final_schema = self.validate_and_apply_sequence(initial_schema, raw_indexed)

        try:
            validated_occurrences = build_indexed_occurrences(
                raw_indexed, validate_add_defaults=True
            )
        except SchemaValidationError:
            raise
        except (ValueError, TypeError) as exc:
            raise SchemaValidationError(str(exc)) from exc

        return validated_occurrences, final_schema

    def validate_and_snapshot(
        self,
        schema: LogicalSchema,
        op: SchemaChangeOperation,
    ) -> OperationSnapshot:
        """Validate one SCO in-place on schema and return an immutable snapshot."""
        self.validate_and_apply(schema, op)
        return IndexedOccurrence.from_operation(
            0, op, validate_add_default=True
        ).operation_snapshot

    def validate_and_apply(
        self,
        schema: LogicalSchema,
        op: SchemaChangeOperation,
    ) -> None:
        """Validate preconditions of one SCO and apply its postconditions in-place."""
        self._check_common_scope(schema, op)
        coll = schema.collections[op.collection]

        if isinstance(op, AddAttrOp):
            self._apply_add(coll, op)
        elif isinstance(op, DeleteFeatureOp):
            self._apply_delete(coll, op)
        elif isinstance(op, RenameFeatureOp):
            self._apply_rename(coll, op)
        elif isinstance(op, CastAttrOp):
            self._apply_cast(coll, op)

    def _check_common_scope(
        self,
        schema: LogicalSchema,
        op: SchemaChangeOperation,
    ) -> None:
        validate_sco_scope(op)
        if op.collection not in schema.collections:
            raise SchemaValidationError(
                f"Target collection {op.collection!r} does not exist in logical schema "
                f"{schema.name!r}."
            )

    def _validate_top_level_field_name(self, field_name: str) -> None:
        validate_top_level_field_name(field_name)

    def _check_distinct_nonempty_targets(self, attributes: Iterable[str]) -> list[str]:
        return validate_distinct_attribute_list(attributes)

    def _apply_add(self, coll: LogicalCollection, op: AddAttrOp) -> None:
        if coll.has_field(op.attribute):
            raise SchemaValidationError(
                f"Duplicate ADD ATTR rejected under conservative policy: "
                f"{coll.name}.{op.attribute} already exists."
            )
        try:
            resolve_add_default(op.data_type, op.default_value, freeze=True)
        except ValueError as exc:
            raise SchemaValidationError(str(exc)) from exc

        coll.fields[op.attribute] = LogicalField(
            name=op.attribute,
            data_type=op.data_type,
        )

    def _apply_delete(self, coll: LogicalCollection, op: DeleteFeatureOp) -> None:
        attrs = list(op.attributes)
        missing = [attr for attr in attrs if not coll.has_field(attr)]
        if missing:
            raise SchemaValidationError(
                f"Cannot DELETE nonexistent attribute(s) {missing} in {coll.name!r}."
            )
        for attr in attrs:
            del coll.fields[attr]

    def _apply_rename(self, coll: LogicalCollection, op: RenameFeatureOp) -> None:
        if not coll.has_field(op.source_attribute):
            raise SchemaValidationError(
                f"Cannot RENAME nonexistent source attribute "
                f"{coll.name}.{op.source_attribute}."
            )
        if coll.has_field(op.target_attribute):
            raise SchemaValidationError(
                f"Cannot RENAME to already existing destination attribute "
                f"{coll.name}.{op.target_attribute}."
            )
        existing = coll.fields.pop(op.source_attribute)
        coll.fields[op.target_attribute] = LogicalField(
            name=op.target_attribute,
            data_type=existing.data_type,
        )

    def _apply_cast(self, coll: LogicalCollection, op: CastAttrOp) -> None:
        attrs = list(op.attributes)
        missing = [attr for attr in attrs if not coll.has_field(attr)]
        if missing:
            raise SchemaValidationError(
                f"Cannot CAST nonexistent attribute(s) {missing} in {coll.name!r}."
            )
        try:
            get_cast_bson_type_code(op.target_type)
        except ValueError as exc:
            raise UnsupportedOperationError(str(exc)) from exc

        for attr in attrs:
            coll.fields[attr].data_type = op.target_type

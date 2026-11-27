"""Lightweight logical schema model and adapted precondition/postcondition validator."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field
from typing import Iterable, Sequence

from .operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from .types import DataType, get_cast_bson_type_code, resolve_add_default


class SchemaValidationError(ValueError):
    """Raised when an SCO violates logical schema preconditions or Phase 2.2 scope."""


class UnsupportedOperationError(SchemaValidationError):
    """Raised when an unsupported SCO type or selector construct is encountered."""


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
            fields = {
                fname: LogicalField(name=fname, data_type=ftype)
                for fname, ftype in fields_spec.items()
            }
            collections[coll_name] = LogicalCollection(name=coll_name, fields=fields)
        return cls(name=name, collections=collections)


class LogicalSchemaValidator:
    """Adapted logical schema validator (NOT the original AthenaSchemaUpdater).

    Enforces Phase 2.2 scope constraints and conservative SCO preconditions:
    - Duplicate ADD ATTR operations are rejected (unlike AthenaSchemaUpdater,
      which silently skips duplicate ADD at schema level while still emitting
      an overwriting $addFields update).
    - Nested paths, wildcard (*), variation selectors, and _id edits are rejected.
    """

    def validate_and_apply_sequence(
        self,
        initial_schema: LogicalSchema,
        operations: Sequence[SchemaChangeOperation],
    ) -> LogicalSchema:
        """Validate all operations sequentially against a copy of initial_schema."""
        working = initial_schema.copy()
        for idx, op in enumerate(operations):
            try:
                self.validate_and_apply(working, op)
            except SchemaValidationError as exc:
                raise type(exc)(f"Operation[{idx}] ({type(op).__name__}): {exc}") from exc
        return working

    def validate_and_apply(
        self,
        schema: LogicalSchema,
        op: SchemaChangeOperation,
    ) -> None:
        """Validate preconditions of one SCO and apply its postconditions in-place."""
        if not isinstance(
            op, (AddAttrOp, DeleteFeatureOp, RenameFeatureOp, CastAttrOp)
        ):
            raise UnsupportedOperationError(
                f"Unsupported operation type: {type(op).__name__}"
            )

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
        if op.for_all or op.collection == "*":
            raise UnsupportedOperationError(
                "Wildcard ('*') selectors are excluded from Phase 2.2 scope."
            )
        if op.selector_variations:
            raise UnsupportedOperationError(
                "Variation-specific selectors are excluded from Phase 2.2 scope."
            )
        if not op.collection or not isinstance(op.collection, str):
            raise SchemaValidationError("Collection name must be a non-empty string.")
        if op.collection not in schema.collections:
            raise SchemaValidationError(
                f"Target collection {op.collection!r} does not exist in logical schema "
                f"{schema.name!r}."
            )

    def _validate_top_level_field_name(self, field_name: str) -> None:
        if not field_name or not isinstance(field_name, str) or field_name.strip() != field_name:
            raise SchemaValidationError(f"Invalid field name: {field_name!r}")
        if "." in field_name:
            raise UnsupportedOperationError(
                f"Nested field paths are excluded from Phase 2.2 scope: {field_name!r}"
            )
        if field_name == "_id":
            raise UnsupportedOperationError(
                "Modifying '_id' is excluded from Phase 2.2 scope."
            )
        if field_name.startswith("$"):
            raise SchemaValidationError(
                f"Top-level field names starting with '$' are invalid: {field_name!r}"
            )

    def _check_distinct_nonempty_targets(self, attributes: Iterable[str]) -> list[str]:
        attrs = list(attributes)
        if not attrs:
            raise SchemaValidationError("Operation must specify at least one attribute.")
        seen: set[str] = set()
        for attr in attrs:
            self._validate_top_level_field_name(attr)
            if attr in seen:
                raise SchemaValidationError(
                    f"Duplicate attribute {attr!r} in single operation target list."
                )
            seen.add(attr)
        return attrs

    def _apply_add(self, coll: LogicalCollection, op: AddAttrOp) -> None:
        self._validate_top_level_field_name(op.attribute)
        if coll.has_field(op.attribute):
            raise SchemaValidationError(
                f"Duplicate ADD ATTR rejected under conservative policy: "
                f"{coll.name}.{op.attribute} already exists."
            )
        try:
            resolve_add_default(op.data_type, op.default_value)
        except ValueError as exc:
            raise SchemaValidationError(str(exc)) from exc

        coll.fields[op.attribute] = LogicalField(
            name=op.attribute,
            data_type=op.data_type,
        )

    def _apply_delete(self, coll: LogicalCollection, op: DeleteFeatureOp) -> None:
        attrs = self._check_distinct_nonempty_targets(op.attributes)
        missing = [attr for attr in attrs if not coll.has_field(attr)]
        if missing:
            raise SchemaValidationError(
                f"Cannot DELETE nonexistent attribute(s) {missing} in {coll.name!r}."
            )
        for attr in attrs:
            del coll.fields[attr]

    def _apply_rename(self, coll: LogicalCollection, op: RenameFeatureOp) -> None:
        self._validate_top_level_field_name(op.source_attribute)
        self._validate_top_level_field_name(op.target_attribute)
        if op.source_attribute == op.target_attribute:
            raise SchemaValidationError(
                f"Source and target attribute names are identical: {op.source_attribute!r}."
            )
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
        attrs = self._check_distinct_nonempty_targets(op.attributes)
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

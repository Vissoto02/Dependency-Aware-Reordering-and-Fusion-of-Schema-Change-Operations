"""Unit tests for logical schema validation rules and Phase 2.2 scope guards."""

from __future__ import annotations

from dataclasses import dataclass

import pytest

from src.operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
)
from src.schema import (
    LogicalSchema,
    LogicalSchemaValidator,
    SchemaValidationError,
    UnsupportedOperationError,
)
from src.types import DataType


def make_sample_schema() -> LogicalSchema:
    return LogicalSchema.from_dict(
        "test_db",
        {
            "users": {
                "name": DataType.STRING,
                "age": DataType.STRING,
                "legacy": DataType.BOOLEAN,
                "score": DataType.DOUBLE,
            },
            "orders": {
                "total": DataType.STRING,
                "note": DataType.STRING,
            },
        },
    )


def test_valid_sequence_updates_schema_without_mutating_input() -> None:
    initial = make_sample_schema()
    validator = LogicalSchemaValidator()
    ops = [
        AddAttrOp("users", "active", DataType.BOOLEAN, True),
        RenameFeatureOp("users", "name", "full_name"),
        CastAttrOp("users", ("age",), DataType.INTEGER),
        DeleteFeatureOp("users", ("legacy", "score")),
        CastAttrOp("orders", ("total",), DataType.DOUBLE),
    ]

    final = validator.validate_and_apply_sequence(initial, ops)

    # Original schema untouched
    assert initial.collections["users"].has_field("name")
    assert not initial.collections["users"].has_field("active")

    # Final schema reflects postconditions
    users_fields = final.collections["users"].fields
    assert set(users_fields.keys()) == {"full_name", "age", "active"}
    assert users_fields["full_name"].data_type == DataType.STRING
    assert users_fields["age"].data_type == DataType.INTEGER
    assert users_fields["active"].data_type == DataType.BOOLEAN
    assert final.collections["orders"].fields["total"].data_type == DataType.DOUBLE


def test_duplicate_add_rejected_under_conservative_policy() -> None:
    schema = make_sample_schema()
    validator = LogicalSchemaValidator()
    with pytest.raises(SchemaValidationError, match="Duplicate ADD ATTR"):
        validator.validate_and_apply(schema, AddAttrOp("users", "name", DataType.STRING))


def test_rename_to_existing_or_missing_rejected() -> None:
    schema = make_sample_schema()
    validator = LogicalSchemaValidator()
    with pytest.raises(SchemaValidationError, match="already existing"):
        validator.validate_and_apply(schema, RenameFeatureOp("users", "name", "age"))
    with pytest.raises(SchemaValidationError, match="nonexistent source"):
        validator.validate_and_apply(schema, RenameFeatureOp("users", "missing", "x"))


def test_delete_and_cast_missing_rejected() -> None:
    schema = make_sample_schema()
    validator = LogicalSchemaValidator()
    with pytest.raises(SchemaValidationError, match="nonexistent"):
        validator.validate_and_apply(schema, DeleteFeatureOp("users", ("no_such",)))
    with pytest.raises(SchemaValidationError, match="nonexistent"):
        validator.validate_and_apply(schema, CastAttrOp("users", ("no_such",), DataType.INT))


def test_unsupported_operation_rejected() -> None:
    @dataclass
    class FakeMorphOp:
        collection: str = "users"

    schema = make_sample_schema()
    validator = LogicalSchemaValidator()
    with pytest.raises(UnsupportedOperationError, match="Unsupported operation"):
        validator.validate_and_apply(schema, FakeMorphOp())  # type: ignore[arg-type]


def test_nested_paths_rejected() -> None:
    schema = make_sample_schema()
    validator = LogicalSchemaValidator()
    for op in [
        AddAttrOp("users", "address.city", DataType.STRING),
        DeleteFeatureOp("users", ("address.city",)),
        RenameFeatureOp("users", "name", "profile.name"),
        CastAttrOp("users", ("address.zip",), DataType.STRING),
    ]:
        with pytest.raises(UnsupportedOperationError, match="Nested field paths"):
            validator.validate_and_apply(schema, op)


def test_wildcard_and_variation_selectors_rejected() -> None:
    schema = make_sample_schema()
    validator = LogicalSchemaValidator()
    for op in [
        AddAttrOp("*", "flag", DataType.BOOL, for_all=True),
        DeleteFeatureOp("users", ("legacy",), for_all=True),
        RenameFeatureOp("users", "name", "n2", selector_variations=("1",)),
        CastAttrOp("users", ("age",), DataType.INT, selector_variations=("1", "2")),
    ]:
        with pytest.raises(UnsupportedOperationError):
            validator.validate_and_apply(schema, op)


def test_id_modification_rejected() -> None:
    schema = make_sample_schema()
    validator = LogicalSchemaValidator()
    for op in [
        AddAttrOp("users", "_id", DataType.STRING),
        DeleteFeatureOp("users", ("_id",)),
        RenameFeatureOp("users", "_id", "uid"),
        RenameFeatureOp("users", "name", "_id"),
        CastAttrOp("users", ("_id",), DataType.STRING),
    ]:
        with pytest.raises(UnsupportedOperationError, match="_id"):
            validator.validate_and_apply(schema, op)


def test_nonexistent_collection_rejected() -> None:
    schema = make_sample_schema()
    validator = LogicalSchemaValidator()
    with pytest.raises(SchemaValidationError, match="does not exist"):
        validator.validate_and_apply(schema, AddAttrOp("unknown", "x", DataType.INT))


def test_unsupported_cast_target_and_nondeterministic_add_rejected() -> None:
    schema = make_sample_schema()
    validator = LogicalSchemaValidator()
    with pytest.raises(UnsupportedOperationError, match="Timestamp"):
        validator.validate_and_apply(schema, CastAttrOp("users", ("age",), DataType.TIMESTAMP))
    with pytest.raises(UnsupportedOperationError, match="Unsupported CAST target"):
        validator.validate_and_apply(schema, CastAttrOp("users", ("age",), DataType.LIST))
    with pytest.raises(SchemaValidationError, match="non-deterministic"):
        validator.validate_and_apply(schema, AddAttrOp("users", "ref_id", DataType.IDENTIFIER))
    with pytest.raises(SchemaValidationError, match="Timestamp"):
        validator.validate_and_apply(schema, AddAttrOp("users", "ts", DataType.TIMESTAMP))
    with pytest.raises(SchemaValidationError, match="not bool"):
        validator.validate_and_apply(schema, AddAttrOp("users", "cnt", DataType.INTEGER, True))

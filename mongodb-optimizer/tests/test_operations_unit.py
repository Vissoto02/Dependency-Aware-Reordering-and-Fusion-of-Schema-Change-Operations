"""Unit tests for Phase 2.2 SCO representations and data types."""

from __future__ import annotations

import pytest
from bson import ObjectId

from src.operations import (
    OMITTED,
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
)
from src.types import (
    ORION_BSON_TYPE_CODES,
    DataType,
    get_cast_bson_type_code,
    parse_data_type,
    resolve_add_default,
)


def test_omitted_vs_explicit_null_default_distinction() -> None:
    op_omitted = AddAttrOp(collection="users", attribute="nickname", data_type=DataType.STRING)
    op_null = AddAttrOp(
        collection="users",
        attribute="nickname",
        data_type=DataType.STRING,
        default_value=None,
    )
    assert op_omitted.default_value is OMITTED
    assert op_null.default_value is None
    assert op_omitted.default_value is not op_null.default_value

    assert resolve_add_default(DataType.STRING, OMITTED) == ""
    assert resolve_add_default(DataType.STRING, None) is None


def test_implicit_deterministic_defaults_match_orion() -> None:
    int_val = resolve_add_default(DataType.INTEGER, OMITTED)
    assert type(int_val) is int and int_val == 0
    assert type(resolve_add_default(DataType.INT, OMITTED)) is int
    assert type(resolve_add_default(DataType.NUMBER, OMITTED)) is int

    dbl_val = resolve_add_default(DataType.DOUBLE, OMITTED)
    assert type(dbl_val) is float and dbl_val == 0.0
    assert type(resolve_add_default(DataType.FLOAT, OMITTED)) is float

    bool_val = resolve_add_default(DataType.BOOL, OMITTED)
    assert type(bool_val) is bool and bool_val is False
    assert type(resolve_add_default(DataType.BOOLEAN, OMITTED)) is bool

    assert resolve_add_default(DataType.STRING, OMITTED) == ""
    assert resolve_add_default(DataType.NULL, OMITTED) is None
    assert resolve_add_default(None, OMITTED) is None
    assert resolve_add_default(DataType.LIST, OMITTED) == []
    assert resolve_add_default(DataType.SET, OMITTED) == []
    assert resolve_add_default(DataType.TUPLE, OMITTED) == []
    assert resolve_add_default(DataType.MAP, OMITTED) == {}


def test_explicit_deterministic_defaults() -> None:
    oid = ObjectId()
    assert resolve_add_default(DataType.INTEGER, 42) == 42
    assert resolve_add_default(DataType.DOUBLE, 3) == 3.0
    assert type(resolve_add_default(DataType.DOUBLE, 3)) is float
    assert resolve_add_default(DataType.BOOLEAN, True) is True
    assert resolve_add_default(DataType.STRING, "$literal_str") == "$literal_str"
    assert resolve_add_default(DataType.IDENTIFIER, oid) == oid


def test_orion_bson_type_mappings_and_timestamp_guard() -> None:
    assert ORION_BSON_TYPE_CODES[DataType.INTEGER] == 16
    assert ORION_BSON_TYPE_CODES[DataType.INT] == 16
    assert ORION_BSON_TYPE_CODES[DataType.NUMBER] == 16
    assert ORION_BSON_TYPE_CODES[DataType.FLOAT] == 1
    assert ORION_BSON_TYPE_CODES[DataType.DOUBLE] == 1
    assert ORION_BSON_TYPE_CODES[DataType.BOOL] == 8
    assert ORION_BSON_TYPE_CODES[DataType.BOOLEAN] == 8
    assert ORION_BSON_TYPE_CODES[DataType.STRING] == 2
    assert ORION_BSON_TYPE_CODES[DataType.IDENTIFIER] == 7
    assert ORION_BSON_TYPE_CODES[DataType.TIMESTAMP] == 17

    assert get_cast_bson_type_code(DataType.NUMBER) == 16
    assert get_cast_bson_type_code(DataType.DOUBLE) == 1
    assert get_cast_bson_type_code(DataType.BOOL) == 8
    assert get_cast_bson_type_code(DataType.STRING) == 2
    assert get_cast_bson_type_code(DataType.IDENTIFIER) == 7

    with pytest.raises(ValueError, match="Timestamp.*17"):
        get_cast_bson_type_code(DataType.TIMESTAMP)


def test_multi_attribute_delete_and_cast_normalization() -> None:
    d_single = DeleteFeatureOp(collection="users", attributes="temp")
    d_multi = DeleteFeatureOp(collection="users", attributes=["a", "b"])
    assert d_single.attributes == ("temp",)
    assert d_multi.attributes == ("a", "b")

    c_single = CastAttrOp(collection="users", attributes="age", target_type=DataType.INTEGER)
    c_multi = CastAttrOp(collection="users", attributes=["x", "y"], target_type=DataType.DOUBLE)
    assert c_single.attributes == ("age",)
    assert c_multi.attributes == ("x", "y")

    r = RenameFeatureOp(collection="users", source_attribute="old", target_attribute="new")
    assert r.source_attribute == "old" and r.target_attribute == "new"


def test_parse_data_type_case_insensitive() -> None:
    assert parse_data_type("number") == DataType.NUMBER
    assert parse_data_type("Bool") == DataType.BOOL
    assert parse_data_type(None) is None
    with pytest.raises(ValueError):
        parse_data_type("BinaryBlob")

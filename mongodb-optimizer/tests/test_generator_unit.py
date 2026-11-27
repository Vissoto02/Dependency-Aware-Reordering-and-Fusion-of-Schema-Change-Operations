"""Unit tests for Orion-style MongoDB command generation."""

from __future__ import annotations

import pytest

from src.generator import generate_mongodb_operation
from src.operations import (
    OMITTED,
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
)
from src.types import DataType


def test_generate_add_attr_uses_literal_empty_filter_and_upsert() -> None:
    op = AddAttrOp("users", "tag", DataType.STRING, OMITTED)
    cmd = generate_mongodb_operation(op)
    assert cmd.collection == "users"
    assert cmd.filter_doc == {}
    assert cmd.upsert is True
    assert cmd.update_spec == [{"$addFields": {"tag": {"$literal": ""}}}]

    op_null = AddAttrOp("users", "tag", DataType.STRING, None)
    cmd_null = generate_mongodb_operation(op_null)
    assert cmd_null.update_spec == [{"$addFields": {"tag": {"$literal": None}}}]


def test_generate_add_attr_protects_dollar_strings_and_dict_literals() -> None:
    cmd_dollar = generate_mongodb_operation(
        AddAttrOp("users", "expr_like", DataType.STRING, "$existing_field")
    )
    assert cmd_dollar.update_spec == [
        {"$addFields": {"expr_like": {"$literal": "$existing_field"}}}
    ]

    cmd_dict = generate_mongodb_operation(
        AddAttrOp("users", "meta", DataType.MAP, {"$notOperator": 1, "k": "v"})
    )
    assert cmd_dict.update_spec == [
        {"$addFields": {"meta": {"$literal": {"$notOperator": 1, "k": "v"}}}}
    ]


def test_generate_delete_and_rename() -> None:
    del_cmd = generate_mongodb_operation(DeleteFeatureOp("users", ("a", "b")))
    assert del_cmd.filter_doc == {}
    assert del_cmd.upsert is False
    assert del_cmd.update_spec == {"$unset": {"a": 1, "b": 1}}

    ren_cmd = generate_mongodb_operation(RenameFeatureOp("users", "old_f", "new_f"))
    assert ren_cmd.filter_doc == {}
    assert ren_cmd.upsert is False
    assert ren_cmd.update_spec == {"$rename": {"old_f": "new_f"}}


def test_generate_cast_preserves_bson_codes_without_onerror_or_onnull() -> None:
    cast_cmd = generate_mongodb_operation(
        CastAttrOp("users", ("age", "rank"), DataType.NUMBER)
    )
    assert cast_cmd.filter_doc == {}
    assert cast_cmd.upsert is False
    assert cast_cmd.update_spec == [
        {
            "$set": {
                "age": {"$convert": {"input": "$age", "to": 16}},
                "rank": {"$convert": {"input": "$rank", "to": 16}},
            }
        }
    ]

    # Timestamp BSON 17 rejected by default, allowed only in raw unverified probe mode
    ts_op = CastAttrOp("users", ("ts",), DataType.TIMESTAMP)
    with pytest.raises(ValueError, match="17"):
        generate_mongodb_operation(ts_op)

    raw_ts_cmd = generate_mongodb_operation(ts_op, allow_unverified_bson_codes=True)
    assert raw_ts_cmd.update_spec == [
        {"$set": {"ts": {"$convert": {"input": "$ts", "to": 17}}}}
    ]

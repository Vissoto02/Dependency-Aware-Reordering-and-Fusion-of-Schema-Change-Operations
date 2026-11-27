"""Unit tests for Phase 2.3 experimental same-collection pipeline fusion."""

from __future__ import annotations

from dataclasses import dataclass

import pytest

from src.fusion_feasibility import (
    FusionRejectionError,
    build_fused_pipeline,
    translate_sco_to_pipeline_stages,
)
from src.operations import (
    OMITTED,
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
)
from src.schema import LogicalSchema
from src.types import DataType


def test_individual_sco_pipeline_translations() -> None:
    kind_add, st_add = translate_sco_to_pipeline_stages(
        AddAttrOp("users", "tag", DataType.STRING, "$literal_check")
    )
    assert kind_add == "ADD_ATTR"
    assert st_add == ({"$addFields": {"tag": {"$literal": "$literal_check"}}},)

    kind_del, st_del = translate_sco_to_pipeline_stages(
        DeleteFeatureOp("users", ("a", "b"))
    )
    assert kind_del == "DELETE"
    assert st_del == ({"$unset": ["a", "b"]},)

    kind_ren, st_ren = translate_sco_to_pipeline_stages(
        RenameFeatureOp("users", "old_f", "new_f")
    )
    assert kind_ren == "RENAME"
    assert len(st_ren) == 2
    assert "$set" in st_ren[0] and "new_f" in st_ren[0]["$set"]
    # Explicit missing-field check (not $ifNull) and $$REMOVE guard
    cond_expr = st_ren[0]["$set"]["new_f"]["$cond"]
    assert cond_expr["if"] == {"$ne": [{"$type": "$old_f"}, "missing"]}
    assert cond_expr["else"]["$cond"]["else"] == "$$REMOVE"
    assert st_ren[1] == {"$unset": ["old_f"]}

    kind_cast, st_cast = translate_sco_to_pipeline_stages(
        CastAttrOp("users", ("age", "rank"), DataType.INTEGER)
    )
    assert kind_cast == "CAST_ATTR"
    assert st_cast == (
        {
            "$set": {
                "age": {"$convert": {"input": "$age", "to": 16}},
                "rank": {"$convert": {"input": "$rank", "to": 16}},
            }
        },
    )


def test_build_fused_pipeline_preserves_order_and_counts() -> None:
    schema = LogicalSchema.from_dict(
        "db", {"users": {"old": DataType.STRING, "drop": DataType.BOOL}}
    )
    ops = [
        AddAttrOp("users", "flag", DataType.BOOL, OMITTED),
        RenameFeatureOp("users", "old", "age"),
        CastAttrOp("users", ("age",), DataType.INTEGER),
        DeleteFeatureOp("users", ("drop",)),
    ]

    plan, final_schema = build_fused_pipeline(ops, initial_schema=schema)
    assert plan.collection == "users"
    assert plan.logical_op_count == 4
    assert plan.pipeline_stage_count == 5  # ADD(1) + RENAME(2) + CAST(1) + DELETE(1)
    assert plan.update_operation_count == 1
    assert plan.upsert is False  # multi-op fused pipeline targets non-empty collections
    assert [t.operation_kind for t in plan.per_operation_translations] == [
        "ADD_ATTR",
        "RENAME",
        "CAST_ATTR",
        "DELETE",
    ]
    assert final_schema is not None
    assert set(final_schema.collections["users"].fields.keys()) == {"flag", "age"}
    assert final_schema.collections["users"].fields["age"].data_type == DataType.INTEGER


def test_single_add_attr_preserves_upsert_true() -> None:
    plan, _ = build_fused_pipeline([AddAttrOp("users", "x", DataType.INT, 1)])
    assert plan.upsert is True
    assert plan.pipeline_stage_count == 1


def test_fusion_rejections() -> None:
    @dataclass
    class FakeOp:
        collection: str = "users"

    with pytest.raises(FusionRejectionError, match="empty"):
        build_fused_pipeline([])

    with pytest.raises(FusionRejectionError, match="one collection"):
        build_fused_pipeline(
            [
                AddAttrOp("users", "a", DataType.INT, 1),
                AddAttrOp("orders", "b", DataType.INT, 2),
            ]
        )

    with pytest.raises(FusionRejectionError, match="Unsupported SCO"):
        build_fused_pipeline([FakeOp()])  # type: ignore[list-item]

    with pytest.raises(FusionRejectionError, match="Wildcard"):
        build_fused_pipeline([AddAttrOp("*", "a", DataType.INT, for_all=True)])

    with pytest.raises(FusionRejectionError, match="Variation"):
        build_fused_pipeline(
            [DeleteFeatureOp("users", ("a",), selector_variations=("1",))]
        )

    with pytest.raises(FusionRejectionError, match="Nested"):
        build_fused_pipeline([AddAttrOp("users", "addr.city", DataType.STRING)])

    with pytest.raises(FusionRejectionError, match="_id"):
        build_fused_pipeline([DeleteFeatureOp("users", ("_id",))])

    with pytest.raises(FusionRejectionError, match="Self-rename"):
        build_fused_pipeline([RenameFeatureOp("users", "a", "a")])

    with pytest.raises(FusionRejectionError, match="Timestamp"):
        build_fused_pipeline([CastAttrOp("users", ("a",), DataType.TIMESTAMP)])

    schema = LogicalSchema.from_dict("db", {"users": {"a": DataType.STRING}})
    with pytest.raises(FusionRejectionError, match="Logical schema validation"):
        build_fused_pipeline(
            [AddAttrOp("users", "a", DataType.STRING)], initial_schema=schema
        )

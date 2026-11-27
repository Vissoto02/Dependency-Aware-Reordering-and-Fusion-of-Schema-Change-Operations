"""Live MongoDB 8.0.38 correctness matrix comparing B1 sequential vs fused pipelines."""

from __future__ import annotations

import uuid
from typing import Any, Callable, Iterator

import pytest
from bson import ObjectId
from pymongo import MongoClient
from pymongo.collection import Collection
from pymongo.database import Database

from src.executor import MigrationExecutionError, SequentialExecutor
from src.fusion_feasibility import (
    ExperimentalFusionExecutor,
    FusionExecutionError,
    FusionRejectionError,
    build_fused_pipeline,
)
from src.generator import generate_mongodb_operation
from src.operations import (
    OMITTED,
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from src.schema import LogicalSchema
from src.types import DataType

MONGO_URI = "mongodb://127.0.0.1:27017"
TEST_DB_NAME = "sco_research_dev"


@pytest.fixture()
def mongo_db() -> Iterator[Database[Any]]:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        client.admin.command("ping")
        yield client[TEST_DB_NAME]
    finally:
        client.close()


@pytest.fixture()
def make_pair_collections(
    mongo_db: Database[Any],
) -> Iterator[Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]]]:
    """Create twin isolated collections for B1 vs Fused comparisons and clean both."""
    created: list[str] = []

    def _factory(
        prefix: str, docs: list[dict[str, Any]]
    ) -> tuple[Collection[Any], Collection[Any]]:
        tag = uuid.uuid4().hex[:10]
        c_b1_name = f"p23_b1_{prefix}_{tag}"
        c_fu_name = f"p23_fu_{prefix}_{tag}"
        created.extend([c_b1_name, c_fu_name])
        c_b1 = mongo_db[c_b1_name]
        c_fu = mongo_db[c_fu_name]
        if docs:
            c_b1.insert_many([dict(d) for d in docs])
            c_fu.insert_many([dict(d) for d in docs])
        else:
            mongo_db.create_collection(c_b1_name)
            mongo_db.create_collection(c_fu_name)
        return c_b1, c_fu

    try:
        yield _factory
    finally:
        for cname in created:
            mongo_db.drop_collection(cname)


def _retarget_ops(
    ops: list[SchemaChangeOperation], coll_name: str
) -> list[SchemaChangeOperation]:
    out: list[SchemaChangeOperation] = []
    for op in ops:
        if isinstance(op, AddAttrOp):
            out.append(
                AddAttrOp(
                    collection=coll_name,
                    attribute=op.attribute,
                    data_type=op.data_type,
                    default_value=op.default_value,
                )
            )
        elif isinstance(op, DeleteFeatureOp):
            out.append(DeleteFeatureOp(collection=coll_name, attributes=op.attributes))
        elif isinstance(op, RenameFeatureOp):
            out.append(
                RenameFeatureOp(
                    collection=coll_name,
                    source_attribute=op.source_attribute,
                    target_attribute=op.target_attribute,
                )
            )
        elif isinstance(op, CastAttrOp):
            out.append(
                CastAttrOp(
                    collection=coll_name,
                    attributes=op.attributes,
                    target_type=op.target_type,
                )
            )
    return out


def _schema_for(
    coll_name: str, fields: dict[str, DataType | None]
) -> LogicalSchema:
    return LogicalSchema.from_dict(TEST_DB_NAME, {coll_name: fields})


def assert_strict_doc_and_bson_match(
    coll: Collection[Any],
    expected_docs: list[dict[str, Any]],
    expected_bson_types: dict[str, dict[str, str]],
) -> list[dict[str, Any]]:
    actual_docs = list(coll.find().sort("_id", 1))
    expected_sorted = sorted(expected_docs, key=lambda d: d["_id"])
    assert len(actual_docs) == len(expected_sorted)
    assert [d["_id"] for d in actual_docs] == [d["_id"] for d in expected_sorted]

    for actual, expected in zip(actual_docs, expected_sorted):
        assert set(actual.keys()) == set(expected.keys())
        for key, exp_val in expected.items():
            act_val = actual[key]
            assert type(act_val) is type(exp_val), (
                f"Type mismatch _id={expected['_id']} key={key!r}: "
                f"{type(act_val).__name__} != {type(exp_val).__name__}"
            )
            assert act_val == exp_val

    all_fields: set[str] = set()
    for tmap in expected_bson_types.values():
        all_fields.update(tmap.keys())
    if all_fields:
        proj = {f: {"$type": f"${f}"} for f in all_fields}
        tdocs = list(coll.aggregate([{"$sort": {"_id": 1}}, {"$project": proj}]))
        for td in tdocs:
            for f, exp_t in expected_bson_types[td["_id"]].items():
                assert td[f] == exp_t, (
                    f"BSON $type mismatch _id={td['_id']} key={f!r}: "
                    f"{td[f]!r} != {exp_t!r}"
                )
    return actual_docs


def verify_b1_vs_fused_valid(
    mongo_db: Database[Any],
    c_b1: Collection[Any],
    c_fu: Collection[Any],
    initial_fields: dict[str, DataType | None],
    ops_template: list[SchemaChangeOperation],
    expected_docs: list[dict[str, Any]],
    expected_bson_types: dict[str, dict[str, str]],
    expected_final_fields: dict[str, DataType | None],
) -> None:
    ops_b1 = _retarget_ops(ops_template, c_b1.name)
    ops_fu = _retarget_ops(ops_template, c_fu.name)
    s_b1 = _schema_for(c_b1.name, initial_fields)
    s_fu = _schema_for(c_fu.name, initial_fields)

    res_b1 = SequentialExecutor(mongo_db).execute(s_b1, ops_b1)
    res_fu = ExperimentalFusionExecutor(mongo_db).execute(ops_fu, initial_schema=s_fu)

    assert len(res_b1.records) == len(ops_template)
    assert res_fu.plan.logical_op_count == len(ops_template)
    assert res_fu.plan.update_operation_count == 1

    docs_b1 = assert_strict_doc_and_bson_match(c_b1, expected_docs, expected_bson_types)
    docs_fu = assert_strict_doc_and_bson_match(c_fu, expected_docs, expected_bson_types)
    assert len(docs_b1) == len(docs_fu)

    assert res_fu.final_schema is not None
    b1_fields = {
        k: f.data_type for k, f in res_b1.final_schema.collections[c_b1.name].fields.items()
    }
    fu_fields = {
        k: f.data_type for k, f in res_fu.final_schema.collections[c_fu.name].fields.items()
    }
    assert b1_fields == expected_final_fields
    assert fu_fields == expected_final_fields


def test_combo_01_add_then_add_distinct_and_raw_duplicate(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    # 1A: Valid ADD a followed by ADD b (distinct fields, including $ literal and null)
    c_b1, c_fu = make_pair_collections("add_add", [{"_id": "d1", "base": "v"}])
    verify_b1_vs_fused_valid(
        mongo_db,
        c_b1,
        c_fu,
        {"base": DataType.STRING},
        [
            AddAttrOp("x", "tag", DataType.STRING, "$base"),
            AddAttrOp("x", "note", DataType.STRING, None),
            AddAttrOp("x", "cnt", DataType.INTEGER, OMITTED),
        ],
        [{"_id": "d1", "base": "v", "tag": "$base", "note": None, "cnt": 0}],
        {"d1": {"base": "string", "tag": "string", "note": "null", "cnt": "int"}},
        {"base": DataType.STRING, "tag": DataType.STRING, "note": DataType.STRING, "cnt": DataType.INTEGER},
    )

    # 1B: Raw duplicate ADD on same field (schema-less): later ADD overwrites earlier ADD
    r_b1, r_fu = make_pair_collections("raw_dup_add", [{"_id": "d1", "a": 1}])
    raw_ops = [
        AddAttrOp(r_b1.name, "a", DataType.INTEGER, 10),
        AddAttrOp(r_b1.name, "a", DataType.STRING, "final"),
    ]
    for op in raw_ops:
        cmd = generate_mongodb_operation(op)
        r_b1.update_many(cmd.filter_doc, cmd.update_spec, upsert=cmd.upsert)
    ExperimentalFusionExecutor(mongo_db).execute(
        _retarget_ops(raw_ops, r_fu.name), initial_schema=None
    )
    assert_strict_doc_and_bson_match(
        r_b1, [{"_id": "d1", "a": "final"}], {"d1": {"a": "string"}}
    )
    assert_strict_doc_and_bson_match(
        r_fu, [{"_id": "d1", "a": "final"}], {"d1": {"a": "string"}}
    )


def test_combo_02_add_then_cast(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    c_b1, c_fu = make_pair_collections("add_cast", [{"_id": "d1", "name": "alice"}])
    verify_b1_vs_fused_valid(
        mongo_db,
        c_b1,
        c_fu,
        {"name": DataType.STRING},
        [
            AddAttrOp("x", "age", DataType.STRING, "42"),
            CastAttrOp("x", ("age",), DataType.INTEGER),
        ],
        [{"_id": "d1", "name": "alice", "age": 42}],
        {"d1": {"name": "string", "age": "int"}},
        {"name": DataType.STRING, "age": DataType.INTEGER},
    )


def test_combo_03_add_then_rename(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    c_b1, c_fu = make_pair_collections("add_ren", [{"_id": "d1", "name": "alice"}])
    verify_b1_vs_fused_valid(
        mongo_db,
        c_b1,
        c_fu,
        {"name": DataType.STRING},
        [
            AddAttrOp("x", "tmp_score", DataType.DOUBLE, 9.5),
            RenameFeatureOp("x", "tmp_score", "score"),
        ],
        [{"_id": "d1", "name": "alice", "score": 9.5}],
        {"d1": {"name": "string", "score": "double", "tmp_score": "missing"}},
        {"name": DataType.STRING, "score": DataType.DOUBLE},
    )


def test_combo_04_rename_then_cast_with_null_and_missing(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    c_b1, c_fu = make_pair_collections(
        "ren_cast",
        [
            {"_id": "d1", "age_s": "25"},
            {"_id": "d2", "age_s": None},
            {"_id": "d3"},  # missing age_s
        ],
    )
    verify_b1_vs_fused_valid(
        mongo_db,
        c_b1,
        c_fu,
        {"age_s": DataType.STRING},
        [
            RenameFeatureOp("x", "age_s", "age"),
            CastAttrOp("x", ("age",), DataType.INTEGER),
        ],
        [
            {"_id": "d1", "age": 25},
            {"_id": "d2", "age": None},
            {"_id": "d3", "age": None},  # CAST materializes missing field as null
        ],
        {
            "d1": {"age": "int", "age_s": "missing"},
            "d2": {"age": "null", "age_s": "missing"},
            "d3": {"age": "null", "age_s": "missing"},
        },
        {"age": DataType.INTEGER},
    )


def test_combo_05_rename_then_delete(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    c_b1, c_fu = make_pair_collections(
        "ren_del",
        [
            {"_id": "d1", "keep": 1, "old": "abc"},
            {"_id": "d2", "keep": 2, "old": None},
            {"_id": "d3", "keep": 3},
        ],
    )
    verify_b1_vs_fused_valid(
        mongo_db,
        c_b1,
        c_fu,
        {"keep": DataType.INTEGER, "old": DataType.STRING},
        [
            RenameFeatureOp("x", "old", "mid"),
            DeleteFeatureOp("x", ("mid",)),
        ],
        [{"_id": "d1", "keep": 1}, {"_id": "d2", "keep": 2}, {"_id": "d3", "keep": 3}],
        {
            doc_id: {"keep": "int", "old": "missing", "mid": "missing"}
            for doc_id in ("d1", "d2", "d3")
        },
        {"keep": DataType.INTEGER},
    )


def test_combo_06_delete_then_add_same_field(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    c_b1, c_fu = make_pair_collections(
        "del_add",
        [
            {"_id": "d1", "status": "old", "other": 1},
            {"_id": "d2", "status": None, "other": 2},
            {"_id": "d3", "other": 3},
        ],
    )
    verify_b1_vs_fused_valid(
        mongo_db,
        c_b1,
        c_fu,
        {"status": DataType.STRING, "other": DataType.INTEGER},
        [
            DeleteFeatureOp("x", ("status",)),
            AddAttrOp("x", "status", DataType.DOUBLE, 1.5),
        ],
        [
            {"_id": "d1", "other": 1, "status": 1.5},
            {"_id": "d2", "other": 2, "status": 1.5},
            {"_id": "d3", "other": 3, "status": 1.5},
        ],
        {
            doc_id: {"other": "int", "status": "double"}
            for doc_id in ("d1", "d2", "d3")
        },
        {"other": DataType.INTEGER, "status": DataType.DOUBLE},
    )


def test_combo_07_consecutive_rename_chains_and_swap(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    # Linear chain: a -> b -> c
    c_b1, c_fu = make_pair_collections(
        "ren_chain",
        [{"_id": "d1", "a": 10}, {"_id": "d2", "a": None}, {"_id": "d3"}],
    )
    verify_b1_vs_fused_valid(
        mongo_db,
        c_b1,
        c_fu,
        {"a": DataType.INTEGER},
        [
            RenameFeatureOp("x", "a", "b"),
            RenameFeatureOp("x", "b", "c"),
        ],
        [{"_id": "d1", "c": 10}, {"_id": "d2", "c": None}, {"_id": "d3"}],
        {
            "d1": {"a": "missing", "b": "missing", "c": "int"},
            "d2": {"a": "missing", "b": "missing", "c": "null"},
            "d3": {"a": "missing", "b": "missing", "c": "missing"},
        },
        {"c": DataType.INTEGER},
    )

    # Swap via temporary name: a -> tmp, b -> a, tmp -> b
    s_b1, s_fu = make_pair_collections(
        "ren_swap",
        [
            {"_id": "d1", "a": 1, "b": "two"},
            {"_id": "d2", "a": None, "b": "only_b"},
            {"_id": "d3", "a": 3},
        ],
    )
    verify_b1_vs_fused_valid(
        mongo_db,
        s_b1,
        s_fu,
        {"a": DataType.INTEGER, "b": DataType.STRING},
        [
            RenameFeatureOp("x", "a", "tmp"),
            RenameFeatureOp("x", "b", "a"),
            RenameFeatureOp("x", "tmp", "b"),
        ],
        [
            {"_id": "d1", "a": "two", "b": 1},
            {"_id": "d2", "a": "only_b", "b": None},
            {"_id": "d3", "b": 3},
        ],
        {
            "d1": {"a": "string", "b": "int", "tmp": "missing"},
            "d2": {"a": "string", "b": "null", "tmp": "missing"},
            "d3": {"a": "missing", "b": "int", "tmp": "missing"},
        },
        {"a": DataType.STRING, "b": DataType.INTEGER},
    )


def test_combo_08_cast_then_cast_compatible(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    c_b1, c_fu = make_pair_collections(
        "cast_cast",
        [{"_id": "d1", "v": "12.9"}, {"_id": "d2", "v": None}, {"_id": "d3"}],
    )
    verify_b1_vs_fused_valid(
        mongo_db,
        c_b1,
        c_fu,
        {"v": DataType.STRING},
        [
            CastAttrOp("x", ("v",), DataType.DOUBLE),
            CastAttrOp("x", ("v",), DataType.INTEGER),
            CastAttrOp("x", ("v",), DataType.STRING),
        ],
        [{"_id": "d1", "v": "12"}, {"_id": "d2", "v": None}, {"_id": "d3", "v": None}],
        {"d1": {"v": "string"}, "d2": {"v": "null"}, "d3": {"v": "null"}},
        {"v": DataType.STRING},
    )


def test_combo_09_independent_operations_different_fields(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    c_b1, c_fu = make_pair_collections(
        "indep",
        [{"_id": "d1", "f_del": True, "f_ren": "hi", "f_cast": "10"}],
    )
    verify_b1_vs_fused_valid(
        mongo_db,
        c_b1,
        c_fu,
        {"f_del": DataType.BOOL, "f_ren": DataType.STRING, "f_cast": DataType.STRING},
        [
            AddAttrOp("x", "f_add", DataType.INT, 5),
            DeleteFeatureOp("x", ("f_del",)),
            RenameFeatureOp("x", "f_ren", "f_ren_new"),
            CastAttrOp("x", ("f_cast",), DataType.DOUBLE),
        ],
        [{"_id": "d1", "f_ren_new": "hi", "f_cast": 10.0, "f_add": 5}],
        {
            "d1": {
                "f_add": "int",
                "f_del": "missing",
                "f_ren_new": "string",
                "f_cast": "double",
            }
        },
        {
            "f_add": DataType.INT,
            "f_ren_new": DataType.STRING,
            "f_cast": DataType.DOUBLE,
        },
    )


def test_combo_10_mixed_all_four_scos_and_supported_conversions(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    oid = ObjectId("650000000000000000000123")
    c_b1, c_fu = make_pair_collections(
        "mixed",
        [
            {
                "_id": "d1",
                "raw_id": str(oid),
                "active_num": 1,
                "legacy": "drop",
                "temp": "old",
            },
            {
                "_id": "d2",
                "raw_id": str(oid),
                "active_num": 0,
                "temp": None,
            },
        ],
    )
    verify_b1_vs_fused_valid(
        mongo_db,
        c_b1,
        c_fu,
        {
            "raw_id": DataType.STRING,
            "active_num": DataType.INTEGER,
            "legacy": DataType.STRING,
            "temp": DataType.STRING,
        },
        [
            AddAttrOp("x", "dollar_def", DataType.STRING, "$temp"),
            CastAttrOp("x", ("raw_id",), DataType.IDENTIFIER),
            CastAttrOp("x", ("active_num",), DataType.BOOL),
            RenameFeatureOp("x", "temp", "notes"),
            DeleteFeatureOp("x", ("legacy",)),
            AddAttrOp("x", "legacy", DataType.INTEGER, 0),
        ],
        [
            {
                "_id": "d1",
                "raw_id": oid,
                "active_num": True,
                "dollar_def": "$temp",
                "notes": "old",
                "legacy": 0,
            },
            {
                "_id": "d2",
                "raw_id": oid,
                "active_num": False,
                "dollar_def": "$temp",
                "notes": None,
                "legacy": 0,
            },
        ],
        {
            "d1": {
                "raw_id": "objectId",
                "active_num": "bool",
                "dollar_def": "string",
                "notes": "string",
                "legacy": "int",
            },
            "d2": {
                "raw_id": "objectId",
                "active_num": "bool",
                "dollar_def": "string",
                "notes": "null",
                "legacy": "int",
            },
        },
        {
            "raw_id": DataType.IDENTIFIER,
            "active_num": DataType.BOOL,
            "dollar_def": DataType.STRING,
            "notes": DataType.STRING,
            "legacy": DataType.INTEGER,
        },
    )


def test_raw_rename_existing_destination_edge_cases(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    """Verify raw RENAME destination preservation/overwrite without logical validator."""
    docs = [
        {"_id": "1_src_overwrites_dst", "src": "new", "dst": "old"},
        {"_id": "2_src_missing_keeps_dst", "dst": "keep_val"},
        {"_id": "3_src_missing_keeps_dst_null", "dst": None},
        {"_id": "4_src_null_overwrites_dst", "src": None, "dst": "old"},
        {"_id": "5_both_missing", "other": 1},
    ]
    c_b1, c_fu = make_pair_collections("raw_ren_dst", docs)

    cmd = generate_mongodb_operation(RenameFeatureOp(c_b1.name, "src", "dst"))
    c_b1.update_many(cmd.filter_doc, cmd.update_spec, upsert=cmd.upsert)
    ExperimentalFusionExecutor(mongo_db).execute(
        [RenameFeatureOp(c_fu.name, "src", "dst")], initial_schema=None
    )

    expected_docs = [
        {"_id": "1_src_overwrites_dst", "dst": "new"},
        {"_id": "2_src_missing_keeps_dst", "dst": "keep_val"},
        {"_id": "3_src_missing_keeps_dst_null", "dst": None},
        {"_id": "4_src_null_overwrites_dst", "dst": None},
        {"_id": "5_both_missing", "other": 1},
    ]
    expected_types = {
        "1_src_overwrites_dst": {"src": "missing", "dst": "string"},
        "2_src_missing_keeps_dst": {"src": "missing", "dst": "string"},
        "3_src_missing_keeps_dst_null": {"src": "missing", "dst": "null"},
        "4_src_null_overwrites_dst": {"src": "missing", "dst": "null"},
        "5_both_missing": {"src": "missing", "dst": "missing"},
    }
    assert_strict_doc_and_bson_match(c_b1, expected_docs, expected_types)
    assert_strict_doc_and_bson_match(c_fu, expected_docs, expected_types)


def test_invalid_cast_failure_semantics_differ_from_b1(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    """Demonstrate that failure-behavior equivalence is NOT claimed when CAST fails."""
    docs = [
        {"_id": "d1", "raw_num": "10"},
        {"_id": "d2", "raw_num": "bad_value"},
    ]
    c_b1, c_fu = make_pair_collections("fail_cast", docs)

    ops_b1 = [
        AddAttrOp(c_b1.name, "step1", DataType.BOOL, True),
        CastAttrOp(c_b1.name, ("raw_num",), DataType.INTEGER),
    ]
    ops_fu = _retarget_ops(ops_b1, c_fu.name)

    with pytest.raises(MigrationExecutionError) as b1_err:
        SequentialExecutor(mongo_db).execute(
            _schema_for(c_b1.name, {"raw_num": DataType.STRING}), ops_b1
        )
    assert b1_err.value.failed_index == 1

    with pytest.raises(FusionExecutionError):
        ExperimentalFusionExecutor(mongo_db).execute(
            ops_fu, initial_schema=_schema_for(c_fu.name, {"raw_num": DataType.STRING})
        )

    # In B1, pass 1 completed on BOTH d1 and d2 before pass 2 failed.
    assert c_b1.find_one({"_id": "d2"})["step1"] is True
    # In Fused, d2 failed inside the single pipeline stage sequence and did NOT receive step1.
    assert "step1" not in c_fu.find_one({"_id": "d2"})


def test_fusion_rejects_empty_and_nonexistent_collection(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    c_empty, _ = make_pair_collections("empty_fu", [])
    executor = ExperimentalFusionExecutor(mongo_db)

    with pytest.raises(FusionRejectionError, match="empty"):
        executor.execute([AddAttrOp(c_empty.name, "a", DataType.INT, 1)])

    with pytest.raises(FusionRejectionError, match="does not exist in MongoDB"):
        executor.execute([AddAttrOp("nonexistent_coll_p23", "a", DataType.INT, 1)])

    # Multi-collection rejection
    with pytest.raises(FusionRejectionError, match="one collection"):
        build_fused_pipeline(
            [
                AddAttrOp("coll_a", "x", DataType.INT, 1),
                AddAttrOp("coll_b", "y", DataType.INT, 2),
            ]
        )


def test_bson_field_ordering_differs_when_delete_add_follows_new_field(
    mongo_db: Database[Any],
    make_pair_collections: Callable[[str, list[dict[str, Any]]], tuple[Collection[Any], Collection[Any]]],
) -> None:
    """Document empirical BSON field-order difference between B1 and fused pipeline.

    Logical document equality (keys, values, BSON types) holds, but top-level
    BSON key ordering can differ when an existing field is deleted and re-added
    after another field is added in the same pipeline.
    """
    c_b1, c_fu = make_pair_collections(
        "key_ord_diff",
        [{"_id": "d1", "legacy": "old", "other": 1}],
    )
    ops_tpl = [
        AddAttrOp("x", "new_f", DataType.STRING, "hi"),
        DeleteFeatureOp("x", ("legacy",)),
        AddAttrOp("x", "legacy", DataType.INTEGER, 0),
    ]
    init_fields = {"legacy": DataType.STRING, "other": DataType.INTEGER}

    SequentialExecutor(mongo_db).execute(
        _schema_for(c_b1.name, init_fields), _retarget_ops(ops_tpl, c_b1.name)
    )
    ExperimentalFusionExecutor(mongo_db).execute(
        _retarget_ops(ops_tpl, c_fu.name),
        initial_schema=_schema_for(c_fu.name, init_fields),
    )

    doc_b1 = c_b1.find_one({"_id": "d1"})
    doc_fu = c_fu.find_one({"_id": "d1"})
    assert doc_b1 == doc_fu == {"_id": "d1", "other": 1, "new_f": "hi", "legacy": 0}
    assert list(doc_b1.keys()) == ["_id", "other", "new_f", "legacy"]
    assert list(doc_fu.keys()) == ["_id", "legacy", "other", "new_f"]

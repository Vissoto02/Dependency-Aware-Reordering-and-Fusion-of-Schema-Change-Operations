"""Integration tests against local MongoDB 8.0.38 for Phase 2.2 B1 operations."""

from __future__ import annotations

import uuid
from typing import Any, Callable, Iterator

import pytest
from bson import ObjectId
from pymongo import MongoClient
from pymongo.collection import Collection
from pymongo.database import Database
from pymongo.errors import OperationFailure

from src.executor import MigrationExecutionError, SequentialExecutor
from src.generator import generate_mongodb_operation
from src.operations import (
    OMITTED,
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
)
from src.schema import LogicalSchema, SchemaValidationError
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
def make_isolated_collection(
    mongo_db: Database[Any],
) -> Iterator[Callable[[str, list[dict[str, Any]]], Collection[Any]]]:
    """Create uniquely named disposable collections and drop only those collections."""
    created: list[str] = []

    def _factory(prefix: str, docs: list[dict[str, Any]]) -> Collection[Any]:
        coll_name = f"p22_{prefix}_{uuid.uuid4().hex[:12]}"
        created.append(coll_name)
        coll = mongo_db[coll_name]
        if docs:
            coll.insert_many(docs)
        else:
            mongo_db.create_collection(coll_name)
        return coll

    try:
        yield _factory
    finally:
        for coll_name in created:
            mongo_db.drop_collection(coll_name)


def assert_collection_state(
    coll: Collection[Any],
    expected_docs: list[dict[str, Any]],
    expected_bson_types: dict[str, dict[str, str]],
) -> None:
    """Verify exact docs, field presence/absence, Python types, and server BSON $type."""
    actual_docs = list(coll.find().sort("_id", 1))
    expected_sorted = sorted(expected_docs, key=lambda d: d["_id"])

    assert len(actual_docs) == len(expected_sorted)
    assert [d["_id"] for d in actual_docs] == [d["_id"] for d in expected_sorted]

    for actual, expected in zip(actual_docs, expected_sorted):
        assert set(actual.keys()) == set(expected.keys()), (
            f"Key mismatch for _id={expected['_id']}: "
            f"actual={set(actual.keys())} vs expected={set(expected.keys())}"
        )
        for key, exp_val in expected.items():
            act_val = actual[key]
            assert type(act_val) is type(exp_val), (
                f"Python type mismatch for _id={expected['_id']} field={key!r}: "
                f"{type(act_val).__name__} != {type(exp_val).__name__}"
            )
            assert act_val == exp_val, (
                f"Value mismatch for _id={expected['_id']} field={key!r}: "
                f"{act_val!r} != {exp_val!r}"
            )

    # Independently verify server-side BSON $type for each field
    all_fields: set[str] = set()
    for type_map in expected_bson_types.values():
        all_fields.update(type_map.keys())
    if all_fields:
        project_stage = {f: {"$type": f"${f}"} for f in all_fields}
        type_docs = list(
            coll.aggregate([{"$sort": {"_id": 1}}, {"$project": project_stage}])
        )
        for tdoc in type_docs:
            doc_id = tdoc["_id"]
            for f, exp_bson_type in expected_bson_types[doc_id].items():
                assert tdoc[f] == exp_bson_type, (
                    f"BSON $type mismatch for _id={doc_id} field={f!r}: "
                    f"{tdoc[f]!r} != {exp_bson_type!r}"
                )


def test_add_attr_explicit_deterministic_defaults(
    mongo_db: Database[Any],
    make_isolated_collection: Callable[[str, list[dict[str, Any]]], Collection[Any]],
) -> None:
    coll = make_isolated_collection(
        "add_exp",
        [{"_id": "d1", "name": "alice"}, {"_id": "d2", "name": "bob"}],
    )
    oid = ObjectId("650000000000000000000001")
    schema = LogicalSchema.from_dict(TEST_DB_NAME, {coll.name: {"name": DataType.STRING}})
    ops = [
        AddAttrOp(coll.name, "count", DataType.INTEGER, 7),
        AddAttrOp(coll.name, "ratio", DataType.DOUBLE, 2.5),
        AddAttrOp(coll.name, "active", DataType.BOOLEAN, True),
        AddAttrOp(coll.name, "dollar_lit", DataType.STRING, "$name"),
        AddAttrOp(coll.name, "ref_oid", DataType.IDENTIFIER, oid),
        AddAttrOp(coll.name, "tags", DataType.LIST, ["a", "$b"]),
        AddAttrOp(coll.name, "meta", DataType.MAP, {"$notOp": 1}),
        AddAttrOp(coll.name, "note", DataType.STRING, None),
    ]

    result = SequentialExecutor(mongo_db).execute(schema, ops)
    assert result.applied is True
    assert len(result.records) == len(ops)
    assert all(r.matched_count == 2 and r.modified_count == 2 and r.upserted_count == 0 for r in result.records)

    expected_fields = {
        "count": 7,
        "ratio": 2.5,
        "active": True,
        "dollar_lit": "$name",
        "ref_oid": oid,
        "tags": ["a", "$b"],
        "meta": {"$notOp": 1},
        "note": None,
    }
    expected_docs = [
        {"_id": "d1", "name": "alice", **expected_fields},
        {"_id": "d2", "name": "bob", **expected_fields},
    ]
    expected_types = {
        doc_id: {
            "name": "string",
            "count": "int",
            "ratio": "double",
            "active": "bool",
            "dollar_lit": "string",
            "ref_oid": "objectId",
            "tags": "array",
            "meta": "object",
            "note": "null",
        }
        for doc_id in ("d1", "d2")
    }
    assert_collection_state(coll, expected_docs, expected_types)


def test_add_attr_implicit_defaults(
    mongo_db: Database[Any],
    make_isolated_collection: Callable[[str, list[dict[str, Any]]], Collection[Any]],
) -> None:
    coll = make_isolated_collection("add_imp", [{"_id": "d1", "base": "x"}])
    schema = LogicalSchema.from_dict(TEST_DB_NAME, {coll.name: {"base": DataType.STRING}})
    ops = [
        AddAttrOp(coll.name, "a_int", DataType.INTEGER, OMITTED),
        AddAttrOp(coll.name, "a_num", DataType.NUMBER, OMITTED),
        AddAttrOp(coll.name, "a_dbl", DataType.DOUBLE, OMITTED),
        AddAttrOp(coll.name, "a_bool", DataType.BOOL, OMITTED),
        AddAttrOp(coll.name, "a_str", DataType.STRING, OMITTED),
        AddAttrOp(coll.name, "a_null", DataType.NULL, OMITTED),
        AddAttrOp(coll.name, "a_untyped", None, OMITTED),
        AddAttrOp(coll.name, "a_list", DataType.LIST, OMITTED),
        AddAttrOp(coll.name, "a_map", DataType.MAP, OMITTED),
    ]

    SequentialExecutor(mongo_db).execute(schema, ops)
    assert_collection_state(
        coll,
        [
            {
                "_id": "d1",
                "base": "x",
                "a_int": 0,
                "a_num": 0,
                "a_dbl": 0.0,
                "a_bool": False,
                "a_str": "",
                "a_null": None,
                "a_untyped": None,
                "a_list": [],
                "a_map": {},
            }
        ],
        {
            "d1": {
                "a_int": "int",
                "a_num": "int",
                "a_dbl": "double",
                "a_bool": "bool",
                "a_str": "string",
                "a_null": "null",
                "a_untyped": "null",
                "a_list": "array",
                "a_map": "object",
            }
        },
    )


def test_delete_existing_and_missing_fields(
    mongo_db: Database[Any],
    make_isolated_collection: Callable[[str, list[dict[str, Any]]], Collection[Any]],
) -> None:
    coll = make_isolated_collection(
        "del",
        [
            {"_id": "d1", "keep": 1, "drop1": "x", "drop2": True},
            {"_id": "d2", "keep": 2},
        ],
    )
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {
            coll.name: {
                "keep": DataType.INTEGER,
                "drop1": DataType.STRING,
                "drop2": DataType.BOOLEAN,
            }
        },
    )

    result = SequentialExecutor(mongo_db).execute(
        schema, [DeleteFeatureOp(coll.name, ("drop1", "drop2"))]
    )
    assert result.records[0].matched_count == 2
    assert result.records[0].modified_count == 1
    assert set(result.final_schema.collections[coll.name].fields.keys()) == {"keep"}

    assert_collection_state(
        coll,
        [{"_id": "d1", "keep": 1}, {"_id": "d2", "keep": 2}],
        {
            "d1": {"keep": "int", "drop1": "missing", "drop2": "missing"},
            "d2": {"keep": "int", "drop1": "missing", "drop2": "missing"},
        },
    )


def test_rename_existing_and_missing_fields(
    mongo_db: Database[Any],
    make_isolated_collection: Callable[[str, list[dict[str, Any]]], Collection[Any]],
) -> None:
    coll = make_isolated_collection(
        "ren",
        [
            {"_id": "d1", "old_score": 9.5},
            {"_id": "d2", "other": "ok"},
        ],
    )
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {coll.name: {"old_score": DataType.DOUBLE, "other": DataType.STRING}},
    )

    result = SequentialExecutor(mongo_db).execute(
        schema, [RenameFeatureOp(coll.name, "old_score", "new_score")]
    )
    assert result.records[0].matched_count == 2
    assert result.records[0].modified_count == 1
    assert result.final_schema.collections[coll.name].fields["new_score"].data_type == DataType.DOUBLE
    assert not result.final_schema.collections[coll.name].has_field("old_score")

    assert_collection_state(
        coll,
        [{"_id": "d1", "new_score": 9.5}, {"_id": "d2", "other": "ok"}],
        {
            "d1": {"new_score": "double", "old_score": "missing"},
            "d2": {"new_score": "missing", "other": "string"},
        },
    )


def test_cast_string_to_int_and_int_to_string(
    mongo_db: Database[Any],
    make_isolated_collection: Callable[[str, list[dict[str, Any]]], Collection[Any]],
) -> None:
    coll = make_isolated_collection(
        "cast_si",
        [{"_id": "d1", "age_s": "42", "rank_i": 7}],
    )
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {coll.name: {"age_s": DataType.STRING, "rank_i": DataType.INTEGER}},
    )

    result = SequentialExecutor(mongo_db).execute(
        schema,
        [
            CastAttrOp(coll.name, ("age_s",), DataType.INTEGER),
            CastAttrOp(coll.name, ("rank_i",), DataType.STRING),
        ],
    )
    assert result.final_schema.collections[coll.name].fields["age_s"].data_type == DataType.INTEGER
    assert result.final_schema.collections[coll.name].fields["rank_i"].data_type == DataType.STRING

    assert_collection_state(
        coll,
        [{"_id": "d1", "age_s": 42, "rank_i": "7"}],
        {"d1": {"age_s": "int", "rank_i": "string"}},
    )


def test_cast_primitives_null_and_missing_materialization(
    mongo_db: Database[Any],
    make_isolated_collection: Callable[[str, list[dict[str, Any]]], Collection[Any]],
) -> None:
    oid = ObjectId("650000000000000000000099")
    coll = make_isolated_collection(
        "cast_misc",
        [
            {
                "_id": "d1",
                "s_dbl": "12.5",
                "i_bool": 0,
                "b_int": True,
                "s_oid": str(oid),
                "oid_s": oid,
                "null_f": None,
                "opt_f": "15",
            },
            {
                "_id": "d2",
                "s_dbl": "3.0",
                "i_bool": 1,
                "b_int": False,
                "s_oid": str(oid),
                "oid_s": oid,
                "null_f": None,
                # opt_f is intentionally MISSING in d2
            },
        ],
    )
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {
            coll.name: {
                "s_dbl": DataType.STRING,
                "i_bool": DataType.INTEGER,
                "b_int": DataType.BOOLEAN,
                "s_oid": DataType.STRING,
                "oid_s": DataType.IDENTIFIER,
                "null_f": DataType.NULL,
                "opt_f": DataType.STRING,
            }
        },
    )

    ops = [
        CastAttrOp(coll.name, ("s_dbl",), DataType.DOUBLE),
        CastAttrOp(coll.name, ("i_bool",), DataType.BOOL),
        CastAttrOp(coll.name, ("b_int",), DataType.INT),
        CastAttrOp(coll.name, ("s_oid",), DataType.IDENTIFIER),
        CastAttrOp(coll.name, ("oid_s",), DataType.STRING),
        CastAttrOp(coll.name, ("null_f", "opt_f"), DataType.NUMBER),
    ]
    SequentialExecutor(mongo_db).execute(schema, ops)

    # Note: opt_f in d2 was MISSING and $convert without onNull materializes it as None (null)!
    assert_collection_state(
        coll,
        [
            {
                "_id": "d1",
                "s_dbl": 12.5,
                "i_bool": False,
                "b_int": 1,
                "s_oid": oid,
                "oid_s": str(oid),
                "null_f": None,
                "opt_f": 15,
            },
            {
                "_id": "d2",
                "s_dbl": 3.0,
                "i_bool": True,
                "b_int": 0,
                "s_oid": oid,
                "oid_s": str(oid),
                "null_f": None,
                "opt_f": None,
            },
        ],
        {
            "d1": {
                "s_dbl": "double",
                "i_bool": "bool",
                "b_int": "int",
                "s_oid": "objectId",
                "oid_s": "string",
                "null_f": "null",
                "opt_f": "int",
            },
            "d2": {
                "s_dbl": "double",
                "i_bool": "bool",
                "b_int": "int",
                "s_oid": "objectId",
                "oid_s": "string",
                "null_f": "null",
                "opt_f": "null",
            },
        },
    )


def test_sequential_dependent_chain_and_multiple_collections(
    mongo_db: Database[Any],
    make_isolated_collection: Callable[[str, list[dict[str, Any]]], Collection[Any]],
) -> None:
    users = make_isolated_collection(
        "users",
        [{"_id": "u1", "years": "30", "legacy": "x"}],
    )
    orders = make_isolated_collection(
        "orders",
        [{"_id": "o1", "amount": "99.5"}],
    )
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {
            users.name: {"years": DataType.STRING, "legacy": DataType.STRING},
            orders.name: {"amount": DataType.STRING},
        },
    )
    ops = [
        AddAttrOp(users.name, "status_code", DataType.STRING, "1"),
        RenameFeatureOp(users.name, "status_code", "status_num"),
        CastAttrOp(users.name, ("status_num", "years"), DataType.INTEGER),
        CastAttrOp(orders.name, ("amount",), DataType.DOUBLE),
        DeleteFeatureOp(users.name, ("legacy",)),
        AddAttrOp(orders.name, "currency", DataType.STRING, "USD"),
    ]

    result = SequentialExecutor(mongo_db).execute(schema, ops)
    assert len(result.records) == 6
    assert set(result.final_schema.collections[users.name].fields.keys()) == {
        "years",
        "status_num",
    }
    assert set(result.final_schema.collections[orders.name].fields.keys()) == {
        "amount",
        "currency",
    }

    assert_collection_state(
        users,
        [{"_id": "u1", "years": 30, "status_num": 1}],
        {"u1": {"years": "int", "status_num": "int", "legacy": "missing"}},
    )
    assert_collection_state(
        orders,
        [{"_id": "o1", "amount": 99.5, "currency": "USD"}],
        {"o1": {"amount": "double", "currency": "string"}},
    )


def test_empty_and_nonexistent_collection_rejected(
    mongo_db: Database[Any],
    make_isolated_collection: Callable[[str, list[dict[str, Any]]], Collection[Any]],
) -> None:
    empty_coll = make_isolated_collection("empty", [])
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {
            empty_coll.name: {"a": DataType.STRING},
            "does_not_exist_in_db": {"a": DataType.STRING},
        },
    )
    executor = SequentialExecutor(mongo_db)

    with pytest.raises(SchemaValidationError, match="empty"):
        executor.execute(schema, [AddAttrOp(empty_coll.name, "b", DataType.INT)])
    assert empty_coll.count_documents({}) == 0

    with pytest.raises(SchemaValidationError, match="does not exist in MongoDB"):
        executor.execute(
            schema, [AddAttrOp("does_not_exist_in_db", "b", DataType.INT)]
        )


def test_invalid_cast_stops_execution_without_rollback(
    mongo_db: Database[Any],
    make_isolated_collection: Callable[[str, list[dict[str, Any]]], Collection[Any]],
) -> None:
    coll = make_isolated_collection(
        "fail_cast",
        [{"_id": "d1", "age": "not_an_int", "keep": "yes"}],
    )
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {coll.name: {"age": DataType.STRING, "keep": DataType.STRING}},
    )
    ops = [
        AddAttrOp(coll.name, "step0_done", DataType.BOOLEAN, True),
        CastAttrOp(coll.name, ("age",), DataType.INTEGER),
        DeleteFeatureOp(coll.name, ("keep",)),
    ]

    with pytest.raises(MigrationExecutionError) as exc_info:
        SequentialExecutor(mongo_db).execute(schema, ops)

    err = exc_info.value
    assert err.failed_index == 1
    assert err.rolled_back is False
    assert len(err.completed_records) == 1

    # Step 0 persisted, step 1 failed, step 2 never ran
    assert_collection_state(
        coll,
        [{"_id": "d1", "age": "not_an_int", "keep": "yes", "step0_done": True}],
        {"d1": {"age": "string", "keep": "string", "step0_done": "bool"}},
    )


def test_raw_mongodb_edge_cases_separate_from_valid_migrations(
    mongo_db: Database[Any],
    make_isolated_collection: Callable[[str, list[dict[str, Any]]], Collection[Any]],
) -> None:
    # 1. Raw ADD ATTR overwrites existing field values
    coll_dup = make_isolated_collection("raw_dup", [{"_id": "d1", "x": "original"}])
    cmd_dup = generate_mongodb_operation(AddAttrOp(coll_dup.name, "x", DataType.STRING, "overwritten"))
    coll_dup.update_many(cmd_dup.filter_doc, cmd_dup.update_spec, upsert=cmd_dup.upsert)
    assert coll_dup.find_one({"_id": "d1"})["x"] == "overwritten"

    # 2. Raw ADD ATTR with upsert=True on empty collection inserts 1 synthetic document
    coll_empty = make_isolated_collection("raw_empty", [])
    cmd_empty = generate_mongodb_operation(AddAttrOp(coll_empty.name, "k", DataType.INT, 5))
    res = coll_empty.update_many(cmd_empty.filter_doc, cmd_empty.update_spec, upsert=cmd_empty.upsert)
    assert res.upserted_id is not None
    assert coll_empty.count_documents({}) == 1
    assert coll_empty.find_one({"_id": res.upserted_id})["k"] == 5

    # 3. Raw RENAME overwrites existing destination field in MongoDB
    coll_ren = make_isolated_collection("raw_ren", [{"_id": "d1", "src": 10, "dst": 99}])
    cmd_ren = generate_mongodb_operation(RenameFeatureOp(coll_ren.name, "src", "dst"))
    coll_ren.update_many(cmd_ren.filter_doc, cmd_ren.update_spec, upsert=cmd_ren.upsert)
    doc_ren = coll_ren.find_one({"_id": "d1"})
    assert "src" not in doc_ren and doc_ren["dst"] == 10

    # 4. Raw CAST with Orion BSON code 17 (Timestamp) fails on MongoDB 8.0.38
    coll_ts = make_isolated_collection("raw_ts", [{"_id": "d1", "ts": "2026-01-01"}])
    cmd_ts = generate_mongodb_operation(
        CastAttrOp(coll_ts.name, ("ts",), DataType.TIMESTAMP),
        allow_unverified_bson_codes=True,
    )
    with pytest.raises(OperationFailure) as ts_exc:
        coll_ts.update_many(cmd_ts.filter_doc, cmd_ts.update_spec, upsert=cmd_ts.upsert)
    assert ts_exc.value.code == 241

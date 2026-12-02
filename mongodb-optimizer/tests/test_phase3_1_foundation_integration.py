"""Live MongoDB 8.0.38 Phase 3.1 foundation regression integration tests (G5)."""

from __future__ import annotations

import uuid
from typing import Any, Callable, Iterator

import pytest
from bson import Binary, Decimal128, Int64, ObjectId, Timestamp
from pymongo import MongoClient
from pymongo.database import Database

from src.bson_equivalence import (
    assert_equivalent_states,
    read_collection_documents,
)
from src.dependency import verify_dependency_order_preserved
from src.executor import SequentialExecutor
from src.feasibility_configs import FeasibilityConfig, execute_configuration
from src.fusion_feasibility import ExperimentalFusionExecutor
from src.operations import (
    OMITTED,
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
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
def isolated_sandbox(
    mongo_db: Database[Any],
) -> Iterator[Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]]]:
    """Create disposable per-test collections and drop only those collections."""
    created: list[str] = []

    def _create(datasets: dict[str, list[dict[str, Any]]]) -> dict[str, str]:
        tag = uuid.uuid4().hex[:10]
        mapping: dict[str, str] = {}
        for logical_name, docs in datasets.items():
            phys = f"p31_{logical_name}_{tag}"
            created.append(phys)
            mapping[logical_name] = phys
            mongo_db[phys].insert_many([dict(d) for d in docs])
        return mapping

    try:
        yield _create
    finally:
        for cname in created:
            mongo_db.drop_collection(cname)


def _retarget(
    ops: list[SchemaChangeOperation], coll_map: dict[str, str]
) -> list[SchemaChangeOperation]:
    """Retarget logical collection names while preserving object aliasing across duplicates."""
    out: list[SchemaChangeOperation] = []
    cache: dict[int, SchemaChangeOperation] = {}
    for op in ops:
        op_id = id(op)
        if op_id in cache:
            out.append(cache[op_id])
            continue
        target = coll_map[op.collection]
        retargeted: SchemaChangeOperation
        if isinstance(op, AddAttrOp):
            retargeted = AddAttrOp(target, op.attribute, op.data_type, op.default_value)
        elif isinstance(op, DeleteFeatureOp):
            retargeted = DeleteFeatureOp(target, op.attributes)
        elif isinstance(op, RenameFeatureOp):
            retargeted = RenameFeatureOp(target, op.source_attribute, op.target_attribute)
        elif isinstance(op, CastAttrOp):
            retargeted = CastAttrOp(target, op.attributes, op.target_type)
        else:
            raise TypeError(f"Unsupported operation in _retarget: {type(op).__name__}")
        cache[op_id] = retargeted
        out.append(retargeted)
    return out


def test_g5_live_repeated_occurrence_aliasing_and_oracle(
    mongo_db: Database[Any],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    datasets = {
        "C": [{"_id": {"org": 1, "seq": 10}, "a": "42", "extra.raw": 99}],
        "U": [{"_id": "u1", "keep": Int64(2**40)}],
    }
    schema_spec = {"C": {"a": DataType.STRING}, "U": {"keep": DataType.INTEGER}}
    reused_cast = CastAttrOp("C", ("a",), DataType.INT)
    ops_tpl: list[SchemaChangeOperation] = [
        reused_cast,
        AddAttrOp("U", "added", DataType.INT, 7),
        reused_cast,
    ]

    expected_docs = {
        "C": [{"_id": {"org": 1, "seq": 10}, "a": 42, "extra.raw": 99}],
        "U": [{"_id": "u1", "keep": Int64(2**40), "added": 7}],
    }
    expected_final_spec = {
        "C": {"a": DataType.INT},
        "U": {"keep": DataType.INTEGER, "added": DataType.INT},
    }

    for cfg in FeasibilityConfig:
        cmap = isolated_sandbox(datasets)
        ops = _retarget(ops_tpl, cmap)
        assert ops[0] is ops[2]
        schema = LogicalSchema.from_dict(
            TEST_DB_NAME, {cmap[k]: v for k, v in schema_spec.items()}
        )
        res = execute_configuration(mongo_db, cfg, ops, schema)
        assert res.plan.graph is not None
        verify_dependency_order_preserved(res.plan.graph, res.plan.planned_occurrences)

        actual_docs = {
            logical_c: read_collection_documents(mongo_db, cmap[logical_c])
            for logical_c in datasets
        }
        exp_schema = LogicalSchema.from_dict(
            TEST_DB_NAME, {cmap[k]: v for k, v in expected_final_spec.items()}
        )
        assert_equivalent_states(
            left_docs_by_coll=actual_docs,
            right_docs_by_coll={k: expected_docs[k] for k in datasets},
            left_schema=res.plan.final_schema,
            right_schema=exp_schema,
            initial_docs_by_coll=datasets,
            touched_fields_by_coll={"C": {"a"}, "U": {"added"}},
            target_collections=tuple(cmap.values()),
        )


def test_g5_live_nested_defaults_untouched_types_and_rename_edge_cases(
    mongo_db: Database[Any],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    oid = ObjectId("650000000000000000000abc")
    init_docs = {
        "docs": [
            {
                "_id": {"tenant": "t1", "id": 1},
                "src_null": None,
                "untouched_sub": {"z": 1, "a": 2},
                "untouched_arr": [10, 20, 30],
                "untouched_ts": Timestamp(1700000000, 1),
                "untouched_bin": Binary(b"\x01\x02", 4),
                "untouched_dec": Decimal128("12.30"),
                "untouched_i64": Int64(5),
                "legacy.dotted": "preserved",
                "$raw_dollar": "untouched",
            },
            {
                "_id": {"tenant": "t1", "id": 2},
                "untouched_sub": {"z": 9, "a": 8},
                "untouched_arr": [1, 2],
                "dst_null": "existing_physical",
            },
        ]
    }
    schema_spec = {"docs": {"src_null": DataType.STRING}}
    ops_tpl: list[SchemaChangeOperation] = [
        RenameFeatureOp("docs", "src_null", "dst_null"),
        AddAttrOp(
            "docs",
            "nested_cfg",
            DataType.MAP,
            {
                "big_i64": 2**40,
                "zero_neg": -0.0,
                "zero_pos": 0.0,
                "ref": oid,
                "items": [1, Int64(2), "x"],
            },
        ),
        AddAttrOp("docs", "ordered_set", DataType.SET, ["second", "first"]),
        AddAttrOp("docs", "ts_null", DataType.TIMESTAMP, None),
    ]

    expected_docs = [
        {
            "_id": {"tenant": "t1", "id": 1},
            "dst_null": None,
            "untouched_sub": {"z": 1, "a": 2},
            "untouched_arr": [10, 20, 30],
            "untouched_ts": Timestamp(1700000000, 1),
            "untouched_bin": Binary(b"\x01\x02", 4),
            "untouched_dec": Decimal128("12.30"),
            "untouched_i64": Int64(5),
            "legacy.dotted": "preserved",
            "$raw_dollar": "untouched",
            "nested_cfg": {
                "big_i64": Int64(2**40),
                "zero_neg": -0.0,
                "zero_pos": 0.0,
                "ref": oid,
                "items": [1, Int64(2), "x"],
            },
            "ordered_set": ["second", "first"],
            "ts_null": None,
        },
        {
            "_id": {"tenant": "t1", "id": 2},
            "untouched_sub": {"z": 9, "a": 8},
            "untouched_arr": [1, 2],
            "dst_null": "existing_physical",
            "nested_cfg": {
                "big_i64": Int64(2**40),
                "zero_neg": -0.0,
                "zero_pos": 0.0,
                "ref": oid,
                "items": [1, Int64(2), "x"],
            },
            "ordered_set": ["second", "first"],
            "ts_null": None,
        },
    ]

    by_cfg_docs: dict[FeasibilityConfig, list[dict[str, Any]]] = {}
    by_cfg_schema: dict[FeasibilityConfig, LogicalSchema] = {}
    cmap_ref: dict[str, str] = {}
    for cfg in FeasibilityConfig:
        cmap = isolated_sandbox(init_docs)
        if not cmap_ref:
            cmap_ref = cmap
        ops = _retarget(ops_tpl, cmap)
        schema = LogicalSchema.from_dict(
            TEST_DB_NAME, {cmap["docs"]: schema_spec["docs"]}
        )
        res = execute_configuration(mongo_db, cfg, ops, schema)
        by_cfg_docs[cfg] = read_collection_documents(mongo_db, cmap["docs"])
        by_cfg_schema[cfg] = res.plan.final_schema

        # Verify against independent expected fixture + untouched initial fields
        exp_schema = LogicalSchema.from_dict(
            TEST_DB_NAME,
            {
                cmap["docs"]: {
                    "dst_null": DataType.STRING,
                    "nested_cfg": DataType.MAP,
                    "ordered_set": DataType.SET,
                    "ts_null": DataType.TIMESTAMP,
                }
            },
        )
        assert_equivalent_states(
            left_docs_by_coll={"docs": by_cfg_docs[cfg]},
            right_docs_by_coll={"docs": expected_docs},
            left_schema=res.plan.final_schema,
            right_schema=exp_schema,
            initial_docs_by_coll=init_docs,
            touched_fields_by_coll={
                "docs": {"src_null", "dst_null", "nested_cfg", "ordered_set", "ts_null"}
            },
            target_collections=(cmap["docs"],),
        )


def test_g5_invalid_defaults_and_identifiers_dispatch_zero_writes(
    mongo_db: Database[Any],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    baseline_doc = [{"_id": "d1", "name": "alice"}]
    cmap = isolated_sandbox({"users": baseline_doc})
    cname = cmap["users"]
    schema = LogicalSchema.from_dict(TEST_DB_NAME, {cname: {"name": DataType.STRING}})

    bad_ops: list[SchemaChangeOperation] = [
        AddAttrOp(cname, "cnt", DataType.INT, Int64(1)),
        AddAttrOp(cname, "big", DataType.LIST, [2**63]),
        AddAttrOp(cname, "nulkey", DataType.MAP, {"a\x00b": 1}),
        AddAttrOp(cname, "ts", DataType.TIMESTAMP, OMITTED),
        AddAttrOp(cname, "ts2", DataType.TIMESTAMP, Timestamp(1, 1)),
        AddAttrOp(cname, "bad\x00field", DataType.INT, 1),
        AddAttrOp(cname, "bad\ud800", DataType.INT, 1),
    ]
    seq_exec = SequentialExecutor(mongo_db)
    fu_exec = ExperimentalFusionExecutor(mongo_db)
    for bad in bad_ops:
        with pytest.raises(SchemaValidationError):
            seq_exec.execute(schema, [bad])
        with pytest.raises(ValueError):
            fu_exec.execute([bad], initial_schema=schema)

    # Confirm zero writes dispatched to live collection
    actual_docs = read_collection_documents(mongo_db, cname)
    assert_equivalent_states(
        left_docs_by_coll={cname: actual_docs},
        right_docs_by_coll={cname: baseline_doc},
    )

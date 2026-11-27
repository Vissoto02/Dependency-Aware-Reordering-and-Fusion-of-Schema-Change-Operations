"""Live MongoDB 8.0.38 integration tests for Phase 2.4 configurations A through E."""

from __future__ import annotations

import uuid
from typing import Any, Callable, Iterator

import pytest
from pymongo import MongoClient
from pymongo.database import Database

from src.dependency import verify_dependency_order_preserved
from src.feasibility_configs import (
    ExecutedConfiguration,
    FeasibilityConfig,
    execute_configuration,
)
from src.operations import (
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
def multi_coll_sandbox(
    mongo_db: Database[Any],
) -> Iterator[Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]]]:
    """Create isolated per-config copies of multi-collection datasets and clean up."""
    created: list[str] = []

    def _create(
        datasets: dict[str, list[dict[str, Any]]],
    ) -> dict[str, str]:
        tag = uuid.uuid4().hex[:10]
        mapping: dict[str, str] = {}
        for logical_name, docs in datasets.items():
            phys = f"p24_{logical_name}_{tag}"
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
    out: list[SchemaChangeOperation] = []
    for op in ops:
        target = coll_map[op.collection]
        if isinstance(op, AddAttrOp):
            out.append(AddAttrOp(target, op.attribute, op.data_type, op.default_value))
        elif isinstance(op, DeleteFeatureOp):
            out.append(DeleteFeatureOp(target, op.attributes))
        elif isinstance(op, RenameFeatureOp):
            out.append(RenameFeatureOp(target, op.source_attribute, op.target_attribute))
        elif isinstance(op, CastAttrOp):
            out.append(CastAttrOp(target, op.attributes, op.target_type))
    return out


def _retarget_schema(
    spec: dict[str, dict[str, DataType | None]],
    coll_map: dict[str, str],
) -> LogicalSchema:
    return LogicalSchema.from_dict(
        TEST_DB_NAME,
        {coll_map[k]: v for k, v in spec.items()},
    )


def _assert_collection_matches(
    mongo_db: Database[Any],
    coll_name: str,
    expected_docs: list[dict[str, Any]],
    expected_bson_types: dict[str, dict[str, str]],
) -> None:
    coll = mongo_db[coll_name]
    actual = list(coll.find().sort("_id", 1))
    exp_sorted = sorted(expected_docs, key=lambda d: d["_id"])
    assert len(actual) == len(exp_sorted)
    assert [d["_id"] for d in actual] == [d["_id"] for d in exp_sorted]

    for a, e in zip(actual, exp_sorted):
        assert set(a.keys()) == set(e.keys())
        for k, ev in e.items():
            av = a[k]
            assert type(av) is type(ev), (
                f"Type mismatch _id={e['_id']} field={k!r}: "
                f"{type(av).__name__} != {type(ev).__name__}"
            )
            assert av == ev

    all_fields: set[str] = set()
    for tm in expected_bson_types.values():
        all_fields.update(tm.keys())
    if all_fields:
        proj = {f: {"$type": f"${f}"} for f in all_fields}
        tdocs = list(coll.aggregate([{"$sort": {"_id": 1}}, {"$project": proj}]))
        for td in tdocs:
            for f, et in expected_bson_types[td["_id"]].items():
                assert td[f] == et


def run_all_five_configs(
    mongo_db: Database[Any],
    multi_coll_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
    datasets: dict[str, list[dict[str, Any]]],
    schema_spec: dict[str, dict[str, DataType | None]],
    ops_template: list[SchemaChangeOperation],
    expected_docs_by_coll: dict[str, list[dict[str, Any]]],
    expected_types_by_coll: dict[str, dict[str, dict[str, str]]],
    expected_final_schema_spec: dict[str, dict[str, DataType | None]],
) -> dict[FeasibilityConfig, ExecutedConfiguration]:
    results: dict[FeasibilityConfig, ExecutedConfiguration] = {}
    for cfg in FeasibilityConfig:
        cmap = multi_coll_sandbox(datasets)
        ops = _retarget(ops_template, cmap)
        schema = _retarget_schema(schema_spec, cmap)
        exec_res = execute_configuration(mongo_db, cfg, ops, schema)
        results[cfg] = exec_res

        assert exec_res.plan.logical_sco_count == len(ops_template)
        assert len(exec_res.plan.planned_operations) == len(ops_template)
        assert exec_res.plan.graph is not None
        verify_dependency_order_preserved(
            exec_res.plan.graph, exec_res.plan.planned_operations
        )

        # Verify logical schema equivalence
        for logical_coll, exp_fields in expected_final_schema_spec.items():
            phys = cmap[logical_coll]
            actual_fields = {
                fn: f.data_type
                for fn, f in exec_res.plan.final_schema.collections[phys].fields.items()
            }
            assert actual_fields == exp_fields

        # Verify MongoDB contents + exact BSON types independently
        for logical_coll, exp_docs in expected_docs_by_coll.items():
            _assert_collection_matches(
                mongo_db,
                cmap[logical_coll],
                exp_docs,
                expected_types_by_coll[logical_coll],
            )
    return results


def test_scenario_01_interleaved_independent_collections(
    mongo_db: Database[Any],
    multi_coll_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    res = run_all_five_configs(
        mongo_db,
        multi_coll_sandbox,
        {
            "users": [{"_id": "u1", "age_s": "20"}],
            "orders": [{"_id": "o1", "total_s": "15.5"}],
        },
        {
            "users": {"age_s": DataType.STRING},
            "orders": {"total_s": DataType.STRING},
        },
        [
            AddAttrOp("users", "active", DataType.BOOL, True),
            AddAttrOp("orders", "currency", DataType.STRING, "USD"),
            CastAttrOp("users", ("age_s",), DataType.INT),
            CastAttrOp("orders", ("total_s",), DataType.DOUBLE),
        ],
        {
            "users": [{"_id": "u1", "age_s": 20, "active": True}],
            "orders": [{"_id": "o1", "total_s": 15.5, "currency": "USD"}],
        },
        {
            "users": {"u1": {"age_s": "int", "active": "bool"}},
            "orders": {"o1": {"total_s": "double", "currency": "string"}},
        },
        {
            "users": {"age_s": DataType.INT, "active": DataType.BOOL},
            "orders": {"total_s": DataType.DOUBLE, "currency": DataType.STRING},
        },
    )
    assert res[FeasibilityConfig.A_B1_SEQUENTIAL].plan.update_operation_count == 4
    assert res[FeasibilityConfig.B_ORIG_ORDER_FUSION].plan.update_operation_count == 4
    assert res[FeasibilityConfig.C_G2_GROUPING_FUSION].plan.update_operation_count == 2
    assert res[FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION].plan.stages_after_consolidation == 2
    assert res[FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION].plan.stages_after_consolidation == 2


def test_scenario_02_03_04_independent_add_delete_cast(
    mongo_db: Database[Any],
    multi_coll_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    res = run_all_five_configs(
        mongo_db,
        multi_coll_sandbox,
        {"items": [{"_id": "i1", "d1": 1, "d2": 2, "c1": "7", "c2": "3.5"}]},
        {
            "items": {
                "d1": DataType.INT,
                "d2": DataType.INT,
                "c1": DataType.STRING,
                "c2": DataType.STRING,
            }
        },
        [
            AddAttrOp("items", "a1", DataType.INT, 10),
            AddAttrOp("items", "a2", DataType.STRING, "$c1"),
            DeleteFeatureOp("items", ("d1",)),
            DeleteFeatureOp("items", ("d2",)),
            CastAttrOp("items", ("c1",), DataType.INT),
            CastAttrOp("items", ("c2",), DataType.DOUBLE),
        ],
        {"items": [{"_id": "i1", "c1": 7, "c2": 3.5, "a1": 10, "a2": "$c1"}]},
        {"items": {"i1": {"c1": "int", "c2": "double", "a1": "int", "a2": "string", "d1": "missing", "d2": "missing"}}},
        {"items": {"c1": DataType.INT, "c2": DataType.DOUBLE, "a1": DataType.INT, "a2": DataType.STRING}},
    )
    assert res[FeasibilityConfig.C_G2_GROUPING_FUSION].plan.stages_after_consolidation == 6
    assert res[FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION].plan.stages_after_consolidation == 3
    assert res[FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION].plan.stages_after_consolidation == 2


def test_scenario_05_interleaved_add_delete_benefits_from_reordering(
    mongo_db: Database[Any],
    multi_coll_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    res = run_all_five_configs(
        mongo_db,
        multi_coll_sandbox,
        {
            "items": [
                {"_id": "i1", "d1": 1, "d2": 2, "keep": "k"},
                {"_id": "i2", "d1": None, "keep": "k2"},
            ]
        },
        {"items": {"d1": DataType.INT, "d2": DataType.INT, "keep": DataType.STRING}},
        [
            AddAttrOp("items", "a1", DataType.INT, 1),
            DeleteFeatureOp("items", ("d1",)),
            AddAttrOp("items", "a2", DataType.INT, 2),
            DeleteFeatureOp("items", ("d2",)),
        ],
        {
            "items": [
                {"_id": "i1", "keep": "k", "a1": 1, "a2": 2},
                {"_id": "i2", "keep": "k2", "a1": 1, "a2": 2},
            ]
        },
        {
            "items": {
                "i1": {"keep": "string", "a1": "int", "a2": "int", "d1": "missing", "d2": "missing"},
                "i2": {"keep": "string", "a1": "int", "a2": "int", "d1": "missing", "d2": "missing"},
            }
        },
        {"items": {"keep": DataType.STRING, "a1": DataType.INT, "a2": DataType.INT}},
    )
    assert res[FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION].plan.stages_after_consolidation == 4
    assert res[FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION].plan.stages_after_consolidation == 2
    assert res[FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION].plan.stages_eliminated == 2


def test_scenario_06_07_08_09_10_11_12_14_dependent_chains_and_refusals(
    mongo_db: Database[Any],
    multi_coll_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    # Combines ADD->CAST(same), ADD->RENAME, RENAME chain, swap, DELETE->ADD(same), collision
    res = run_all_five_configs(
        mongo_db,
        multi_coll_sandbox,
        {
            "records": [
                {
                    "_id": "r1",
                    "old_a": 1,
                    "swap_x": "sx",
                    "swap_y": 99,
                    "collide": "drop_me",
                    "reborn": "v1",
                },
                {
                    "_id": "r2",
                    "old_a": None,
                    "swap_x": None,
                    "collide": "drop_me2",
                },
            ]
        },
        {
            "records": {
                "old_a": DataType.INT,
                "swap_x": DataType.STRING,
                "swap_y": DataType.INT,
                "collide": DataType.STRING,
                "reborn": DataType.STRING,
            }
        },
        [
            AddAttrOp("records", "age", DataType.STRING, "42"),
            CastAttrOp("records", ("age",), DataType.INT),  # ADD->CAST same (refuse merge!)
            AddAttrOp("records", "tmp_f", DataType.DOUBLE, 2.5),
            RenameFeatureOp("records", "tmp_f", "score"),  # ADD->RENAME
            RenameFeatureOp("records", "old_a", "mid_a"),
            RenameFeatureOp("records", "mid_a", "final_a"),  # RENAME chain
            RenameFeatureOp("records", "swap_x", "tmp_swap"),
            RenameFeatureOp("records", "swap_y", "swap_x"),
            RenameFeatureOp("records", "tmp_swap", "swap_y"),  # swap
            DeleteFeatureOp("records", ("reborn",)),
            AddAttrOp("records", "reborn", DataType.INT, 0),  # DELETE->ADD same
            DeleteFeatureOp("records", ("collide",)),
            RenameFeatureOp("records", "score", "collide"),  # collision: DELETE->RENAME
        ],
        {
            "records": [
                {
                    "_id": "r1",
                    "final_a": 1,
                    "swap_x": 99,
                    "swap_y": "sx",
                    "age": 42,
                    "reborn": 0,
                    "collide": 2.5,
                },
                {
                    "_id": "r2",
                    "final_a": None,
                    "swap_y": None,
                    "age": 42,
                    "reborn": 0,
                    "collide": 2.5,
                },
            ]
        },
        {
            "records": {
                "r1": {"final_a": "int", "swap_x": "int", "swap_y": "string", "age": "int", "reborn": "int", "collide": "double"},
                "r2": {"final_a": "null", "swap_x": "missing", "swap_y": "null", "age": "int", "reborn": "int", "collide": "double"},
            }
        },
        {
            "records": {
                "final_a": DataType.INT,
                "swap_x": DataType.INT,
                "swap_y": DataType.STRING,
                "age": DataType.INT,
                "reborn": DataType.INT,
                "collide": DataType.DOUBLE,
            }
        },
    )
    # ADD->CAST on 'age' refusal verified directly in D's consolidation decisions
    cons_info_d = res[FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION].plan.batches[0].consolidated_info
    assert cons_info_d is not None
    assert cons_info_d.decisions[0].merged is False
    assert "age" in cons_info_d.decisions[0].reason
    # Verify DAG captured all required dependency edges
    assert res[FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION].plan.dag_edge_count >= 7


def test_scenario_13_mixed_four_scos_multi_collection_and_15_g2_parity(
    mongo_db: Database[Any],
    multi_coll_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    # Scenario 13: mixed workload where E consolidates beyond D
    res_13 = run_all_five_configs(
        mongo_db,
        multi_coll_sandbox,
        {
            "users": [{"_id": "u1", "age_s": "30", "d1": 1, "d2": 2, "old_n": "Alice"}],
            "orders": [{"_id": "o1", "amt": "12.5", "obsolete": True}],
        },
        {
            "users": {"age_s": DataType.STRING, "d1": DataType.INT, "d2": DataType.INT, "old_n": DataType.STRING},
            "orders": {"amt": DataType.STRING, "obsolete": DataType.BOOL},
        },
        [
            AddAttrOp("users", "tag1", DataType.STRING, "$old_n"),
            DeleteFeatureOp("orders", ("obsolete",)),
            DeleteFeatureOp("users", ("d1",)),
            CastAttrOp("orders", ("amt",), DataType.DOUBLE),
            CastAttrOp("users", ("age_s",), DataType.INT),
            DeleteFeatureOp("users", ("d2",)),
            RenameFeatureOp("users", "old_n", "name"),
        ],
        {
            "users": [{"_id": "u1", "age_s": 30, "tag1": "$old_n", "name": "Alice"}],
            "orders": [{"_id": "o1", "amt": 12.5}],
        },
        {
            "users": {"u1": {"age_s": "int", "tag1": "string", "name": "string", "d1": "missing", "d2": "missing"}},
            "orders": {"o1": {"amt": "double", "obsolete": "missing"}},
        },
        {
            "users": {"age_s": DataType.INT, "tag1": DataType.STRING, "name": DataType.STRING},
            "orders": {"amt": DataType.DOUBLE},
        },
    )
    assert res_13[FeasibilityConfig.C_G2_GROUPING_FUSION].plan.stages_after_consolidation == 8
    assert res_13[FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION].plan.stages_after_consolidation == 8
    assert res_13[FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION].plan.stages_after_consolidation == 6

    # Scenario 15: D (G2 + adjacent consolidation) achieves exact same plan as E
    res_15 = run_all_five_configs(
        mongo_db,
        multi_coll_sandbox,
        {
            "users": [{"_id": "u1", "c": "10", "del": 1}],
            "orders": [{"_id": "o1", "p": "5.0"}],
        },
        {
            "users": {"c": DataType.STRING, "del": DataType.INT},
            "orders": {"p": DataType.STRING},
        },
        [
            AddAttrOp("users", "a", DataType.INT, 1),
            CastAttrOp("orders", ("p",), DataType.DOUBLE),
            CastAttrOp("users", ("c",), DataType.INT),
            AddAttrOp("orders", "cur", DataType.STRING, "EUR"),
            DeleteFeatureOp("users", ("del",)),
        ],
        {
            "users": [{"_id": "u1", "c": 10, "a": 1}],
            "orders": [{"_id": "o1", "p": 5.0, "cur": "EUR"}],
        },
        {
            "users": {"u1": {"c": "int", "a": "int", "del": "missing"}},
            "orders": {"o1": {"p": "double", "cur": "string"}},
        },
        {
            "users": {"c": DataType.INT, "a": DataType.INT},
            "orders": {"p": DataType.DOUBLE, "cur": DataType.STRING},
        },
    )
    plan_d = res_15[FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION].plan
    plan_e = res_15[FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION].plan
    assert [type(op) for op in plan_d.planned_operations] == [
        type(op) for op in plan_e.planned_operations
    ]
    assert plan_d.stages_after_consolidation == plan_e.stages_after_consolidation == 3
    # Verify exact operation equality on shared logical schema
    from src.feasibility_configs import plan_configuration
    shared_schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {"users": {"c": DataType.STRING, "del": DataType.INT}, "orders": {"p": DataType.STRING}},
    )
    shared_ops = [
        AddAttrOp("users", "a", DataType.INT, 1),
        CastAttrOp("orders", ("p",), DataType.DOUBLE),
        CastAttrOp("users", ("c",), DataType.INT),
        AddAttrOp("orders", "cur", DataType.STRING, "EUR"),
        DeleteFeatureOp("users", ("del",)),
    ]
    assert (
        plan_configuration(FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION, shared_ops, shared_schema).planned_operations
        == plan_configuration(FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION, shared_ops, shared_schema).planned_operations
    )

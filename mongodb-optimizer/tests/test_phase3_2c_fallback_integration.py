"""Phase 3.2C live MongoDB integration tests: unified orchestration, C2 fallback, and failures."""

from __future__ import annotations

import uuid
from dataclasses import replace
from typing import Any, Callable, Iterator
from unittest.mock import patch

import pytest
from bson import BSON, Int64, ObjectId
from pymongo import MongoClient, monitoring
from pymongo.database import Database

from src.bson_equivalence import (
    assert_complete_migration_states,
    read_collection_documents,
)
from src.execution_plans import (
    FALLBACK_REASON_PREFIX,
    DispatchMode,
    ExecutionPlanExecutor,
    MigrationConfig,
    P1Representation,
    PlanExecutionError,
    PlanIntegrityError,
    build_execution_plan,
    execute_execution_plan,
    execute_migration,
)
from src.grouping import GroupingRejectionError
from src.operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from src.scheduler import (
    ReorderedScheduleSchemaRejectionError,
    schedule_operations,
)
from src.schema import LogicalSchema, LogicalSchemaValidator, SchemaValidationError
from src.types import DataType

MONGO_URI = "mongodb://127.0.0.1:27017"
TEST_DB_NAME = "sco_research_dev"


class _Phase32cListener(monitoring.CommandListener):
    def __init__(self) -> None:
        self.events: list[tuple[str, dict[str, Any]]] = []

    def started(self, event: monitoring.CommandStartedEvent) -> None:
        self.events.append((event.command_name, dict(event.command)))

    def succeeded(self, event: monitoring.CommandSucceededEvent) -> None:
        pass

    def failed(self, event: monitoring.CommandFailedEvent) -> None:
        pass

    def update_commands(self) -> list[dict[str, Any]]:
        return [cmd for name, cmd in self.events if name == "update"]

    def write_commands(self) -> list[dict[str, Any]]:
        return [
            cmd
            for name, cmd in self.events
            if name in ("update", "insert", "delete", "bulkWrite", "findAndModify")
        ]


@pytest.fixture()
def mongo_trace() -> Iterator[tuple[Database[Any], _Phase32cListener]]:
    listener = _Phase32cListener()
    client = MongoClient(
        MONGO_URI, event_listeners=[listener], serverSelectionTimeoutMS=5000
    )
    try:
        client.admin.command("ping")
        yield client[TEST_DB_NAME], listener
    finally:
        client.close()


@pytest.fixture()
def isolated_sandbox(
    mongo_trace: tuple[Database[Any], _Phase32cListener],
) -> Iterator[Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]]]:
    db, _ = mongo_trace
    created: list[str] = []

    def _create(datasets: dict[str, list[dict[str, Any]]]) -> dict[str, str]:
        tag = uuid.uuid4().hex[:10]
        mapping: dict[str, str] = {}
        for logical_name, docs in datasets.items():
            phys = f"p32c_{logical_name}_{tag}"
            created.append(phys)
            mapping[logical_name] = phys
            if docs:
                db[phys].insert_many([dict(d) for d in docs])
            else:
                db.create_collection(phys)
        return mapping

    try:
        yield _create
    finally:
        for cname in created:
            db.drop_collection(cname)


def test_e1_e5_unified_seven_configurations_live_complete_bson_parity(
    mongo_trace: tuple[Database[Any], _Phase32cListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    oid = ObjectId("6500000000000000000032c1")
    init_datasets = {
        "C": [
            {
                "_id": "c1",
                "num": "10",
                "d1": 1,
                "src": "alpha",
                "untouched": {"nz": -0.0, "n64": Int64(2**40)},
            },
            {
                "_id": "c2",
                "num": None,
                "src": None,
                "untouched": {"nz": -0.0, "n64": Int64(2**40)},
            },
            {
                "_id": "c3",
                "num": "25",
                "dst": "keep_dst",
                "untouched": {"nz": -0.0, "n64": Int64(2**40)},
            },
        ],
        "U": [
            {"_id": "u1", "x": "7", "drop_u": False, "oid": oid},
        ],
    }
    schema_spec = {
        "C": {"num": DataType.STRING, "d1": DataType.INT, "src": DataType.STRING},
        "U": {"x": DataType.STRING, "drop_u": DataType.BOOL},
    }
    expected_spec = {
        "C": {"num": DataType.INT, "dst": DataType.STRING, "meta": DataType.MAP},
        "U": {"x": DataType.DOUBLE, "tag": DataType.STRING},
    }
    meta_default = {"literal": "$num", "nz": -0.0, "big": Int64(2**40), "id": oid}

    def _ops(cmap: dict[str, str]) -> list[SchemaChangeOperation]:
        cn, un = cmap["C"], cmap["U"]
        reused_cast = CastAttrOp(un, ("x",), DataType.DOUBLE)
        return [
            AddAttrOp(cn, "meta", DataType.MAP, meta_default),
            DeleteFeatureOp(un, "drop_u"),
            DeleteFeatureOp(cn, "d1"),
            reused_cast,
            CastAttrOp(cn, ("num",), DataType.INT),
            AddAttrOp(un, "tag", DataType.STRING, "$x"),
            RenameFeatureOp(cn, "src", "dst"),
            reused_cast,
        ]

    def _expected_docs(cmap: dict[str, str]) -> dict[str, list[dict[str, Any]]]:
        cn, un = cmap["C"], cmap["U"]
        return {
            cn: [
                {
                    "_id": "c1",
                    "num": 10,
                    "dst": "alpha",
                    "untouched": {"nz": -0.0, "n64": Int64(2**40)},
                    "meta": dict(meta_default),
                },
                {
                    "_id": "c2",
                    "num": None,
                    "dst": None,
                    "untouched": {"nz": -0.0, "n64": Int64(2**40)},
                    "meta": dict(meta_default),
                },
                {
                    "_id": "c3",
                    "num": 25,
                    "dst": "keep_dst",
                    "untouched": {"nz": -0.0, "n64": Int64(2**40)},
                    "meta": dict(meta_default),
                },
            ],
            un: [
                {"_id": "u1", "x": 7.0, "oid": oid, "tag": "$x"},
            ],
        }

    variants: list[tuple[MigrationConfig, P1Representation | None, bool]] = [
        (MigrationConfig.B1, None, False),
        (MigrationConfig.B2, None, False),
        (MigrationConfig.C1, None, False),
        (MigrationConfig.C2, None, False),
        (MigrationConfig.C3, None, False),
        (MigrationConfig.C4, None, False),
        (MigrationConfig.P1, P1Representation.EXPLICIT_DAG, True),
        (MigrationConfig.P1, P1Representation.PREFIX_READY, False),
    ]

    b1_docs: dict[str, list[dict[str, Any]]] | None = None
    p1_wire_by_rep: dict[str, list[list[dict[str, Any]]]] = {}
    executor = ExecutionPlanExecutor(db)

    for idx, (cfg, p1_rep, allows_dag) in enumerate(variants):
        cmap = isolated_sandbox(init_datasets)
        ops = _ops(cmap)
        schema = LogicalSchema.from_dict(
            TEST_DB_NAME, {cmap[k]: v for k, v in schema_spec.items()}
        )
        trace.events.clear()

        if allows_dag:
            res = execute_migration(db, cfg, ops, schema, p1_representation=p1_rep)
        else:
            with (
                patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("No DAG")),
                patch("src.scheduler.build_dependency_graph", side_effect=AssertionError("No DAG")),
            ):
                if idx % 2 == 0:
                    res = executor.execute(cfg, ops, schema, p1_representation=p1_rep)
                else:
                    res = execute_migration(db, cfg, ops, schema, p1_representation=p1_rep)

        assert res.applied is True
        assert res.requested_config == cfg
        assert res.actual_config == cfg
        assert res.fallback_used is False
        assert res.fallback_reason is None
        if cfg == MigrationConfig.P1:
            assert p1_rep is not None
            assert res.scheduler_representation == p1_rep.value
            assert res.requested_scheduler_representation == p1_rep.value
            p1_wire_by_rep[p1_rep.value] = [cmd["updates"] for cmd in trace.update_commands()]
        else:
            assert res.scheduler_representation is None
            assert res.requested_scheduler_representation is None

        if cfg == MigrationConfig.B2:
            assert all(cmd.get("ordered") is True for cmd in trace.update_commands())

        actual = {k: read_collection_documents(db, cmap[k]) for k in ("C", "U")}
        if cfg == MigrationConfig.B1:
            b1_docs = actual

        touched = {
            cmap["C"]: {"meta", "d1", "num", "src", "dst"},
            cmap["U"]: {"x", "drop_u", "tag"},
        }
        expected_schema = LogicalSchema.from_dict(
            TEST_DB_NAME, {cmap[k]: v for k, v in expected_spec.items()}
        )
        rep_exp = assert_complete_migration_states(
            left_docs_by_coll={cmap[k]: actual[k] for k in ("C", "U")},
            right_docs_by_coll=_expected_docs(cmap),
            left_schema=res.final_schema,
            right_schema=expected_schema,
            initial_docs_by_coll={cmap[k]: init_datasets[k] for k in ("C", "U")},
            touched_fields_by_coll=touched,
            target_collections=(cmap["C"], cmap["U"]),
        )
        assert rep_exp.complete_migration_verified

        assert b1_docs is not None
        assert_complete_migration_states(
            left_docs_by_coll={cmap[k]: actual[k] for k in ("C", "U")},
            right_docs_by_coll={cmap[k]: b1_docs[k] for k in ("C", "U")},
            left_schema=res.final_schema,
            right_schema=expected_schema,
            initial_docs_by_coll={cmap[k]: init_datasets[k] for k in ("C", "U")},
            touched_fields_by_coll=touched,
            target_collections=(cmap["C"], cmap["U"]),
        )

    assert BSON.encode({"w": p1_wire_by_rep["explicit_dag"]}) == BSON.encode(
        {"w": p1_wire_by_rep["prefix_ready"]}
    )


def test_e2_live_c4_and_p1_fallback_to_c2_exact_wire_and_bson_parity(
    mongo_trace: tuple[Database[Any], _Phase32cListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    init_datasets = {
        "C": [{"_id": 1, "a": "10", "d1": 1, "keep": {"k": -0.0}}],
        "U": [{"_id": 2, "u": "5", "extra": "stay"}],
    }
    schema_spec = {
        "C": {"a": DataType.STRING, "d1": DataType.INT},
        "U": {"u": DataType.STRING},
    }
    expected_spec = {
        "C": {"a": DataType.INT, "n1": DataType.INT, "n2": DataType.INT},
        "U": {"u": DataType.DOUBLE},
    }

    def _ops(cmap: dict[str, str]) -> list[SchemaChangeOperation]:
        cn, un = cmap["C"], cmap["U"]
        return [
            AddAttrOp(cn, "n1", DataType.INT, 1),       # 0
            CastAttrOp(un, ("u",), DataType.DOUBLE),    # 1
            DeleteFeatureOp(cn, "d1"),                  # 2
            AddAttrOp(cn, "n2", DataType.INT, 2),       # 3
            CastAttrOp(cn, ("a",), DataType.INT),       # 4
        ]

    # Reference C2 execution
    c2_map = isolated_sandbox(init_datasets)
    c2_ops = _ops(c2_map)
    c2_schema = LogicalSchema.from_dict(
        TEST_DB_NAME, {c2_map[k]: v for k, v in schema_spec.items()}
    )
    trace.events.clear()
    c2_res = execute_migration(db, MigrationConfig.C2, c2_ops, c2_schema)
    c2_docs = {k: read_collection_documents(db, c2_map[k]) for k in ("C", "U")}
    c2_updates = [
        (
            "C" if cmd["update"] == c2_map["C"] else "U",
            cmd["updates"],
        )
        for cmd in trace.update_commands()
    ]

    for cfg, p1_rep, expected_label in (
        (MigrationConfig.C4, None, "C4"),
        (MigrationConfig.P1, P1Representation.EXPLICIT_DAG, "P1(explicit_dag)"),
        (MigrationConfig.P1, P1Representation.PREFIX_READY, "P1(prefix_ready)"),
    ):
        cmap = isolated_sandbox(init_datasets)
        ops = _ops(cmap)
        schema = LogicalSchema.from_dict(
            TEST_DB_NAME, {cmap[k]: v for k, v in schema_spec.items()}
        )
        expected_c2_plan = build_execution_plan(MigrationConfig.C2, ops, schema)
        c2_idxs = list(expected_c2_plan.actual_emitted_occurrence_indices)
        assert c2_idxs == [0, 2, 3, 4, 1]

        class FaultReorderValidator(LogicalSchemaValidator):
            def validate_and_apply_sequence(self, initial_schema, operations):
                idxs = [o.original_index for o in operations if hasattr(o, "original_index")]
                if idxs not in (list(range(len(operations))), c2_idxs):
                    raise SchemaValidationError(f"Injected post-reorder rejection for {expected_label}")
                return super().validate_and_apply_sequence(initial_schema, operations)

        trace.events.clear()
        validator = FaultReorderValidator()
        if p1_rep == P1Representation.PREFIX_READY or cfg == MigrationConfig.C4:
            with (
                patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("No DAG")),
                patch("src.scheduler.build_dependency_graph", side_effect=AssertionError("No DAG")),
            ):
                res = execute_migration(
                    db,
                    cfg,
                    ops,
                    schema,
                    validator=validator,
                    p1_representation=p1_rep,
                    verify_policy_schedule=True,
                )
        else:
            res = execute_migration(
                db,
                cfg,
                ops,
                schema,
                validator=validator,
                p1_representation=p1_rep,
                verify_policy_schedule=True,
            )

        # Verify exact metadata, emitted C2 commands, zero rejected-optimizer stages, and final BSON parity
        assert res.requested_config == cfg
        assert res.actual_config == MigrationConfig.C2
        assert res.scheduler_representation is None
        assert res.requested_scheduler_representation == (p1_rep.value if p1_rep else None)
        assert res.fallback_used is True
        assert res.fallback_reason is not None
        assert res.fallback_reason.startswith(f"{FALLBACK_REASON_PREFIX}[{expected_label}]: ")
        assert res.actual_emitted_occurrence_indices == tuple(c2_idxs)
        assert res.plan.client_calls == expected_c2_plan.client_calls
        assert res.accounting.dag_node_count == 0
        assert res.accounting.dag_edge_count == 0
        assert res.accounting.aggregation_stage_count == expected_c2_plan.accounting.aggregation_stage_count
        assert res.accounting.aggregation_stages_eliminated == 0

        emitted_updates = [
            ("C" if cmd["update"] == cmap["C"] else "U", cmd["updates"])
            for cmd in trace.update_commands()
        ]
        assert len(emitted_updates) == 2
        assert BSON.encode({"w": emitted_updates}) == BSON.encode({"w": c2_updates})

        actual_docs = {k: read_collection_documents(db, cmap[k]) for k in ("C", "U")}
        assert_complete_migration_states(
            left_docs_by_coll={cmap[k]: actual_docs[k] for k in ("C", "U")},
            right_docs_by_coll={cmap[k]: c2_docs[k] for k in ("C", "U")},
            left_schema=res.final_schema,
            right_schema=LogicalSchema.from_dict(
                TEST_DB_NAME, {cmap[k]: v for k, v in expected_spec.items()}
            ),
            initial_docs_by_coll={cmap[k]: init_datasets[k] for k in ("C", "U")},
            touched_fields_by_coll={cmap["C"]: {"a", "d1", "n1", "n2"}, cmap["U"]: {"u"}},
            target_collections=(cmap["C"], cmap["U"]),
        )


def test_e3_e4_trust_boundaries_preflight_zero_writes_and_post_write_failure(
    mongo_trace: tuple[Database[Any], _Phase32cListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    cmap = isolated_sandbox(
        {
            "c0": [{"_id": 1, "x": "10"}],
            "c1": [{"_id": 2, "bad": "not_an_int"}],
            "c2": [{"_id": 3, "z": 1}],
            "empty": [],
        }
    )
    c0, c1, c2, ename = cmap["c0"], cmap["c1"], cmap["c2"], cmap["empty"]
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {
            c0: {"x": DataType.STRING},
            c1: {"bad": DataType.STRING},
            c2: {"z": DataType.INT},
            ename: {},
        },
    )

    # 1. Wrong database identity caught EVEN WITHOUT expected_initial_schema -> zero writes
    other_db_schema = LogicalSchema.from_dict("wrong_target_db", {c0: {"x": DataType.STRING}})
    wrong_db_plan = build_execution_plan(
        MigrationConfig.C4, [CastAttrOp(c0, ("x",), DataType.INT)], other_db_schema
    )
    trace.events.clear()
    with pytest.raises(PlanIntegrityError, match="database schema identity"):
        execute_execution_plan(db, wrong_db_plan)
    assert trace.write_commands() == []

    # 2. Substituted external plan inside ExecutionPlanExecutor.execute -> zero writes
    evil_plan = build_execution_plan(
        MigrationConfig.B1, [AddAttrOp(c0, "evil", DataType.INT, 999)], schema
    )
    trace.events.clear()
    with patch.object(ExecutionPlanExecutor, "plan", return_value=evil_plan):
        with pytest.raises(PlanIntegrityError, match="requested_config"):
            ExecutionPlanExecutor(db).execute(
                MigrationConfig.C4, [CastAttrOp(c0, ("x",), DataType.INT)], schema
            )
    assert trace.write_commands() == []

    # 3. Preflight empty collection under P1 / C4 -> zero writes, no fallback
    trace.events.clear()
    with pytest.raises(SchemaValidationError, match="empty"):
        execute_migration(
            db,
            MigrationConfig.P1,
            [CastAttrOp(c0, ("x",), DataType.INT), AddAttrOp(ename, "k", DataType.INT, 1)],
            schema,
            p1_representation=P1Representation.PREFIX_READY,
        )
    assert trace.write_commands() == []
    assert read_collection_documents(db, c0) == [{"_id": 1, "x": "10"}]

    # 4. E4: Live MongoDB runtime failure mid-execution across multiple collections -> fail-fast, NO fallback
    for cfg in (MigrationConfig.C4, MigrationConfig.P1):
        # Use fresh copy of sandboxes for each config
        fail_map = isolated_sandbox(
            {
                "c0": [{"_id": 1, "x": "10"}],
                "c1": [{"_id": 2, "bad": "not_an_int"}],
                "c2": [{"_id": 3, "z": 1}],
            }
        )
        fc0, fc1, fc2 = fail_map["c0"], fail_map["c1"], fail_map["c2"]
        f_schema = LogicalSchema.from_dict(
            TEST_DB_NAME,
            {
                fc0: {"x": DataType.STRING},
                fc1: {"bad": DataType.STRING},
                fc2: {"z": DataType.INT},
            },
        )
        f_ops: list[SchemaChangeOperation] = [
            CastAttrOp(fc0, ("x",), DataType.INT),
            CastAttrOp(fc1, ("bad",), DataType.INT),
            AddAttrOp(fc2, "after_fail", DataType.INT, 7),
        ]
        trace.events.clear()
        with pytest.raises(PlanExecutionError) as exc_info:
            execute_migration(
                db,
                cfg,
                f_ops,
                f_schema,
                p1_representation=P1Representation.PREFIX_READY if cfg == MigrationConfig.P1 else None,
            )
        err = exc_info.value
        assert err.rolled_back is False
        assert err.failed_call_index == 1
        assert err.collection == fc1
        assert len(err.completed_call_results) == 1
        assert err.completed_call_results[0].collection == fc0

        # Only call 0 and call 1 dispatched (NEVER call 2, NEVER automatic C2 or B1 retry!)
        sent_colls = [cmd["update"] for cmd in trace.update_commands()]
        assert sent_colls == [fc0, fc1]
        assert read_collection_documents(db, fc0) == [{"_id": 1, "x": 10}]
        assert read_collection_documents(db, fc1) == [{"_id": 2, "bad": "not_an_int"}]
        assert read_collection_documents(db, fc2) == [{"_id": 3, "z": 1}]

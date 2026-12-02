"""Phase 3.2A live MongoDB integration tests: B2 ordered bulk baseline & plan integrity."""

from __future__ import annotations

import math
import uuid
from dataclasses import replace
from typing import Any, Callable, Iterator
from unittest.mock import patch

import pytest
from bson import Int64, ObjectId
from pymongo import MongoClient, monitoring
from pymongo.database import Database

from src.bson_equivalence import (
    assert_complete_migration_states,
    read_collection_documents,
)
from src.dependency import DependencyAnalysisError
from src.execution_plans import (
    DispatchMode,
    ExecutionPlanExecutor,
    MigrationConfig,
    OrderedBulkExecutor,
    PlanExecutionError,
    PlanIntegrityError,
    ReusableExecutionPlan,
    _encode_bson_wrapper,
    build_b2_execution_plan,
    build_execution_plan,
    execute_b2_migration,
    execute_execution_plan,
)
from src.executor import SequentialExecutor
from src.operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from src.scheduler import schedule_operations
from src.schema import LogicalSchema, SchemaValidationError
from src.types import DataType

MONGO_URI = "mongodb://127.0.0.1:27017"
TEST_DB_NAME = "sco_research_dev"


class _B2CommandListener(monitoring.CommandListener):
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
def mongo_trace() -> Iterator[tuple[Database[Any], _B2CommandListener]]:
    listener = _B2CommandListener()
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
    mongo_trace: tuple[Database[Any], _B2CommandListener],
) -> Iterator[Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]]]:
    db, _ = mongo_trace
    created: list[str] = []

    def _create(datasets: dict[str, list[dict[str, Any]]]) -> dict[str, str]:
        tag = uuid.uuid4().hex[:10]
        mapping: dict[str, str] = {}
        for logical_name, docs in datasets.items():
            phys = f"p32a_{logical_name}_{tag}"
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


def test_b2_live_mixed_scos_interleaved_runs_aliases_and_equiv(
    mongo_trace: tuple[Database[Any], _B2CommandListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    oid = ObjectId("650000000000000000000032")
    init_datasets = {
        "C": [
            {
                "_id": "c1",
                "num_s": "42",
                "num_s2": "7",
                "drop1": 1,
                "drop2": 2,
                "src_val": "present",
                "untouched_neg_zero": -0.0,
            },
            {
                "_id": "c2",
                "num_s": None,
                "num_s2": "8",
                "drop1": 1,
                "src_val": None,  # explicit null source -> renamed dst must stay null
                "untouched_neg_zero": -0.0,
            },
            {
                "_id": "c3",
                "num_s2": "9",
                # src_val missing -> dst_existing must remain intact!
                "dst_existing": "keep_me",
                "untouched_neg_zero": -0.0,
            },
        ],
        "U": [
            {"_id": "u1", "tag": "alpha", "tmp": 99, "keep_u": [1, 2]},
        ],
    }

    def _ops(cmap: dict[str, str]) -> list[SchemaChangeOperation]:
        c_name, u_name = cmap["C"], cmap["U"]
        reused_cast = CastAttrOp(c_name, ("num_s", "num_s2"), DataType.INT)
        return [
            # Contiguous Run 0 on C (3 SCOs: ADD literal+nested, multi DELETE, RENAME)
            AddAttrOp(
                c_name,
                "nested_cfg",
                DataType.MAP,
                {"z": -0.0, "literal_dollar": "$num_s", "n64": Int64(2**40), "id": oid},
            ),
            DeleteFeatureOp(c_name, ("drop1", "drop2")),
            RenameFeatureOp(c_name, "src_val", "dst_existing"),
            # Contiguous Run 1 on U (2 SCOs: singleton-per-kind DELETE + ADD)
            DeleteFeatureOp(u_name, "tmp"),
            AddAttrOp(u_name, "score", DataType.DOUBLE, 1),
            # Contiguous Run 2 on C (2 SCOs: multi-attr CAST + repeated same op object)
            reused_cast,
            reused_cast,
        ]

    def _expected_docs(cmap: dict[str, str]) -> dict[str, list[dict[str, Any]]]:
        c_name, u_name = cmap["C"], cmap["U"]
        nested_expected = {
            "z": -0.0,
            "literal_dollar": "$num_s",
            "n64": Int64(2**40),
            "id": oid,
        }
        return {
            c_name: [
                {
                    "_id": "c1",
                    "num_s": 42,
                    "num_s2": 7,
                    "dst_existing": "present",
                    "untouched_neg_zero": -0.0,
                    "nested_cfg": dict(nested_expected),
                },
                {
                    "_id": "c2",
                    "num_s": None,
                    "num_s2": 8,
                    "dst_existing": None,
                    "untouched_neg_zero": -0.0,
                    "nested_cfg": dict(nested_expected),
                },
                {
                    "_id": "c3",
                    "num_s": None,
                    "num_s2": 9,
                    "dst_existing": "keep_me",
                    "untouched_neg_zero": -0.0,
                    "nested_cfg": dict(nested_expected),
                },
            ],
            u_name: [
                {
                    "_id": "u1",
                    "tag": "alpha",
                    "keep_u": [1, 2],
                    "score": 1.0,
                }
            ],
        }

    schema_spec = {
        "C": {
            "num_s": DataType.STRING,
            "num_s2": DataType.STRING,
            "drop1": DataType.INT,
            "drop2": DataType.INT,
            "src_val": DataType.STRING,
        },
        "U": {"tag": DataType.STRING, "tmp": DataType.INT},
    }
    expected_final_spec = {
        "C": {
            "num_s": DataType.INT,
            "num_s2": DataType.INT,
            "dst_existing": DataType.STRING,
            "nested_cfg": DataType.MAP,
        },
        "U": {"tag": DataType.STRING, "score": DataType.DOUBLE},
    }

    b2_map = isolated_sandbox(init_datasets)
    b1_map = isolated_sandbox(init_datasets)
    replay_map = isolated_sandbox(init_datasets)

    b2_ops = _ops(b2_map)
    assert b2_ops[5] is b2_ops[6]
    b2_schema = LogicalSchema.from_dict(
        TEST_DB_NAME, {b2_map[k]: v for k, v in schema_spec.items()}
    )

    trace.events.clear()
    b2_plan = build_b2_execution_plan(b2_ops, b2_schema)

    # Corrupt caller-owned views/schemas before dispatch — plan must remain unaffected
    _ = b2_plan.client_calls[0].entries[0].update_spec
    s_copy = b2_plan.final_schema
    s_copy.collections[b2_map["C"]].fields["num_s"].data_type = DataType.STRING
    b2_ops.clear()

    b2_res = execute_execution_plan(db, b2_plan)
    update_cmds = trace.update_commands()

    # Verify wire commands preserve contiguous run grouping, ordered=True, upsert & native/pipeline forms
    assert [cmd["update"] for cmd in update_cmds] == [
        b2_map["C"],
        b2_map["U"],
        b2_map["C"],
    ]
    assert all(cmd.get("ordered") is True for cmd in update_cmds)
    assert len(update_cmds[0]["updates"]) == 3
    assert len(update_cmds[1]["updates"]) == 2
    assert len(update_cmds[2]["updates"]) == 2

    run0_u = update_cmds[0]["updates"]
    assert isinstance(run0_u[0]["u"], list) and run0_u[0].get("upsert") is True
    assert "$unset" in run0_u[1]["u"] and run0_u[1].get("upsert", False) is False
    assert "$rename" in run0_u[2]["u"] and run0_u[2].get("upsert", False) is False

    run1_u = update_cmds[1]["updates"]
    assert "$unset" in run1_u[0]["u"] and run1_u[0].get("upsert", False) is False
    assert isinstance(run1_u[1]["u"], list) and run1_u[1].get("upsert") is True

    run2_u = update_cmds[2]["updates"]
    assert isinstance(run2_u[0]["u"], list) and run2_u[0].get("upsert", False) is False
    assert isinstance(run2_u[1]["u"], list) and run2_u[1].get("upsert", False) is False

    # Execute B1 in separate sandbox for direct differential B1 vs B2 check + independent expected
    b1_ops = _ops(b1_map)
    b1_schema = LogicalSchema.from_dict(
        TEST_DB_NAME, {b1_map[k]: v for k, v in schema_spec.items()}
    )
    b1_res = SequentialExecutor(db).execute(b1_schema, b1_ops)

    b2_actual = {
        k: read_collection_documents(db, b2_map[k]) for k in ("C", "U")
    }
    b1_actual = {
        k: read_collection_documents(db, b1_map[k]) for k in ("C", "U")
    }
    expected_b2_docs = _expected_docs(b2_map)
    expected_b2_schema = LogicalSchema.from_dict(
        TEST_DB_NAME, {b2_map[k]: v for k, v in expected_final_spec.items()}
    )

    rep_b2 = assert_complete_migration_states(
        left_docs_by_coll={b2_map[k]: b2_actual[k] for k in ("C", "U")},
        right_docs_by_coll=expected_b2_docs,
        left_schema=b2_res.final_schema,
        right_schema=expected_b2_schema,
        initial_docs_by_coll={b2_map[k]: init_datasets[k] for k in ("C", "U")},
        touched_fields_by_coll={
            b2_map["C"]: {"nested_cfg", "drop1", "drop2", "src_val", "dst_existing", "num_s", "num_s2"},
            b2_map["U"]: {"tmp", "score"},
        },
        target_collections=(b2_map["C"], b2_map["U"]),
    )
    assert rep_b2.complete_migration_verified

    # B2 matches B1 exactly across docs & untouched fields (comparing with aligned names)
    assert_complete_migration_states(
        left_docs_by_coll={b2_map[k]: b2_actual[k] for k in ("C", "U")},
        right_docs_by_coll={b2_map[k]: b1_actual[k] for k in ("C", "U")},
        left_schema=b2_res.final_schema,
        right_schema=LogicalSchema.from_dict(
            TEST_DB_NAME,
            {
                b2_map[k]: {
                    fn: fl.data_type for fn, fl in b1_res.final_schema.collections[b1_map[k]].fields.items()
                }
                for k in ("C", "U")
            },
        ),
        initial_docs_by_coll={b2_map[k]: init_datasets[k] for k in ("C", "U")},
        touched_fields_by_coll={
            b2_map["C"]: {"nested_cfg", "drop1", "drop2", "src_val", "dst_existing", "num_s", "num_s2"},
            b2_map["U"]: {"tmp", "score"},
        },
        target_collections=(b2_map["C"], b2_map["U"]),
    )

    # Re-execute a built reusable plan in a separate sandbox without replanning
    replay_ops = _ops(replay_map)
    replay_schema = LogicalSchema.from_dict(
        TEST_DB_NAME, {replay_map[k]: v for k, v in schema_spec.items()}
    )
    replay_plan = build_b2_execution_plan(replay_ops, replay_schema)
    res_replay = execute_execution_plan(db, replay_plan)
    replay_actual = {
        replay_map[k]: read_collection_documents(db, replay_map[k]) for k in ("C", "U")
    }
    assert_complete_migration_states(
        left_docs_by_coll=replay_actual,
        right_docs_by_coll=_expected_docs(replay_map),
        left_schema=res_replay.final_schema,
        right_schema=LogicalSchema.from_dict(
            TEST_DB_NAME, {replay_map[k]: v for k, v in expected_final_spec.items()}
        ),
        initial_docs_by_coll={replay_map[k]: init_datasets[k] for k in ("C", "U")},
        touched_fields_by_coll={
            replay_map["C"]: {"nested_cfg", "drop1", "drop2", "src_val", "dst_existing", "num_s", "num_s2"},
            replay_map["U"]: {"tmp", "score"},
        },
        target_collections=(replay_map["C"], replay_map["U"]),
    )


def test_b2_and_plan_zero_write_rejections_and_tamper_guards(
    mongo_trace: tuple[Database[Any], _B2CommandListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    cmap = isolated_sandbox(
        {"c": [{"_id": 1, "a": "10"}], "empty": []}
    )
    cname, ename = cmap["c"], cmap["empty"]
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME, {cname: {"a": DataType.STRING}, ename: {}}
    )
    valid_prefix = AddAttrOp(cname, "ok", DataType.INT, 1)

    # 1. Valid prefix + invalid late op -> zero writes
    trace.events.clear()
    with pytest.raises(SchemaValidationError):
        execute_b2_migration(
            db,
            schema,
            [valid_prefix, CastAttrOp(cname, ("missing_field",), DataType.INT)],
        )
    assert trace.write_commands() == []

    # 2. Missing target collection -> zero writes
    schema_with_missing = LogicalSchema.from_dict(
        TEST_DB_NAME, {cname: {"a": DataType.STRING}, "no_such_coll": {}}
    )
    trace.events.clear()
    with pytest.raises(SchemaValidationError, match="does not exist"):
        execute_b2_migration(
            db,
            schema_with_missing,
            [valid_prefix, AddAttrOp("no_such_coll", "k", DataType.INT, 1)],
        )
    assert trace.write_commands() == []

    # 3. Empty (0-doc) target collection -> zero writes even on c first
    trace.events.clear()
    with pytest.raises(SchemaValidationError, match="empty"):
        execute_b2_migration(
            db,
            schema,
            [valid_prefix, AddAttrOp(ename, "k", DataType.INT, 1)],
        )
    assert trace.write_commands() == []

    # 4. Tampered candidate plans dispatch zero writes
    good_plan = build_b2_execution_plan(
        [AddAttrOp(cname, "ok", DataType.DOUBLE, -0.0)], schema
    )
    bad_plan_filter = replace(
        good_plan,
        client_calls=(
            replace(
                good_plan.client_calls[0],
                entries=(
                    replace(
                        good_plan.client_calls[0].entries[0],
                        filter_bson=_encode_bson_wrapper({"_id": 999}),
                    ),
                ),
            ),
        ),
    )
    trace.events.clear()
    with pytest.raises(PlanIntegrityError):
        execute_execution_plan(db, bad_plan_filter)
    assert trace.write_commands() == []

    # 5. Mocked coherent wrong scheduler inside build_execution_plan(P1) dispatches zero writes
    wrong_sched = schedule_operations([AddAttrOp(cname, "ok", DataType.DOUBLE, 99.0)], schema)
    trace.events.clear()
    with patch("src.execution_plans.schedule_operations", return_value=wrong_sched):
        with pytest.raises(DependencyAnalysisError, match="snapshot mismatch"):
            ExecutionPlanExecutor(db).execute(
                MigrationConfig.P1,
                [AddAttrOp(cname, "ok", DataType.DOUBLE, -0.0)],
                schema,
            )
    assert trace.write_commands() == []
    assert read_collection_documents(db, cname) == [{"_id": 1, "a": "10"}]


def test_b2_ordered_bulk_failure_aborts_without_fallback_or_rollback(
    mongo_trace: tuple[Database[Any], _B2CommandListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    cmap = isolated_sandbox(
        {
            "C": [{"_id": 1, "bad_num": "not_an_int", "keep_later": "still_here"}],
            "U": [{"_id": 2, "tag": "u"}],
        }
    )
    cname, uname = cmap["C"], cmap["U"]
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {
            cname: {"bad_num": DataType.STRING, "keep_later": DataType.STRING},
            uname: {"tag": DataType.STRING},
        },
    )
    ops: list[SchemaChangeOperation] = [
        # Run 0 on C: ADD succeeds -> CAST fails -> DELETE MUST NOT execute (ordered=True)
        AddAttrOp(cname, "added_first", DataType.INT, 1),
        CastAttrOp(cname, ("bad_num",), DataType.INT),
        DeleteFeatureOp(cname, "keep_later"),
        # Run 1 on U: MUST NOT execute after Run 0 aborts
        AddAttrOp(uname, "never_added", DataType.INT, 99),
    ]

    trace.events.clear()
    with pytest.raises(PlanExecutionError) as exc_info:
        OrderedBulkExecutor(db).execute(schema, ops)

    err = exc_info.value
    assert err.config == MigrationConfig.B2
    assert err.ordered is True
    assert err.rolled_back is False
    assert err.failed_call_index == 0
    assert err.collection == cname
    assert err.completed_call_results == ()
    assert err.write_errors  # BulkWriteError writeErrors preserved

    # Only 1 write attempt dispatched on C; U never written; keep_later never deleted
    writes = trace.update_commands()
    assert len(writes) == 1
    assert writes[0]["update"] == cname
    assert read_collection_documents(db, cname) == [
        {"_id": 1, "bad_num": "not_an_int", "keep_later": "still_here", "added_first": 1}
    ]
    assert read_collection_documents(db, uname) == [{"_id": 2, "tag": "u"}]


def test_reusable_execution_plans_active_configs_parity(
    mongo_trace: tuple[Database[Any], _B2CommandListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, _ = mongo_trace
    init_datasets = {
        "C": [{"_id": 1, "age": "21", "old": True, "old_name": "alice"}],
        "U": [{"_id": 2, "flag": "1", "drop_u": 0}],
    }
    schema_spec = {
        "C": {"age": DataType.STRING, "old": DataType.BOOL, "old_name": DataType.STRING},
        "U": {"flag": DataType.STRING, "drop_u": DataType.INT},
    }
    expected_schema_spec = {
        "C": {"age": DataType.INT, "name": DataType.STRING, "status": DataType.STRING},
        "U": {"flag": DataType.INT},
    }
    active_configs = (
        MigrationConfig.B1,
        MigrationConfig.B2,
        MigrationConfig.C1,
        MigrationConfig.C2,
        MigrationConfig.C3,
        MigrationConfig.P1,
    )

    for cfg in active_configs:
        cmap = isolated_sandbox(init_datasets)
        cname, uname = cmap["C"], cmap["U"]
        ops: list[SchemaChangeOperation] = [
            AddAttrOp(cname, "status", DataType.STRING, "ok"),
            DeleteFeatureOp(uname, "drop_u"),
            DeleteFeatureOp(cname, "old"),
            CastAttrOp(cname, ("age",), DataType.INT),
            CastAttrOp(uname, ("flag",), DataType.INT),
            RenameFeatureOp(cname, "old_name", "name"),
        ]
        schema = LogicalSchema.from_dict(
            TEST_DB_NAME, {cname: schema_spec["C"], uname: schema_spec["U"]}
        )
        plan = build_execution_plan(cfg, ops, schema)
        res = execute_execution_plan(db, plan)

        actual = {
            cname: read_collection_documents(db, cname),
            uname: read_collection_documents(db, uname),
        }
        expected = {
            cname: [{"_id": 1, "age": 21, "name": "alice", "status": "ok"}],
            uname: [{"_id": 2, "flag": 1}],
        }
        expected_schema = LogicalSchema.from_dict(
            TEST_DB_NAME,
            {cname: expected_schema_spec["C"], uname: expected_schema_spec["U"]},
        )
        rep = assert_complete_migration_states(
            left_docs_by_coll=actual,
            right_docs_by_coll=expected,
            left_schema=res.final_schema,
            right_schema=expected_schema,
            initial_docs_by_coll={cname: init_datasets["C"], uname: init_datasets["U"]},
            touched_fields_by_coll={
                cname: {"age", "old", "old_name", "name", "status"},
                uname: {"flag", "drop_u"},
            },
            target_collections=(cname, uname),
        )
        assert rep.complete_migration_verified


def test_b2_live_singleton_runs_and_empty_noop(
    mongo_trace: tuple[Database[Any], _B2CommandListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    init_datasets = {
        "A": [{"_id": 1, "x": "10"}],
        "B": [{"_id": 2, "y": "20"}],
    }
    cmap = isolated_sandbox(init_datasets)
    aname, bname = cmap["A"], cmap["B"]
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {aname: {"x": DataType.STRING}, bname: {"y": DataType.STRING}},
    )

    # Empty migration: 0 client calls, 0 writes, intact docs & schema
    trace.events.clear()
    empty_res = OrderedBulkExecutor(db).execute(schema, [])
    assert empty_res.call_records == ()
    assert trace.write_commands() == []

    # Singleton interleaved runs: A0, B1, A2 -> 3 ordered bulk_write calls (ordered=True)
    ops: list[SchemaChangeOperation] = [
        AddAttrOp(aname, "a_add", DataType.INT, 1),
        DeleteFeatureOp(bname, "y"),
        CastAttrOp(aname, ("x",), DataType.INT),
    ]
    trace.events.clear()
    res = OrderedBulkExecutor(db).execute(schema, ops)
    cmds = trace.update_commands()
    assert len(cmds) == 3
    assert [c["update"] for c in cmds] == [aname, bname, aname]
    assert all(c.get("ordered") is True for c in cmds)
    assert all(len(c["updates"]) == 1 for c in cmds)
    assert cmds[0]["updates"][0].get("upsert") is True
    assert "$unset" in cmds[1]["updates"][0]["u"]
    assert isinstance(cmds[2]["updates"][0]["u"], list)
    assert res.plan.accounting.contiguous_run_count == 3
    assert res.plan.accounting.planned_client_call_count == 3
    assert res.plan.accounting.planned_update_entry_count == 3

    actual = {aname: read_collection_documents(db, aname), bname: read_collection_documents(db, bname)}
    expected = {aname: [{"_id": 1, "x": 10, "a_add": 1}], bname: [{"_id": 2}]}
    expected_schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {aname: {"x": DataType.INT, "a_add": DataType.INT}, bname: {}},
    )
    rep = assert_complete_migration_states(
        left_docs_by_coll=actual,
        right_docs_by_coll=expected,
        left_schema=res.final_schema,
        right_schema=expected_schema,
        initial_docs_by_coll={aname: init_datasets["A"], bname: init_datasets["B"]},
        touched_fields_by_coll={aname: {"x", "a_add"}, bname: {"y"}},
        target_collections=(aname, bname),
    )
    assert rep.complete_migration_verified

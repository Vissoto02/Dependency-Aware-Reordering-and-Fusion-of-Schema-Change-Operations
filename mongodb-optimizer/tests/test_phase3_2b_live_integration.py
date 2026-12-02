"""Phase 3.2B live MongoDB integration tests: C4, prefix-ready P1, & strict oracle checks."""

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
from src.dependency import DependencyAnalysisError
from src.execution_plans import (
    MigrationConfig,
    PlanIntegrityError,
    build_c4_execution_plan,
    build_p1_execution_plan,
    execute_c4_migration,
    execute_execution_plan,
    execute_p1_migration,
    verify_execution_plan,
)
from src.executor import SequentialExecutor
from src.operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from src.scheduler import P1Representation, ReorderedScheduleSchemaRejectionError
from src.schema import LogicalSchema, LogicalSchemaValidator, SchemaValidationError
from src.types import DataType

MONGO_URI = "mongodb://127.0.0.1:27017"
TEST_DB_NAME = "sco_research_dev"


class _Phase32bTrace(monitoring.CommandListener):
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
def mongo_trace() -> Iterator[tuple[Database[Any], _Phase32bTrace]]:
    listener = _Phase32bTrace()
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
    mongo_trace: tuple[Database[Any], _Phase32bTrace],
) -> Iterator[Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]]]:
    db, _ = mongo_trace
    created: list[str] = []

    def _create(datasets: dict[str, list[dict[str, Any]]]) -> dict[str, str]:
        tag = uuid.uuid4().hex[:10]
        mapping: dict[str, str] = {}
        for logical_name, docs in datasets.items():
            phys = f"p32b_{logical_name}_{tag}"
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


def test_c4_and_p1_representations_live_equivalence_vs_b1_and_oracle(
    mongo_trace: tuple[Database[Any], _Phase32bTrace],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    oid = ObjectId("65000000000000000000032b")
    init_datasets = {
        "C": [
            {
                "_id": "c1",
                "a": "10",
                "c": "20",
                "d1": 1,
                "src_r": "ok",
                "untouched": {"k": -0.0, "n": Int64(2**40)},
            },
            {
                "_id": "c2",
                "a": "30",
                "c": None,
                "src_r": None,
                "untouched": {"k": -0.0, "n": Int64(2**40)},
            },
            {
                "_id": "c3",
                "c": "40",
                "dst_r": "stay",
                "untouched": {"k": -0.0, "n": Int64(2**40)},
            },
        ],
        "U": [{"_id": "u1", "x": "5", "drop_u": True, "id": oid}],
    }
    schema_spec = {
        "C": {
            "a": DataType.STRING,
            "c": DataType.STRING,
            "d1": DataType.INT,
            "src_r": DataType.STRING,
        },
        "U": {"x": DataType.STRING, "drop_u": DataType.BOOL},
    }
    expected_schema_spec = {
        "C": {
            "a": DataType.INT,
            "c": DataType.DOUBLE,
            "dst_r": DataType.STRING,
            "cfg": DataType.MAP,
        },
        "U": {"x": DataType.INT, "tag": DataType.STRING},
    }
    literal_map = {"dollar": "$a", "nz": -0.0, "big": Int64(2**40)}

    def _ops(cmap: dict[str, str]) -> list[SchemaChangeOperation]:
        cn, un = cmap["C"], cmap["U"]
        reused_cast = CastAttrOp(un, ("x",), DataType.INT)
        return [
            AddAttrOp(cn, "cfg", DataType.MAP, literal_map),
            DeleteFeatureOp(cn, "d1"),
            CastAttrOp(cn, ("a",), DataType.INT),
            reused_cast,
            CastAttrOp(cn, ("a", "c"), DataType.INT),  # middle blocked if a untouched before
            DeleteFeatureOp(un, "drop_u"),
            CastAttrOp(cn, ("c",), DataType.DOUBLE),
            RenameFeatureOp(cn, "src_r", "dst_r"),
            AddAttrOp(un, "tag", DataType.STRING, "$x"),
            reused_cast,
        ]

    def _expected_docs(cmap: dict[str, str]) -> dict[str, list[dict[str, Any]]]:
        cn, un = cmap["C"], cmap["U"]
        return {
            cn: [
                {
                    "_id": "c1",
                    "a": 10,
                    "c": 20.0,
                    "dst_r": "ok",
                    "untouched": {"k": -0.0, "n": Int64(2**40)},
                    "cfg": dict(literal_map),
                },
                {
                    "_id": "c2",
                    "a": 30,
                    "c": None,
                    "dst_r": None,
                    "untouched": {"k": -0.0, "n": Int64(2**40)},
                    "cfg": dict(literal_map),
                },
                {
                    "_id": "c3",
                    "a": None,
                    "c": 40.0,
                    "dst_r": "stay",
                    "untouched": {"k": -0.0, "n": Int64(2**40)},
                    "cfg": dict(literal_map),
                },
            ],
            un: [
                {"_id": "u1", "x": 5, "id": oid, "tag": "$x"},
            ],
        }

    # Execute B1 reference baseline + C4 + P1(explicit_dag) + P1(prefix_ready)
    b1_map = isolated_sandbox(init_datasets)
    b1_ops = _ops(b1_map)
    b1_schema = LogicalSchema.from_dict(
        TEST_DB_NAME, {b1_map[k]: v for k, v in schema_spec.items()}
    )
    SequentialExecutor(db).execute(b1_schema, b1_ops)
    b1_docs = {k: read_collection_documents(db, b1_map[k]) for k in ("C", "U")}

    wire_by_mode: dict[str, list[dict[str, Any]]] = {}
    for label in ("c4", "p1_dag", "p1_prefix"):
        cmap = isolated_sandbox(init_datasets)
        ops = _ops(cmap)
        schema = LogicalSchema.from_dict(
            TEST_DB_NAME, {cmap[k]: v for k, v in schema_spec.items()}
        )
        trace.events.clear()
        if label == "c4":
            with (
                patch("src.scheduler.build_dependency_graph", side_effect=AssertionError("C4 no DAG")),
                patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("C4 no DAG")),
            ):
                res = execute_c4_migration(db, schema, ops)
        elif label == "p1_dag":
            res = execute_p1_migration(
                db, schema, ops, representation=P1Representation.EXPLICIT_DAG
            )
            wire_by_mode[label] = trace.update_commands()
        else:
            with (
                patch("src.scheduler.build_dependency_graph", side_effect=AssertionError("Prefix P1 no DAG")),
                patch("src.scheduler.schedule_operations", side_effect=AssertionError("Prefix P1 no DAG P1")),
                patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("Prefix P1 no DAG")),
            ):
                res = execute_p1_migration(
                    db, schema, ops, representation=P1Representation.PREFIX_READY
                )
            wire_by_mode[label] = trace.update_commands()

        actual = {cmap[k]: read_collection_documents(db, cmap[k]) for k in ("C", "U")}
        expected = _expected_docs(cmap)
        expected_schema = LogicalSchema.from_dict(
            TEST_DB_NAME, {cmap[k]: v for k, v in expected_schema_spec.items()}
        )
        touched = {
            cmap["C"]: {"cfg", "d1", "a", "c", "src_r", "dst_r"},
            cmap["U"]: {"x", "drop_u", "tag"},
        }
        rep = assert_complete_migration_states(
            left_docs_by_coll=actual,
            right_docs_by_coll=expected,
            left_schema=res.final_schema,
            right_schema=expected_schema,
            initial_docs_by_coll={cmap[k]: init_datasets[k] for k in ("C", "U")},
            touched_fields_by_coll=touched,
            target_collections=(cmap["C"], cmap["U"]),
        )
        assert rep.complete_migration_verified

        # Differential B2-style check against B1 final documents
        assert_complete_migration_states(
            left_docs_by_coll={cmap[k]: actual[cmap[k]] for k in ("C", "U")},
            right_docs_by_coll={cmap[k]: b1_docs[k] for k in ("C", "U")},
            left_schema=res.final_schema,
            right_schema=expected_schema,
            initial_docs_by_coll={cmap[k]: init_datasets[k] for k in ("C", "U")},
            touched_fields_by_coll=touched,
            target_collections=(cmap["C"], cmap["U"]),
        )

    # Explicit-DAG vs prefix-ready P1 dispatched identical wire pipelines
    dag_updates = [cmd["updates"] for cmd in wire_by_mode["p1_dag"]]
    pref_updates = [cmd["updates"] for cmd in wire_by_mode["p1_prefix"]]
    assert BSON.encode({"w": dag_updates}) == BSON.encode({"w": pref_updates})


def test_c4_and_prefix_ready_zero_writes_on_rejection_and_tamper(
    mongo_trace: tuple[Database[Any], _Phase32bTrace],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    cmap = isolated_sandbox({"c": [{"_id": 1, "a": "5", "d": 1}], "empty": []})
    cname, ename = cmap["c"], cmap["empty"]
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME, {cname: {"a": DataType.STRING, "d": DataType.INT}, ename: {}}
    )
    ops: list[SchemaChangeOperation] = [
        AddAttrOp(cname, "ok", DataType.INT, 1),
        DeleteFeatureOp(cname, "d"),
        AddAttrOp(cname, "b", DataType.INT, 2),
    ]

    # 1. Expected post-reorder schema rejection -> direct scheduler raises; if C2 also invalid, zero writes
    from src.execution_plans import execute_migration
    from src.grouping import GroupingRejectionError
    from src.scheduler import schedule_c4_rolling_barrier, schedule_operations_prefix_ready

    class RejectPostReorderValidator(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, operations):
            indices = [o.original_index for o in operations if hasattr(o, "original_index")]
            if indices != list(range(len(operations))):
                raise SchemaValidationError("Forced post-reorder rejection")
            return super().validate_and_apply_sequence(initial_schema, operations)

    class RejectBothOptimizerAndC2Validator(LogicalSchemaValidator):
        def __init__(self) -> None:
            self.seq_calls = 0

        def validate_and_apply_sequence(self, initial_schema, operations):
            self.seq_calls += 1
            # Pass original validation passes (initial + scheduler intake) then reject subsequent revalidations
            indices = [o.original_index for o in operations if hasattr(o, "original_index")]
            if indices != list(range(len(operations))) or self.seq_calls >= 4:
                raise SchemaValidationError("Forced post-reorder & fallback rejection")
            return super().validate_and_apply_sequence(initial_schema, operations)

    trace.events.clear()
    with pytest.raises(ReorderedScheduleSchemaRejectionError):
        schedule_c4_rolling_barrier(ops, schema, validator=RejectPostReorderValidator())
    with pytest.raises(ReorderedScheduleSchemaRejectionError):
        schedule_operations_prefix_ready(ops, schema, validator=RejectPostReorderValidator())
    assert trace.write_commands() == []

    for cfg, p1_rep in (
        (MigrationConfig.C4, None),
        (MigrationConfig.P1, P1Representation.PREFIX_READY),
    ):
        trace.events.clear()
        with pytest.raises(GroupingRejectionError):
            execute_migration(
                db, cfg, ops, schema, validator=RejectBothOptimizerAndC2Validator(), p1_representation=p1_rep
            )
        assert trace.write_commands() == []

    # 2. Valid prefix + invalid late op -> zero writes
    trace.events.clear()
    with pytest.raises(SchemaValidationError):
        execute_c4_migration(
            db, schema, [AddAttrOp(cname, "ok", DataType.INT, 1), CastAttrOp(cname, ("missing",), DataType.INT)]
        )
    assert trace.write_commands() == []

    # 3. Empty collection -> zero writes
    trace.events.clear()
    with pytest.raises(SchemaValidationError, match="empty"):
        execute_p1_migration(
            db,
            schema,
            [AddAttrOp(cname, "ok", DataType.INT, 1), AddAttrOp(ename, "k", DataType.INT, 1)],
            representation=P1Representation.PREFIX_READY,
        )
    assert trace.write_commands() == []

    # 4. Tampered representation / DB identity -> zero writes
    pref_plan = build_p1_execution_plan(
        ops, schema, representation=P1Representation.PREFIX_READY
    )
    trace.events.clear()
    tampered_pref = replace(pref_plan, scheduler_representation="explicit_dag")
    with pytest.raises(PlanIntegrityError, match="dag_node_count"):
        verify_execution_plan(tampered_pref)
    with pytest.raises(PlanIntegrityError, match="unaccepted"):
        execute_execution_plan(db, tampered_pref)
    with pytest.raises(PlanIntegrityError, match="database schema identity"):
        execute_execution_plan(
            db,
            pref_plan,
            expected_initial_schema=LogicalSchema.from_dict(
                "wrong_db", {cname: {"a": DataType.STRING, "d": DataType.INT}, ename: {}}
            ),
        )
    assert trace.write_commands() == []
    assert read_collection_documents(db, cname) == [{"_id": 1, "a": "5", "d": 1}]

"""Phase 3.2R final release patch live MongoDB integration tests (Blocker A & Blocker B)."""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import replace
from typing import Any, Callable, Iterator
from unittest.mock import patch
import uuid

from bson import BSON
import pytest
from pymongo import MongoClient, monitoring
from pymongo.database import Database

from src import (
    AddAttrOp,
    DataType,
    DeleteFeatureOp,
    LogicalSchema,
    LogicalSchemaValidator,
    MigrationConfig,
    P1Representation,
    PlanIntegrityError,
    ReorderedScheduleSchemaRejectionError,
    SchemaChangeOperation,
    SchemaValidationError,
    build_execution_plan,
    execute_execution_plan,
)
from src import execution_plans as ep
from src import scheduler as sch
from src.bson_equivalence import assert_complete_migration_states, read_collection_documents
from src.dependency import DependencyAnalysisError
from src.execution_plans import _ACCEPTED_PLAN_RECORDS
from src.grouping import stable_group_by_collection

MONGO_URI = "mongodb://127.0.0.1:27017"
TEST_DB_NAME = "sco_research_dev"


class _PatchWriteTrace(monitoring.CommandListener):
    def __init__(self) -> None:
        self.events: list[tuple[str, dict[str, Any]]] = []

    def started(self, event: monitoring.CommandStartedEvent) -> None:
        self.events.append((event.command_name, dict(event.command)))

    def succeeded(self, event: monitoring.CommandSucceededEvent) -> None:
        pass

    def failed(self, event: monitoring.CommandFailedEvent) -> None:
        pass

    def write_commands(self) -> list[dict[str, Any]]:
        return [
            cmd
            for name, cmd in self.events
            if name in ("update", "insert", "delete", "bulkWrite", "findAndModify")
        ]


@pytest.fixture()
def mongo_trace() -> Iterator[tuple[Database[Any], _PatchWriteTrace]]:
    listener = _PatchWriteTrace()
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
    mongo_trace: tuple[Database[Any], _PatchWriteTrace],
) -> Iterator[Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]]]:
    db, _ = mongo_trace
    created: list[str] = []

    def _create(datasets: dict[str, list[dict[str, Any]]]) -> dict[str, str]:
        tag = uuid.uuid4().hex[:10]
        mapping: dict[str, str] = {}
        for logical_name, docs in datasets.items():
            phys = f"p32rp_{logical_name}_{tag}"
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


def _wire_bytes(trace: _PatchWriteTrace) -> bytes:
    return bytes(
        BSON.encode(
            {"w": [(cmd["update"], cmd["updates"]) for cmd in trace.write_commands() if "update" in cmd]}
        )
    )


def _reset_phys(
    db: Database[Any], cmap: dict[str, str], datasets: dict[str, list[dict[str, Any]]]
) -> None:
    for logical, docs in datasets.items():
        phys = cmap[logical]
        db[phys].drop()
        db[phys].insert_many([dict(d) for d in docs])


def test_patch_live_blocker_a_and_blocker_b_counterexamples_zero_writes_and_reuse(
    mongo_trace: tuple[Database[Any], _PatchWriteTrace],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    datasets = {
        "A": [{"_id": 1, "old": 1}],
        "B": [{"_id": 1, "keep": 7}],
    }
    cmap = isolated_sandbox(datasets)
    ca, cb = cmap["A"], cmap["B"]
    schema = LogicalSchema.from_dict(TEST_DB_NAME, {ca: {"old": DataType.INT}, cb: {"keep": DataType.INT}})

    def _make_ops(x_val: int) -> list[SchemaChangeOperation]:
        return [
            AddAttrOp(ca, "x", DataType.INT, x_val),
            AddAttrOp(cb, "q", DataType.INT, 9),
            DeleteFeatureOp(ca, "old"),
            AddAttrOp(ca, "y", DataType.INT, 2),
        ]

    ops_a = _make_ops(1)
    ops_b = _make_ops(17)

    c2_plan = build_execution_plan(MigrationConfig.C2, ops_a, schema)
    c3_plan = build_execution_plan(MigrationConfig.C3, ops_a, schema)
    assert c2_plan.actual_emitted_occurrence_indices == (0, 2, 3, 1)
    assert c3_plan.actual_emitted_occurrence_indices == (0, 2, 3, 1)

    _reset_phys(db, cmap, datasets)
    trace.events.clear()
    c2_res = execute_execution_plan(
        db,
        c2_plan,
        expected_config=MigrationConfig.C2,
        expected_initial_schema=schema,
        expected_operations=ops_a,
    )
    c2_wire = _wire_bytes(trace)
    c2_docs = {ca: read_collection_documents(db, ca), cb: read_collection_documents(db, cb)}

    class RejectCorrectOrder(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, seq_ops):
            if tuple(getattr(o, "original_index", None) for o in seq_ops) == (0, 3, 2, 1):
                raise SchemaValidationError("source request rejection")
            return super().validate_and_apply_sequence(initial_schema, seq_ops)

    class RejectOffPolicyOnce(LogicalSchemaValidator):
        def __init__(self) -> None:
            self.hit = False

        def validate_and_apply_sequence(self, initial_schema, seq_ops):
            if tuple(getattr(o, "original_index", None) for o in seq_ops) == (0, 2, 3, 1) and not self.hit:
                self.hit = True
                raise SchemaValidationError("reject wrong candidate")
            return super().validate_and_apply_sequence(initial_schema, seq_ops)

    for cfg, rep, fn_name, extra in (
        (MigrationConfig.C4, None, "schedule_c4_rolling_barrier", {}),
        (MigrationConfig.P1, "explicit_dag", "schedule_operations", {"raise_on_revalidation_failure": True}),
        (MigrationConfig.P1, "prefix_ready", "schedule_operations_prefix_ready", {}),
    ):
        # Positive control: correct order [0, 3, 2, 1] and graph-free invariance for C4/prefix_ready.
        with ExitStack() as build_guards:
            if cfg == MigrationConfig.C4 or rep == "prefix_ready":
                build_guards.enter_context(
                    patch.object(ep, "build_dependency_graph", side_effect=AssertionError("no DAG"))
                )
                build_guards.enter_context(
                    patch.object(sch, "build_dependency_graph", side_effect=AssertionError("no DAG"))
                )
            good = build_execution_plan(cfg, ops_a, schema, p1_representation=rep)
        assert good.actual_emitted_occurrence_indices == (0, 3, 2, 1)

        # Positive reuse without replanning or rebuilding DAGs.
        with ExitStack() as reuse_guards:
            for mod, attr in ((ep, fn_name), (sch, "build_dependency_graph"), (ep, "build_dependency_graph")):
                reuse_guards.enter_context(
                    patch.object(mod, attr, side_effect=AssertionError("reuse replanned"))
                )
            for _ in range(2):
                _reset_phys(db, cmap, datasets)
                trace.events.clear()
                res = execute_execution_plan(
                    db,
                    good,
                    expected_config=cfg,
                    expected_p1_representation=rep,
                    expected_initial_schema=schema,
                    expected_operations=ops_a,
                )
                assert len(trace.write_commands()) == 2
                assert res.final_schema == c2_res.final_schema

        # Blocker A1: Coherent wrong scheduler return [0, 2, 3, 1] rejected before admission/fallback/writes.
        _reset_phys(db, cmap, datasets)
        out = getattr(sch, fn_name)(ops_a, schema, **extra)
        wrong = replace(
            out,
            scheduled_occurrences=c3_plan.scheduled_occurrences,
            scheduled_operations=c3_plan.scheduled_operations,
            reordered_op_count=c3_plan.accounting.displaced_occurrence_count,
        )
        before_keys = set(_ACCEPTED_PLAN_RECORDS.keys())
        trace.events.clear()
        with (
            patch.object(ep, fn_name, return_value=wrong),
            patch.object(ep, "stable_group_by_collection", wraps=stable_group_by_collection) as spy_g,
        ):
            with pytest.raises(PlanIntegrityError, match="policy"):
                build_execution_plan(cfg, ops_a, schema, p1_representation=rep)
            assert spy_g.call_count == 0
        assert trace.write_commands() == []
        current_keys = set(_ACCEPTED_PLAN_RECORDS.keys())
        assert not (current_keys - before_keys)
        assert id(good) in current_keys
        assert db[ca].find_one({"_id": 1}) == {"_id": 1, "old": 1}

        # Blocker A2: Patched _consolidation_family producing [0, 2, 3, 1] rejected before fallback/writes.
        _reset_phys(db, cmap, datasets)
        fault_a2 = RejectOffPolicyOnce()
        trace.events.clear()
        with (
            patch.object(sch, "_consolidation_family", return_value="RENAME"),
            patch.object(ep, "stable_group_by_collection", wraps=stable_group_by_collection) as spy_g,
        ):
            with pytest.raises((PlanIntegrityError, DependencyAnalysisError), match="policy"):
                build_execution_plan(cfg, ops_a, schema, validator=fault_a2, p1_representation=rep)
            assert fault_a2.hit is False
            assert spy_g.call_count == 0
        assert trace.write_commands() == []
        assert db[ca].find_one({"_id": 1}) == {"_id": 1, "old": 1}

        # Genuine fallback in originating attempt -> wire BSON matches direct C2 & reusable without fault validator.
        fb = build_execution_plan(
            cfg, ops_a, schema, validator=RejectCorrectOrder(), p1_representation=rep
        )
        assert fb.fallback_used and fb.actual_config == MigrationConfig.C2
        with ExitStack() as fb_guards:
            for mod, attr in ((ep, fn_name), (sch, "build_dependency_graph"), (ep, "build_dependency_graph")):
                fb_guards.enter_context(
                    patch.object(mod, attr, side_effect=AssertionError("fb reuse replanned"))
                )
            for _ in range(2):
                _reset_phys(db, cmap, datasets)
                trace.events.clear()
                fb_res = execute_execution_plan(
                    db,
                    fb,
                    expected_config=cfg,
                    expected_p1_representation=rep,
                    expected_initial_schema=schema,
                    expected_operations=ops_a,
                )
                assert _wire_bytes(trace) == c2_wire
                assert_complete_migration_states(
                    left_docs_by_coll=c2_docs,
                    right_docs_by_coll={
                        ca: read_collection_documents(db, ca),
                        cb: read_collection_documents(db, cb),
                    },
                    left_schema=c2_res.final_schema,
                    right_schema=fb_res.final_schema,
                    initial_docs_by_coll={ca: datasets["A"], cb: datasets["B"]},
                    touched_fields_by_coll={ca: {"x", "old", "y"}, cb: {"q"}},
                )

        # Blocker B: Standalone rejection from request A cannot transfer to request B (x=17) or identical A'.
        with pytest.raises(ReorderedScheduleSchemaRejectionError) as caught:
            getattr(sch, fn_name)(ops_a, schema, validator=RejectCorrectOrder(), **extra)
        saved_err = caught.value

        for transfer_ops in (ops_b, ops_a):
            _reset_phys(db, cmap, datasets)
            trace.events.clear()
            with (
                patch.object(ep, fn_name, side_effect=saved_err),
                patch.object(ep, "stable_group_by_collection", wraps=stable_group_by_collection) as spy_g,
            ):
                with pytest.raises(PlanIntegrityError, match="active planning attempt"):
                    build_execution_plan(cfg, transfer_ops, schema, p1_representation=rep)
                assert spy_g.call_count == 0
            assert trace.write_commands() == []
            assert db[ca].find_one({"_id": 1}) == {"_id": 1, "old": 1}

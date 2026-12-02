"""Phase 3.2R live MongoDB integration tests: F1-F4 trust boundaries, fallback reuse, and immutability."""

from __future__ import annotations

import uuid
from dataclasses import replace
from typing import Any, Callable, Iterator
from unittest.mock import patch

import pytest
from bson import ObjectId
from pymongo import MongoClient, monitoring
from pymongo.database import Database

from src import (
    FALLBACK_REASON_PREFIX,
    AddAttrOp,
    CastAttrOp,
    DataType,
    DeleteFeatureOp,
    ExecutionPlanExecutor,
    LogicalSchema,
    LogicalSchemaValidator,
    MigrationConfig,
    OrderedBulkExecutor,
    P1Representation,
    PlanExecutionError,
    PlanIntegrityError,
    RenameFeatureOp,
    ReorderedScheduleSchemaRejectionError,
    SchemaChangeOperation,
    SchemaValidationError,
    build_c4_execution_plan,
    build_execution_plan,
    build_p1_execution_plan,
    execute_execution_plan,
    execute_migration,
    verify_execution_plan,
)
from src.bson_equivalence import assert_complete_migration_states, read_collection_documents
from src.execution_plans import _derive_calls_and_accounting
from src.executor import SequentialExecutor
from src.grouping import stable_group_by_collection
from src.scheduler import schedule_operations

MONGO_URI = "mongodb://127.0.0.1:27017"
TEST_DB_NAME = "sco_research_dev"


class _Phase32rTrace(monitoring.CommandListener):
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
def mongo_trace() -> Iterator[tuple[Database[Any], _Phase32rTrace]]:
    listener = _Phase32rTrace()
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
    mongo_trace: tuple[Database[Any], _Phase32rTrace],
) -> Iterator[Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]]]:
    db, _ = mongo_trace
    created: list[str] = []

    def _create(datasets: dict[str, list[dict[str, Any]]]) -> dict[str, str]:
        tag = uuid.uuid4().hex[:10]
        mapping: dict[str, str] = {}
        for logical_name, docs in datasets.items():
            phys = f"p32r_{logical_name}_{tag}"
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


def _reset_phys(db: Database[Any], cmap: dict[str, str], datasets: dict[str, list[dict[str, Any]]]) -> None:
    for logical, docs in datasets.items():
        phys = cmap[logical]
        db[phys].drop()
        db[phys].insert_many([dict(d) for d in docs])


def test_f1_live_off_policy_copied_external_rejected_zero_writes_and_accepted_reused(
    mongo_trace: tuple[Database[Any], _Phase32rTrace],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    datasets = {
        "A": [
            {"_id": "a1", "old": 7, "s": "10"},
            {"_id": "a2", "old": 9, "s": None},
        ],
        "B": [
            {"_id": "b1", "p": 3},
        ],
    }
    cmap = isolated_sandbox(datasets)
    ca, cb = cmap["A"], cmap["B"]
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {
            ca: {"old": DataType.INT, "s": DataType.STRING},
            cb: {"p": DataType.INT},
        },
    )
    ops: list[SchemaChangeOperation] = [
        AddAttrOp(ca, "new_x", DataType.INT, 1),
        AddAttrOp(cb, "q", DataType.INT, 2),
        DeleteFeatureOp(ca, "old"),
        AddAttrOp(ca, "new_y", DataType.INT, 3),
    ]

    # Run sequential B1 oracle once to get authoritative expected state per collection.
    b1_seq = SequentialExecutor(db, require_non_empty_collections=True).execute(schema, ops)
    expected_b1_docs = {
        ca: read_collection_documents(db, ca),
        cb: read_collection_documents(db, cb),
    }

    for cfg, p1_rep in (
        (MigrationConfig.C4, None),
        (MigrationConfig.P1, P1Representation.EXPLICIT_DAG),
        (MigrationConfig.P1, P1Representation.PREFIX_READY),
        (MigrationConfig.B2, None),
    ):
        _reset_phys(db, cmap, datasets)
        if p1_rep == P1Representation.EXPLICIT_DAG or cfg in (MigrationConfig.C4, MigrationConfig.P1):
            # Build graph-free checks where required.
            if cfg == MigrationConfig.C4 or p1_rep == P1Representation.PREFIX_READY:
                with patch(
                    "src.execution_plans.build_dependency_graph",
                    side_effect=AssertionError("Graph-free config must not build DAG"),
                ):
                    accepted = build_execution_plan(cfg, ops, schema, p1_representation=p1_rep)
            else:
                accepted = build_execution_plan(cfg, ops, schema, p1_representation=p1_rep)
        else:
            accepted = build_execution_plan(cfg, ops, schema)

        if cfg in (MigrationConfig.C4, MigrationConfig.P1):
            c3 = build_execution_plan(MigrationConfig.C3, ops, schema)
            c3_calls, c3_final, c3_acc = _derive_calls_and_accounting(
                cfg,
                accepted.original_occurrences,
                c3.scheduled_occurrences,
                schema,
                LogicalSchemaValidator(),
                dag_node_count=accepted.accounting.dag_node_count,
                dag_edge_count=accepted.accounting.dag_edge_count,
                planning_time_ms=accepted.accounting.planning_time_ms,
            )
            forged = replace(
                accepted,
                scheduled_occurrences=c3.scheduled_occurrences,
                frozen_final_schema=c3_final,
                client_calls=c3_calls,
                accounting=c3_acc,
                actual_emitted_occurrence_indices=c3.actual_emitted_occurrence_indices,
            )
            # Calling diagnostic verify() never grants admission.
            forged.verify()
            trace.events.clear()
            with pytest.raises(PlanIntegrityError, match="unaccepted"):
                execute_execution_plan(db, forged)
            assert trace.write_commands() == []

        # Exact field-equal copy rejected via all executors without dispatching writes.
        copied = replace(accepted)
        trace.events.clear()
        with pytest.raises(PlanIntegrityError, match="unaccepted"):
            execute_execution_plan(db, copied)
        with pytest.raises(PlanIntegrityError, match="unaccepted"):
            ExecutionPlanExecutor(db).execute_plan(copied)
        if cfg == MigrationConfig.B2:
            with pytest.raises(PlanIntegrityError, match="unaccepted"):
                OrderedBulkExecutor(db).execute_plan(copied)
        assert trace.write_commands() == []
        assert read_collection_documents(db, ca) == datasets["A"]
        assert read_collection_documents(db, cb) == datasets["B"]

        # Repeatedly execute the SAME accepted instance twice against reset datasets with zero scheduling/DAGs.
        for _attempt in range(2):
            _reset_phys(db, cmap, datasets)
            trace.events.clear()
            with (
                patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("no DAG reuse")),
                patch("src.execution_plans.schedule_c4_rolling_barrier", side_effect=AssertionError("no C4 reuse")),
                patch("src.execution_plans.schedule_operations", side_effect=AssertionError("no DAG P1 reuse")),
                patch(
                    "src.execution_plans.schedule_operations_prefix_ready",
                    side_effect=AssertionError("no prefix P1 reuse"),
                ),
            ):
                res = execute_execution_plan(db, accepted)
            assert res.applied is True
            assert res.final_schema == b1_seq.final_schema
            assert_complete_migration_states(
                left_docs_by_coll=expected_b1_docs,
                right_docs_by_coll={
                    ca: read_collection_documents(db, ca),
                    cb: read_collection_documents(db, cb),
                },
                left_schema=b1_seq.final_schema,
                right_schema=res.final_schema,
                initial_docs_by_coll={ca: datasets["A"], cb: datasets["B"]},
                touched_fields_by_coll={ca: {"new_x", "old", "new_y"}, cb: {"q"}},
            )


def test_f2_live_fabricated_fallback_blocked_and_genuine_fallback_reusable(
    mongo_trace: tuple[Database[Any], _Phase32rTrace],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    datasets = {
        "Z": [{"_id": ObjectId("65000000000000000000032f"), "a": "ok", "d1": 10}],
        "A": [{"_id": "row1", "x": "123"}],
    }
    cmap = isolated_sandbox(datasets)
    cz, ca = cmap["Z"], cmap["A"]
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {cz: {"a": DataType.STRING, "d1": DataType.INT}, ca: {"x": DataType.STRING}},
    )
    ops: list[SchemaChangeOperation] = [
        AddAttrOp(cz, "n1", DataType.INT, 1),
        CastAttrOp(ca, ("x",), DataType.INT),
        DeleteFeatureOp(cz, "d1"),
        AddAttrOp(cz, "n2", DataType.INT, 2),
    ]

    direct_c2 = build_execution_plan(MigrationConfig.C2, ops, schema)
    fake_fb = replace(
        direct_c2,
        requested_config=MigrationConfig.P1,
        requested_scheduler_representation="explicit_dag",
        fallback_used=True,
        fallback_reason=f"{FALLBACK_REASON_PREFIX}[P1(explicit_dag)]: synthetic fabrication",
    )

    trace.events.clear()
    with pytest.raises(PlanIntegrityError, match="provenance"):
        verify_execution_plan(fake_fb, verify_policy_schedule=True)
    with pytest.raises(PlanIntegrityError, match="provenance"):
        verify_execution_plan(fake_fb, verify_policy_schedule=False)
    with pytest.raises(PlanIntegrityError, match="provenance"):
        execute_execution_plan(db, fake_fb)
    assert trace.write_commands() == []
    assert read_collection_documents(db, cz) == datasets["Z"]

    c2_indices = list(direct_c2.actual_emitted_occurrence_indices)

    class RejectPostReorder(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, seq_ops):
            indices = [o.original_index for o in seq_ops if hasattr(o, "original_index")]
            if indices not in (list(range(len(seq_ops))), c2_indices):
                raise SchemaValidationError("Live post-reorder schema revalidation rejected")
            return super().validate_and_apply_sequence(initial_schema, seq_ops)

    fault = RejectPostReorder()
    _reset_phys(db, cmap, datasets)
    c2_res = execute_execution_plan(db, direct_c2)
    expected_c2_docs = {
        cz: read_collection_documents(db, cz),
        ca: read_collection_documents(db, ca),
    }

    for req_cfg, p1_rep in (
        (MigrationConfig.C4, None),
        (MigrationConfig.P1, P1Representation.PREFIX_READY),
        (MigrationConfig.P1, P1Representation.EXPLICIT_DAG),
    ):
        fb_plan = build_execution_plan(
            req_cfg, ops, schema, validator=fault, p1_representation=p1_rep
        )
        copied_fb = replace(fb_plan)
        trace.events.clear()
        with pytest.raises(PlanIntegrityError, match="provenance"):
            execute_execution_plan(db, copied_fb)
        assert trace.write_commands() == []

        # Genuine fallback executes repeatedly WITHOUT the fault validator & with zero scheduler/DAG calls.
        for _repeat in range(2):
            _reset_phys(db, cmap, datasets)
            trace.events.clear()
            with (
                patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("no DAG reuse")),
                patch("src.execution_plans.schedule_c4_rolling_barrier", side_effect=AssertionError("no C4 reuse")),
                patch("src.execution_plans.schedule_operations", side_effect=AssertionError("no DAG P1 reuse")),
                patch(
                    "src.execution_plans.schedule_operations_prefix_ready",
                    side_effect=AssertionError("no prefix P1 reuse"),
                ),
            ):
                fb_exec = execute_execution_plan(db, fb_plan)
            assert fb_exec.fallback_used is True
            assert fb_exec.requested_config == req_cfg
            assert fb_exec.actual_config == MigrationConfig.C2
            assert fb_exec.scheduler_representation is None
            assert fb_exec.plan.client_calls == direct_c2.client_calls
            assert fb_exec.final_schema == c2_res.final_schema
            assert_complete_migration_states(
                left_docs_by_coll=expected_c2_docs,
                right_docs_by_coll={
                    cz: read_collection_documents(db, cz),
                    ca: read_collection_documents(db, ca),
                },
                left_schema=c2_res.final_schema,
                right_schema=fb_exec.final_schema,
                initial_docs_by_coll={cz: datasets["Z"], ca: datasets["A"]},
                touched_fields_by_coll={cz: {"n1", "d1", "n2"}, ca: {"x"}},
            )


def test_f3_live_counterexamples_zero_writes_and_post_write_failure_stops_cleanly(
    mongo_trace: tuple[Database[Any], _Phase32rTrace],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    datasets = {
        "A": [{"_id": 1, "bad": "not_an_int"}],
        "B": [{"_id": 2, "p": 1}],
    }
    cmap = isolated_sandbox(datasets)
    ca, cb = cmap["A"], cmap["B"]
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME, {ca: {"bad": DataType.STRING}, cb: {"p": DataType.INT}}
    )
    ops: list[SchemaChangeOperation] = [
        AddAttrOp(ca, "x", DataType.INT, 1),
        AddAttrOp(cb, "q", DataType.INT, 2),
        AddAttrOp(ca, "y", DataType.INT, 3),
    ]

    # Counterexample A live: zero fallback, zero writes.
    sched = schedule_operations(ops, schema)
    broken = replace(
        sched,
        fell_back_to_original=True,
        fallback_reason="invariant failed",
        scheduled_occurrences=(),
    )
    trace.events.clear()
    with (
        patch("src.execution_plans.schedule_operations", return_value=broken),
        patch("src.execution_plans.stable_group_by_collection", wraps=stable_group_by_collection) as spy_group,
    ):
        with pytest.raises(PlanIntegrityError, match="fell_back_to_original"):
            execute_migration(
                db,
                MigrationConfig.P1,
                ops,
                schema,
                p1_representation=P1Representation.EXPLICIT_DAG,
            )
    assert spy_group.call_count == 0
    assert trace.write_commands() == []
    assert read_collection_documents(db, ca) == datasets["A"]

    # Counterexample B live: early ReorderedScheduleSchemaRejectionError -> zero fallback, zero writes.
    early = ReorderedScheduleSchemaRejectionError(
        config_label="P1(prefix_ready)",
        reason="early injected error",
        original_error=SchemaValidationError("early injected error"),
    )
    trace.events.clear()
    with (
        patch("src.scheduler._prepare_bucketed_occurrences", side_effect=early),
        patch("src.execution_plans.stable_group_by_collection", wraps=stable_group_by_collection) as spy_group,
    ):
        with pytest.raises(PlanIntegrityError, match="revalidation boundary"):
            execute_migration(
                db,
                MigrationConfig.P1,
                ops,
                schema,
                p1_representation=P1Representation.PREFIX_READY,
            )
    assert spy_group.call_count == 0
    assert trace.write_commands() == []

    # Post-write runtime failure stops cleanly without C2 recovery or rollback.
    failing_ops: list[SchemaChangeOperation] = [
        AddAttrOp(ca, "ok", DataType.INT, 1),
        CastAttrOp(ca, ("bad",), DataType.INT),
    ]
    with pytest.raises(PlanExecutionError) as exec_err:
        execute_migration(db, MigrationConfig.P1, failing_ops, schema)
    assert exec_err.value.rolled_back is False
    # First stage ($set ok=1) already ran before failing stage / call, verifying no silent rollback.
    # Single fused pipeline failed atomically inside update_many so bad docs rejected cleanly.
    assert exec_err.value.config == MigrationConfig.P1


def test_f4_live_executed_result_and_nested_decisions_immutable(
    mongo_trace: tuple[Database[Any], _Phase32rTrace],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, _ = mongo_trace
    cmap = isolated_sandbox({"C": [{"_id": 1, "x": "42", "old": 7}]})
    cname = cmap["C"]
    schema = LogicalSchema.from_dict(TEST_DB_NAME, {cname: {"x": DataType.STRING, "old": DataType.INT}})
    ops: list[SchemaChangeOperation] = [
        AddAttrOp(cname, "a", DataType.INT, 1),
        AddAttrOp(cname, "b", DataType.INT, 2),
        CastAttrOp(cname, ("x",), DataType.INT),
        RenameFeatureOp(cname, "old", "renamed_old"),
    ]
    result = execute_migration(
        db, MigrationConfig.P1, ops, schema, p1_representation=P1Representation.PREFIX_READY
    )
    assert result.applied is True
    assert result.call_records

    rec = result.call_records[0]
    with pytest.raises(AttributeError):
        result.__init__(result.plan, result.initial_schema, result.final_schema, (), False)  # type: ignore[misc]
    with pytest.raises(AttributeError):
        rec.__init__(0, cname, rec.dispatch_mode, False, (), 0, 0, 0, 0)  # type: ignore[misc]

    decisions = [
        dec
        for call in result.plan.client_calls
        for entry in call.entries
        for dec in entry.consolidated_decisions
    ]
    assert decisions
    for dec in decisions:
        with pytest.raises(AttributeError):
            dec.__init__("tampered", "tampered", False, "tampered")  # type: ignore[misc]

"""Phase 3.4A unit tests: complete single-build planning timing, zero-gap intervals, trust & P1 isolation (Task F)."""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import replace
import inspect
from typing import Any
from unittest.mock import patch

import pytest

from src import (
    AddAttrOp,
    CastAttrOp,
    DataType,
    DeleteFeatureOp,
    ExecutionPlanExecutor,
    LogicalSchema,
    LogicalSchemaValidator,
    MeasuredMigrationResult,
    MigrationConfig,
    P1Representation,
    PlanIntegrityError,
    PlannedBuildMeasurement,
    RenameFeatureOp,
    SchemaChangeOperation,
    SchemaValidationError,
    build_execution_plan,
    execute_accepted_plan_measured,
    execute_execution_plan,
    measure_plan_build,
    run_measured_migration,
)
from src import dependency as dep_mod
from src import execution_plans as ep
from src import fusion_feasibility as fu_mod
from src import generator as gen_mod
from src import grouping as grp_mod
from src import policy_check as pol_mod
from src import scheduler as sch_mod
from src import stage_consolidation as sc_mod
from src.execution_plans import _ACCEPTED_PLAN_RECORDS, _lookup_accepted_plan_record


def _sample_schema() -> LogicalSchema:
    return LogicalSchema.from_dict(
        "db",
        {
            "A": {"s": DataType.STRING, "old": DataType.INT, "r": DataType.STRING},
            "B": {"b1": DataType.STRING},
        },
    )


def _sample_ops() -> list[SchemaChangeOperation]:
    return [
        AddAttrOp("A", "x", DataType.INT, 1),
        CastAttrOp("B", ("b1",), DataType.INT),
        DeleteFeatureOp("A", "old"),
        CastAttrOp("A", ("s",), DataType.INT),
        AddAttrOp("A", "y", DataType.INT, 2),
        RenameFeatureOp("A", "r", "r2"),
    ]


class _MockCursor:
    def __init__(self, count: int) -> None:
        self._count = count


class _MockCollection:
    def __init__(self, db: "_MockDb", name: str) -> None:
        self._db = db
        self.name = name

    @property
    def write_concern(self) -> Any:
        return self._db.write_concern

    def count_documents(self, flt: dict[str, Any], limit: int = 0) -> int:
        del flt, limit
        return self._db.counts.get(self.name, 0)

    def update_many(self, flt: dict[str, Any], upd: Any, upsert: bool = False) -> Any:
        self._db.write_calls.append(("update_many", self.name, flt, upd, upsert))
        return type("Res", (), {"matched_count": 1, "modified_count": 1, "upserted_id": None})()

    def bulk_write(self, requests: list[Any], ordered: bool = True) -> Any:
        self._db.write_calls.append(("bulk_write", self.name, len(requests), ordered))
        return type(
            "BulkRes",
            (),
            {"matched_count": len(requests), "modified_count": len(requests), "upserted_count": 0, "upserted_ids": {}},
        )()


class _MockWriteConcern:
    def __init__(self, acknowledged: bool = True, doc: dict[str, Any] | None = None) -> None:
        self.acknowledged = acknowledged
        self.document = dict(doc or ({} if acknowledged else {"w": 0}))


class _MockDb:
    def __init__(self, counts: dict[str, int], *, acknowledged: bool = True) -> None:
        self.name = "db"
        self.counts = dict(counts)
        self.write_concern = _MockWriteConcern(acknowledged=acknowledged)
        self.read_preference = type("RP", (), {"name": "Primary"})()
        self.write_calls: list[Any] = []

    def list_collection_names(self) -> list[str]:
        return list(self.counts.keys())

    def __getitem__(self, name: str) -> _MockCollection:
        return _MockCollection(self, name)


def test_f1_complete_planning_timer_covers_freeze_through_registration_and_single_dag() -> None:
    schema = _sample_schema()
    ops = _sample_ops()

    # Verify exact single-build DAG invariant:
    # 0 DAGs for B1..C4 and P1(prefix_ready); 1 DAG for P1(explicit_dag).
    for cfg, rep, expected_dags in (
        (MigrationConfig.B1, None, 0),
        (MigrationConfig.B2, None, 0),
        (MigrationConfig.C1, None, 0),
        (MigrationConfig.C2, None, 0),
        (MigrationConfig.C3, None, 0),
        (MigrationConfig.C4, None, 0),
        (MigrationConfig.P1, P1Representation.PREFIX_READY, 0),
        (MigrationConfig.P1, P1Representation.EXPLICIT_DAG, 1),
    ):
        dag_calls = 0
        orig_ep_dag = ep.build_dependency_graph
        orig_sch_dag = sch_mod.build_dependency_graph

        def count_ep_dag(*a: Any, **kw: Any) -> Any:
            nonlocal dag_calls
            dag_calls += 1
            return orig_ep_dag(*a, **kw)

        def count_sch_dag(*a: Any, **kw: Any) -> Any:
            nonlocal dag_calls
            dag_calls += 1
            return orig_sch_dag(*a, **kw)

        with (
            patch.object(ep, "build_dependency_graph", side_effect=count_ep_dag),
            patch.object(sch_mod, "build_dependency_graph", side_effect=count_sch_dag),
            patch.object(ep, "compare_p1_representations", side_effect=AssertionError("diagnostic compare called")),
        ):
            built = measure_plan_build(cfg, ops, schema, p1_representation=rep)
        assert dag_calls == expected_dags
        assert _lookup_accepted_plan_record(built.plan) is not None

    # Deterministic synthetic perf_counter_ns verifying EVERY required stage sits inside t0..t1.
    tick_ns = [10_000_000]  # arbitrary non-zero monotonic start

    def fake_clock() -> int:
        tick_ns[0] += 10_000  # small base read tick
        return tick_ns[0]

    def charge(ns: int, fn: Any) -> Any:
        def _wrapped(*args: Any, **kwargs: Any) -> Any:
            tick_ns[0] += ns
            return fn(*args, **kwargs)
        return _wrapped

    orig_freeze = ep.FrozenLogicalSchema.from_logical_schema
    orig_val = LogicalSchemaValidator.validate_and_snapshot_sequence
    orig_sched = ep.schedule_operations_prefix_ready
    orig_pol = ep.verify_candidate_policy_independently
    orig_fuse = ep._build_fused_call_entry
    orig_cons = ep.consolidate_pipeline_stages
    orig_entry = ep.FrozenUpdateEntry.from_command
    orig_plan_post = ep.ReusableExecutionPlan.__post_init__
    orig_ver = ep._verify_execution_plan_impl
    orig_reg = ep._register_accepted_plan

    with (
        patch.object(ep.time, "perf_counter_ns", side_effect=fake_clock),
        patch.object(ep.FrozenLogicalSchema, "from_logical_schema", side_effect=charge(1_000_000, orig_freeze)),
        patch.object(LogicalSchemaValidator, "validate_and_snapshot_sequence", autospec=True, side_effect=charge(2_000_000, orig_val)),
        patch.object(ep, "schedule_operations_prefix_ready", side_effect=charge(3_000_000, orig_sched)),
        patch.object(ep, "verify_candidate_policy_independently", side_effect=charge(4_000_000, orig_pol)),
        patch.object(ep, "_build_fused_call_entry", side_effect=charge(5_000_000, orig_fuse)),
        patch.object(ep, "consolidate_pipeline_stages", side_effect=charge(6_000_000, orig_cons)),
        patch.object(ep.FrozenUpdateEntry, "from_command", side_effect=charge(7_000_000, orig_entry)),
        patch.object(ep.ReusableExecutionPlan, "__post_init__", autospec=True, side_effect=charge(8_000_000, orig_plan_post)),
        patch.object(ep, "_verify_execution_plan_impl", side_effect=charge(9_000_000, orig_ver)),
        patch.object(ep, "_register_accepted_plan", side_effect=charge(10_000_000, orig_reg)),
    ):
        measured = measure_plan_build(
            MigrationConfig.P1,
            ops,
            schema,
            p1_representation=P1Representation.PREFIX_READY,
        )

    # All injected costs (1+2+3+4+5+6+7+8+9+10 ms plus multiple calls) MUST sit inside planning_time_ns!
    # Notably: ReusableExecutionPlan (8ms), _verify_execution_plan_impl (9ms), and _register_accepted_plan (10ms)
    # occurred AFTER PlanAccounting was constructed, so complete planning_time_ms MUST exceed partial accounting!
    assert measured.planning_time_ms > measured.accounting.planning_time_ms
    assert measured.planning_time_ms - measured.accounting.planning_time_ms >= 27.0
    assert measured.planning_time_ms == measured.planning_time_ns / 1_000_000.0
    assert _lookup_accepted_plan_record(measured.plan) is not None

    # PlannedBuildMeasurement is frozen & preserves exact accepted plan identity without replace/mutation.
    with pytest.raises(AttributeError):
        measured.__init__(measured.plan, 0.0, 0)  # type: ignore[misc]
    assert replace(measured.plan) is not measured.plan
    assert _lookup_accepted_plan_record(replace(measured.plan)) is None


def test_f2_f3_f5_deterministic_interval_accounting_no_replanning_and_failure_phases() -> None:
    schema = _sample_schema()
    ops = _sample_ops()

    # Exact synthetic timing across prep (included in execution_time_ms), preflight, and driver dispatch.
    tick_ns = [5_000_000]

    def fake_clock() -> int:
        tick_ns[0] += 1_000  # 0.001 ms clock tick
        return tick_ns[0]

    built = measure_plan_build(MigrationConfig.C4, ops, schema)
    plan_ms = built.planning_time_ms
    db = _MockDb({"A": 2, "B": 1})

    orig_prep = ep._verify_accepted_plan_for_dispatch
    orig_pre = ep._verify_target_collections_non_empty
    orig_disp = ep._dispatch_accepted_plan_calls

    def timed_prep(*args: Any, **kwargs: Any) -> Any:
        tick_ns[0] += 2_000_000  # +2.0 ms in admission/request prep
        return orig_prep(*args, **kwargs)

    def timed_pre(*args: Any, **kwargs: Any) -> Any:
        tick_ns[0] += 5_000_000  # +5.0 ms in preflight reads
        return orig_pre(*args, **kwargs)

    def timed_disp(*args: Any, **kwargs: Any) -> Any:
        tick_ns[0] += 11_000_000  # +11.0 ms in driver dispatch
        return orig_disp(*args, **kwargs)

    with (
        patch.object(ep.time, "perf_counter_ns", side_effect=fake_clock),
        patch.object(ep, "_verify_accepted_plan_for_dispatch", side_effect=timed_prep),
        patch.object(ep, "_verify_target_collections_non_empty", side_effect=timed_pre),
        patch.object(ep, "_dispatch_accepted_plan_calls", side_effect=timed_disp),
    ):
        # Also verify zero planner/validator/fusion functions run during execute_accepted_plan_measured!
        with ExitStack() as guards:
            for mod, attr in (
                (LogicalSchemaValidator, "validate_and_snapshot_sequence"),
                (LogicalSchemaValidator, "validate_and_apply_sequence"),
                (ep, "stable_group_by_collection"),
                (ep, "schedule_c4_rolling_barrier"),
                (ep, "schedule_operations"),
                (ep, "schedule_operations_prefix_ready"),
                (ep, "build_dependency_graph"),
                (ep, "verify_candidate_policy_independently"),
                (ep, "build_fused_pipeline"),
                (ep, "consolidate_pipeline_stages"),
                (ep, "_derive_calls_and_accounting"),
                (ep, "generate_mongodb_operation"),
            ):
                guards.enter_context(patch.object(mod, attr, side_effect=AssertionError(f"forbidden {attr}")))

            res = execute_accepted_plan_measured(
                db,  # type: ignore[arg-type]
                built,
                expected_initial_schema=schema,
                expected_operations=ops,
                expected_config=MigrationConfig.C4,
            )

    assert res.applied is True
    assert res.status == "succeeded"
    assert res.failure_phase is None
    assert res.planning_time_ms == plan_ms
    assert res.preflight_read_time_ms == pytest.approx(5.001, abs=1e-6)
    # 2.0 ms prep + 11.0 ms dispatch + clock read ticks inside BOTH intervals!
    assert res.execution_time_ms == pytest.approx(13.002, abs=1e-6)
    assert res.end_to_end_time_ms == (
        res.planning_time_ms + res.preflight_read_time_ms + res.execution_time_ms
    )
    assert res.preflight_checked_collections == ("A", "B")
    assert res.write_concern_acknowledged is True

    # Reusing the same plan after emptying collection B MUST execute fresh preflight and abort cleanly (0 writes).
    db_empty_after_reset = _MockDb({"A": 2, "B": 0})
    res_fail_pre = execute_accepted_plan_measured(
        db_empty_after_reset,  # type: ignore[arg-type]
        built,
        raise_on_error=False,
    )
    assert res_fail_pre.applied is False
    assert res_fail_pre.status == "failed_preflight"
    assert res_fail_pre.failure_phase == "preflight"
    assert res_fail_pre.error_type == "SchemaValidationError"
    assert res_fail_pre.planning_time_ms == plan_ms
    assert res_fail_pre.preflight_read_time_ms is None  # incomplete preflight never disguised as 0
    assert res_fail_pre.execution_time_ms is None
    assert res_fail_pre.end_to_end_time_ms is None
    assert res_fail_pre.failed_phase_elapsed_ms is not None and res_fail_pre.failed_phase_elapsed_ms >= 0.0
    assert db_empty_after_reset.write_calls == []

    # Unacknowledged write concern w=0 rejected BEFORE dispatch or preflight with 0 writes.
    db_unack = _MockDb({"A": 2, "B": 1}, acknowledged=False)
    with pytest.raises(PlanIntegrityError, match="Unacknowledged"):
        execute_accepted_plan_measured(db_unack, built)  # type: ignore[arg-type]
    assert db_unack.write_calls == []

    # Invalid input planning failure records failure_phase='planning' cleanly with None intervals (never 0.0).
    res_fail_plan = run_measured_migration(
        db,  # type: ignore[arg-type]
        MigrationConfig.C4,
        [AddAttrOp("A", "s", DataType.STRING, "dup")],
        schema,
        raise_on_error=False,
    )
    assert res_fail_plan.status == "failed_planning"
    assert res_fail_plan.failure_phase == "planning"
    assert res_fail_plan.planning_time_ms is None
    assert res_fail_plan.preflight_read_time_ms is None
    assert res_fail_plan.execution_time_ms is None
    assert res_fail_plan.end_to_end_time_ms is None
    assert res_fail_plan.failed_phase_elapsed_ms is not None and res_fail_plan.failed_phase_elapsed_ms >= 0.0


def test_f4_f5_empty_singleton_immutability_and_no_skip_validation_api() -> None:
    schema = _sample_schema()
    db = _MockDb({"A": 2, "B": 1})

    # Public API must NOT expose any unsafe skip_validation flag.
    for fn in (
        build_execution_plan,
        execute_execution_plan,
        execute_accepted_plan_measured,
        run_measured_migration,
        ExecutionPlanExecutor.execute_plan,
        ExecutionPlanExecutor.execute_plan_measured,
        ExecutionPlanExecutor.execute_measured,
    ):
        assert "skip_validation" not in inspect.signature(fn).parameters

    # Empty operations across all 7 configs + both P1 representations.
    for cfg, rep in (
        (MigrationConfig.B1, None),
        (MigrationConfig.B2, None),
        (MigrationConfig.C1, None),
        (MigrationConfig.C2, None),
        (MigrationConfig.C3, None),
        (MigrationConfig.C4, None),
        (MigrationConfig.P1, P1Representation.EXPLICIT_DAG),
        (MigrationConfig.P1, P1Representation.PREFIX_READY),
    ):
        res_empty = run_measured_migration(db, cfg, [], schema, p1_representation=rep)  # type: ignore[arg-type]
        assert res_empty.applied is True
        assert res_empty.planning_time_ms is not None and res_empty.planning_time_ms >= 0.0
        assert res_empty.preflight_read_time_ms == 0.0 or res_empty.preflight_read_time_ms >= 0.0
        assert res_empty.execution_time_ms is not None and res_empty.execution_time_ms >= 0.0
        assert res_empty.end_to_end_time_ms == (
            res_empty.planning_time_ms + res_empty.preflight_read_time_ms + res_empty.execution_time_ms
        )
        assert res_empty.preflight_checked_collections == ()
        assert res_empty.actual_client_api_call_count == 0

    # Singleton workload & wrong expected_operations rejected without replanning.
    solo = [AddAttrOp("A", "solo", DataType.INT, 7)]
    built_solo = measure_plan_build(MigrationConfig.C4, solo, schema)
    res_solo = execute_accepted_plan_measured(
        db,  # type: ignore[arg-type]
        built_solo,
        expected_initial_schema=schema,
        expected_operations=solo,
        expected_config=MigrationConfig.C4,
    )
    assert res_solo.applied is True
    assert res_solo.docs_matched == 1
    assert res_solo.actual_client_api_call_count == 1
    assert res_solo.end_to_end_time_ms == (
        res_solo.planning_time_ms + res_solo.preflight_read_time_ms + res_solo.execution_time_ms
    )
    with pytest.raises(AttributeError):
        res_solo.__init__(  # type: ignore[misc]
            status="tampered",
            failure_phase=None,
            error_type=None,
            error_message=None,
            plan=None,
            execution_result=None,
            requested_config=MigrationConfig.C4,
            actual_config=MigrationConfig.C4,
            requested_scheduler_representation=None,
            scheduler_representation=None,
            fallback_used=False,
            fallback_reason=None,
            accounting=None,
            planning_time_ms=0.0,
            preflight_read_time_ms=0.0,
            execution_time_ms=0.0,
            end_to_end_time_ms=0.0,
        )

    # Wrong expected_operations catches mismatch without hitting DB writes.
    with pytest.raises(PlanIntegrityError, match="provenance"):
        execute_accepted_plan_measured(
            db,  # type: ignore[arg-type]
            built_solo,
            expected_operations=[AddAttrOp("A", "solo", DataType.INT, 999)],
        )


def test_f6_p1_representations_measured_independently_and_identical_commands() -> None:
    schema = _sample_schema()
    ops = _sample_ops()

    dag_calls = 0
    orig_sch_dag = sch_mod.build_dependency_graph

    def _spy_dag(*a: Any, **kw: Any) -> Any:
        nonlocal dag_calls
        dag_calls += 1
        return orig_sch_dag(*a, **kw)

    with (
        patch.object(ep, "compare_p1_representations", side_effect=AssertionError("diag compare inside planner")),
        patch.object(sch_mod, "build_dependency_graph", side_effect=_spy_dag),
    ):
        b_dag = measure_plan_build(
            MigrationConfig.P1, ops, schema, p1_representation=P1Representation.EXPLICIT_DAG
        )
        assert dag_calls == 1
        with patch.object(ep, "build_dependency_graph", side_effect=AssertionError("prefix no DAG")):
            b_pref = measure_plan_build(
                MigrationConfig.P1, ops, schema, p1_representation=P1Representation.PREFIX_READY
            )
        assert dag_calls == 1

    assert b_dag.plan.client_calls == b_pref.plan.client_calls
    assert b_dag.plan.actual_emitted_occurrence_indices == b_pref.plan.actual_emitted_occurrence_indices
    assert b_dag.accounting.dag_node_count == len(ops)
    assert b_pref.accounting.dag_node_count == 0
    assert b_pref.accounting.dag_edge_count == 0

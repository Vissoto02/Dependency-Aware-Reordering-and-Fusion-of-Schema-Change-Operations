"""Phase 3.2C unit tests: unified 7-config orchestration, verified C2 fallback, and trust boundaries."""

from __future__ import annotations

from dataclasses import replace
from typing import Any
from unittest.mock import patch

import pytest
from bson import Int64, ObjectId

from src import (
    FALLBACK_REASON_PREFIX,
    AddAttrOp,
    CastAttrOp,
    DataType,
    DeleteFeatureOp,
    DispatchMode,
    LogicalSchema,
    LogicalSchemaValidator,
    MigrationConfig,
    P1Representation,
    PlanIntegrityError,
    RenameFeatureOp,
    ReorderedScheduleSchemaRejectionError,
    SchemaChangeOperation,
    SchemaValidationError,
    UnsupportedOperationError,
    build_c4_execution_plan,
    build_execution_plan,
    build_p1_execution_plan,
    verify_execution_plan,
)
from src.dependency import DependencyAnalysisError
from src.execution_plans import _derive_calls_and_accounting, _encode_bson_wrapper
from src.grouping import GroupingRejectionError, stable_group_by_collection
from src.scheduler import ScheduleResult, schedule_operations


def _sample_schema() -> LogicalSchema:
    return LogicalSchema.from_dict(
        "db",
        {
            "Z": {
                "a": DataType.STRING,
                "d1": DataType.INT,
                "d2": DataType.INT,
                "src_z": DataType.STRING,
            },
            "A": {
                "x": DataType.STRING,
                "y": DataType.STRING,
                "old_a": DataType.BOOL,
            },
        },
    )


def _mixed_interleaved_ops() -> tuple[list[SchemaChangeOperation], CastAttrOp]:
    reused_cast = CastAttrOp("A", ("x",), DataType.INT)
    oid = ObjectId("65000000000000000000032c")
    ops: list[SchemaChangeOperation] = [
        AddAttrOp(
            "Z",
            "cfg",
            DataType.MAP,
            {"nz": -0.0, "lit": "$a", "big": Int64(2**40), "id": oid},
        ),  # 0: Z SET_ADD
        DeleteFeatureOp("A", "old_a"),  # 1: A UNSET
        DeleteFeatureOp("Z", ("d1", "d2")),  # 2: Z UNSET (multi)
        reused_cast,  # 3: A SET_ADD
        CastAttrOp("Z", ("a",), DataType.INT),  # 4: Z SET_ADD
        AddAttrOp("A", "y_new", DataType.DOUBLE, 1),  # 5: A SET_ADD
        RenameFeatureOp("Z", "src_z", "dst_z"),  # 6: Z RENAME
        CastAttrOp("A", ("x", "y"), DataType.DOUBLE),  # 7: A SET_ADD (multi)
        reused_cast,  # 8: A SET_ADD (exact repeated instance)
    ]
    return ops, reused_cast


def test_e1_unified_seven_configuration_orchestration_and_accounting() -> None:
    schema = _sample_schema()
    ops, reused_cast = _mixed_interleaved_ops()
    assert ops[3] is ops[8]

    # 1. Empty input across all 7 configs + both P1 representations
    for cfg, p1_rep in (
        (MigrationConfig.B1, None),
        (MigrationConfig.B2, None),
        (MigrationConfig.C1, None),
        (MigrationConfig.C2, None),
        (MigrationConfig.C3, None),
        (MigrationConfig.C4, None),
        (MigrationConfig.P1, P1Representation.EXPLICIT_DAG),
        (MigrationConfig.P1, P1Representation.PREFIX_READY),
    ):
        empty_plan = build_execution_plan(cfg, [], schema, p1_representation=p1_rep)
        empty_plan.verify(
            expected_initial_schema=schema,
            expected_operations=[],
            expected_config=cfg,
            expected_p1_representation=p1_rep,
            verify_policy_schedule=True,
        )
        assert empty_plan.requested_config == cfg
        assert empty_plan.actual_config == cfg
        assert empty_plan.fallback_used is False
        assert empty_plan.fallback_reason is None
        assert empty_plan.actual_emitted_occurrence_indices == ()
        assert empty_plan.client_calls == ()
        assert empty_plan.accounting.logical_sco_count == 0
        assert empty_plan.accounting.planned_client_call_count == 0
        if cfg == MigrationConfig.P1:
            assert p1_rep is not None
            assert empty_plan.scheduler_representation == p1_rep.value
            assert empty_plan.requested_scheduler_representation == p1_rep.value
        else:
            assert empty_plan.scheduler_representation is None
            assert empty_plan.requested_scheduler_representation is None

    # 2. Singleton script (1 ADD op -> upsert=True across all configs; B2 uses BULK_WRITE_ORDERED)
    solo_op = [AddAttrOp("A", "solo", DataType.INT, 42)]
    for cfg in MigrationConfig:
        p1_rep = P1Representation.PREFIX_READY if cfg == MigrationConfig.P1 else None
        solo_plan = build_execution_plan(cfg, solo_op, schema, p1_representation=p1_rep)
        assert len(solo_plan.client_calls) == 1
        assert solo_plan.client_calls[0].entries[0].upsert is True
        expected_mode = (
            DispatchMode.BULK_WRITE_ORDERED
            if cfg == MigrationConfig.B2
            else DispatchMode.UPDATE_MANY
        )
        assert solo_plan.client_calls[0].dispatch_mode == expected_mode
        assert solo_plan.accounting.planned_client_call_count == 1
        assert solo_plan.accounting.aggregation_stage_count == 1

    # 3. Full mixed-SCO suite across all 7 configs (graph-free checks forbid build_dependency_graph)
    plans_by_key: dict[str, Any] = {}
    graph_free_specs: list[tuple[str, MigrationConfig, P1Representation | None]] = [
        ("B1", MigrationConfig.B1, None),
        ("B2", MigrationConfig.B2, None),
        ("C1", MigrationConfig.C1, None),
        ("C2", MigrationConfig.C2, None),
        ("C3", MigrationConfig.C3, None),
        ("C4", MigrationConfig.C4, None),
        ("P1_prefix", MigrationConfig.P1, P1Representation.PREFIX_READY),
    ]
    with (
        patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("DAG forbidden")),
        patch("src.scheduler.build_dependency_graph", side_effect=AssertionError("DAG forbidden")),
    ):
        for key, cfg, rep in graph_free_specs:
            plan = build_execution_plan(cfg, ops, schema, p1_representation=rep)
            verify_execution_plan(
                plan,
                expected_initial_schema=schema,
                expected_operations=ops,
                expected_config=cfg,
                expected_p1_representation=rep,
                verify_policy_schedule=True,
            )
            plans_by_key[key] = plan

    p1_dag_plan = build_execution_plan(
        MigrationConfig.P1, ops, schema, p1_representation=P1Representation.EXPLICIT_DAG
    )
    verify_execution_plan(
        p1_dag_plan,
        expected_initial_schema=schema,
        expected_operations=ops,
        expected_config=MigrationConfig.P1,
        expected_p1_representation=P1Representation.EXPLICIT_DAG,
        verify_policy_schedule=True,
    )
    plans_by_key["P1_dag"] = p1_dag_plan

    # P1 representations agree identically on indices, commands, schemas, and stages
    assert (
        plans_by_key["P1_dag"].actual_emitted_occurrence_indices
        == plans_by_key["P1_prefix"].actual_emitted_occurrence_indices
    )
    assert plans_by_key["P1_dag"].client_calls == plans_by_key["P1_prefix"].client_calls
    assert plans_by_key["P1_dag"].frozen_final_schema == plans_by_key["P1_prefix"].frozen_final_schema

    # Verify dispatch modes, ordering, native/pipeline splits, and zero unexpected fallback
    for key, plan in plans_by_key.items():
        assert plan.fallback_used is False
        assert plan.fallback_reason is None
        assert plan.requested_config == plan.actual_config
        assert plan.original_occurrences[3].to_operation() == reused_cast
        assert plan.original_occurrences[8].to_operation() == reused_cast

    assert plans_by_key["B1"].accounting.planned_client_call_count == 9
    assert plans_by_key["B1"].accounting.native_modifier_entry_count == 3  # 2 DELETE + 1 RENAME
    assert plans_by_key["B1"].accounting.pipeline_update_entry_count == 6
    assert plans_by_key["B1"].accounting.aggregation_stage_count == 6

    # Contiguous runs: Z(0), A(1), Z(2), A(3), Z(4), A(5), Z(6), A(7, 8) -> 8 runs!
    assert plans_by_key["B2"].accounting.contiguous_run_count == 8
    assert plans_by_key["B2"].accounting.planned_client_call_count == 8
    assert plans_by_key["B2"].accounting.planned_update_entry_count == 9
    assert plans_by_key["B2"].accounting.native_modifier_entry_count == 3
    assert all(c.ordered is True for c in plans_by_key["B2"].client_calls)

    assert plans_by_key["C1"].accounting.planned_client_call_count == 8
    assert [c.collection for c in plans_by_key["C2"].client_calls] == ["Z", "A"]
    assert plans_by_key["C2"].actual_emitted_occurrence_indices == (0, 2, 4, 6, 1, 3, 5, 7, 8)
    assert plans_by_key["C2"].accounting.aggregation_stages_eliminated == 0
    assert plans_by_key["C3"].actual_emitted_occurrence_indices == (0, 2, 4, 6, 1, 3, 5, 7, 8)
    assert plans_by_key["C4"].actual_emitted_occurrence_indices == (0, 4, 2, 6, 1, 3, 5, 7, 8)
    assert plans_by_key["P1_dag"].accounting.dag_node_count == 9
    assert plans_by_key["P1_prefix"].accounting.dag_node_count == 0
    assert plans_by_key["P1_prefix"].accounting.dag_edge_count == 0


def test_e2_expected_pre_write_c2_fallback_c4_and_both_p1_representations() -> None:
    schema = _sample_schema()
    # Target collection Z first, then A, then Z, with reorder needed in C4 and P1
    ops: list[SchemaChangeOperation] = [
        AddAttrOp("Z", "n1", DataType.INT, 1),          # 0
        AddAttrOp("A", "a1", DataType.INT, 2),          # 1
        DeleteFeatureOp("Z", "d1"),                     # 2
        AddAttrOp("Z", "n2", DataType.INT, 3),          # 3
        CastAttrOp("Z", ("a",), DataType.INT),          # 4
    ]
    direct_c2 = build_execution_plan(MigrationConfig.C2, ops, schema)
    c2_indices = list(direct_c2.actual_emitted_occurrence_indices)
    assert c2_indices == [0, 2, 3, 4, 1]  # G2 first_seen Z before A

    # Rejects reordered schedules (like C4/P1) while permitting G2 stable grouping C2 order
    class RejectNonG2ReorderValidator(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, operations):
            idxs = [o.original_index for o in operations if hasattr(o, "original_index")]
            if idxs not in (list(range(len(operations))), c2_indices):
                raise SchemaValidationError(f"Simulated validator rejects order {idxs}")
            return super().validate_and_apply_sequence(initial_schema, operations)

    fault_validator = RejectNonG2ReorderValidator()

    # 1. C4 -> C2 fallback (no DAG built)
    with (
        patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("C4 no DAG")),
        patch("src.scheduler.build_dependency_graph", side_effect=AssertionError("C4 no DAG")),
    ):
        fb_c4 = build_execution_plan(MigrationConfig.C4, ops, schema, validator=fault_validator)
        verify_execution_plan(
            fb_c4,
            expected_initial_schema=schema,
            expected_operations=ops,
            expected_config=MigrationConfig.C4,
            expected_p1_representation=None,
            verify_policy_schedule=True,
            validator=fault_validator,
        )
    assert fb_c4.requested_config == MigrationConfig.C4
    assert fb_c4.actual_config == MigrationConfig.C2
    assert fb_c4.scheduler_representation is None
    assert fb_c4.requested_scheduler_representation is None
    assert fb_c4.fallback_used is True
    assert fb_c4.fallback_reason is not None
    assert fb_c4.fallback_reason.startswith(f"{FALLBACK_REASON_PREFIX}[C4]: ")
    assert fb_c4.actual_emitted_occurrence_indices == direct_c2.actual_emitted_occurrence_indices
    assert fb_c4.client_calls == direct_c2.client_calls
    assert fb_c4.frozen_final_schema == direct_c2.frozen_final_schema
    assert fb_c4.accounting.aggregation_stages_before_consolidation == direct_c2.accounting.aggregation_stages_before_consolidation
    assert fb_c4.accounting.aggregation_stage_count == direct_c2.accounting.aggregation_stage_count
    assert fb_c4.accounting.aggregation_stages_eliminated == 0
    assert fb_c4.accounting.dag_node_count == 0
    assert fb_c4.accounting.dag_edge_count == 0

    # 2. P1(prefix_ready) -> C2 fallback (strictly graph-free!)
    with (
        patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("Prefix no DAG")),
        patch("src.scheduler.build_dependency_graph", side_effect=AssertionError("Prefix no DAG")),
        patch("src.execution_plans.schedule_operations", side_effect=AssertionError("Prefix no DAG P1")),
    ):
        fb_pref = build_execution_plan(
            MigrationConfig.P1,
            ops,
            schema,
            validator=fault_validator,
            p1_representation=P1Representation.PREFIX_READY,
        )
        verify_execution_plan(
            fb_pref,
            expected_initial_schema=schema,
            expected_operations=ops,
            expected_config=MigrationConfig.P1,
            expected_p1_representation=P1Representation.PREFIX_READY,
            verify_policy_schedule=True,
            validator=fault_validator,
        )
    assert fb_pref.requested_config == MigrationConfig.P1
    assert fb_pref.actual_config == MigrationConfig.C2
    assert fb_pref.requested_scheduler_representation == "prefix_ready"
    assert fb_pref.scheduler_representation is None  # actual emitted commands came from C2!
    assert fb_pref.fallback_used is True
    assert fb_pref.fallback_reason is not None
    assert fb_pref.fallback_reason.startswith(f"{FALLBACK_REASON_PREFIX}[P1(prefix_ready)]: ")
    assert fb_pref.actual_emitted_occurrence_indices == direct_c2.actual_emitted_occurrence_indices
    assert fb_pref.client_calls == direct_c2.client_calls
    assert fb_pref.frozen_final_schema == direct_c2.frozen_final_schema
    assert fb_pref.accounting.dag_node_count == 0
    assert fb_pref.accounting.dag_edge_count == 0

    # 3. P1(explicit_dag) -> C2 fallback via authentic validator AND via legacy fell_back_to_original guard
    fb_dag = build_execution_plan(
        MigrationConfig.P1,
        ops,
        schema,
        validator=fault_validator,
        p1_representation=P1Representation.EXPLICIT_DAG,
    )
    assert fb_dag.requested_config == MigrationConfig.P1
    assert fb_dag.actual_config == MigrationConfig.C2
    assert fb_dag.requested_scheduler_representation == "explicit_dag"
    assert fb_dag.scheduler_representation is None
    assert fb_dag.fallback_used is True
    assert fb_dag.fallback_reason is not None
    assert fb_dag.fallback_reason.startswith(f"{FALLBACK_REASON_PREFIX}[P1(explicit_dag)]: ")
    assert fb_dag.actual_emitted_occurrence_indices == direct_c2.actual_emitted_occurrence_indices
    assert fb_dag.client_calls == direct_c2.client_calls
    assert fb_dag.accounting.dag_node_count == 0
    assert fb_dag.accounting.dag_edge_count == 0

    # Ensure mocked legacy schedule_operations returning fell_back_to_original=True CANNOT bypass C2 fallback accounting
    class RejectOnceForLegacySched(LogicalSchemaValidator):
        def __init__(self) -> None:
            self.calls = 0

        def validate_and_apply_sequence(self, initial_schema, operations):
            self.calls += 1
            if self.calls == 3:
                raise SchemaValidationError("Legacy explicit-DAG fallback triggered")
            return super().validate_and_apply_sequence(initial_schema, operations)

    legacy_res = schedule_operations(ops, schema, validator=RejectOnceForLegacySched())
    assert legacy_res.fell_back_to_original is True
    assert [o.original_index for o in legacy_res.scheduled_occurrences] == [0, 1, 2, 3, 4]  # NOT C2!
    # Strict P1(explicit_dag) orchestration must abort without C2 fallback if schedule_operations
    # ever returns fell_back_to_original=True instead of raising at post-reorder revalidation.
    with (
        patch("src.execution_plans.schedule_operations", return_value=legacy_res),
        patch("src.execution_plans.stable_group_by_collection", wraps=stable_group_by_collection) as spy_group,
    ):
        with pytest.raises(PlanIntegrityError, match="fell_back_to_original"):
            build_execution_plan(
                MigrationConfig.P1,
                ops,
                schema,
                p1_representation=P1Representation.EXPLICIT_DAG,
            )
    assert spy_group.call_count == 0


def test_e3_non_fallback_failures_and_trust_boundaries() -> None:
    schema = _sample_schema()
    ops: list[SchemaChangeOperation] = [
        AddAttrOp("Z", "n1", DataType.INT, 1),
        AddAttrOp("A", "a1", DataType.INT, 2),
        DeleteFeatureOp("Z", "d1"),
        AddAttrOp("Z", "n2", DataType.INT, 3),
    ]

    # 1. Invalid original migration input -> must NOT fall back to C2
    for bad_ops in (
        [AddAttrOp("Z", "a", DataType.INT, 1)],  # duplicate field
        [AddAttrOp("Z", "bad_nest.f", DataType.INT, 1)],  # nested unsupported
        [AddAttrOp("Z", "ok", DataType.INT, 1), CastAttrOp("Z", ("missing",), DataType.INT)],
    ):
        for cfg in (MigrationConfig.C4, MigrationConfig.P1):
            with pytest.raises(SchemaValidationError):
                build_execution_plan(cfg, bad_ops, schema)

    # 2. Corrupted occurrence permutation / substituted snapshot / dependency violation -> abort loudly
    pref_ok = build_p1_execution_plan(ops, schema, representation=P1Representation.PREFIX_READY)
    c4_ok = build_c4_execution_plan(ops, schema)
    dag_ok = build_p1_execution_plan(ops, schema, representation=P1Representation.EXPLICIT_DAG)

    from src.scheduler import schedule_c4_rolling_barrier, schedule_operations_prefix_ready

    dep_ops = [AddAttrOp("Z", "n1", DataType.INT, 1), CastAttrOp("Z", ("n1",), DataType.DOUBLE)]
    real_c4_sched = schedule_c4_rolling_barrier(dep_ops, schema)
    with patch(
        "src.execution_plans.schedule_c4_rolling_barrier",
        return_value=replace(
            real_c4_sched,
            scheduled_occurrences=tuple(reversed(real_c4_sched.original_occurrences)),
        ),
    ):
        with pytest.raises(DependencyAnalysisError, match="Dependency violation"):
            build_c4_execution_plan(dep_ops, schema)

    # Corrupted missing/duplicate occurrence permutation & substituted snapshot -> NO fallback
    real_pref_sched = schedule_operations_prefix_ready(ops, schema)
    dup_occ = (real_pref_sched.scheduled_occurrences[0],) * len(ops)
    with patch(
        "src.execution_plans.schedule_operations_prefix_ready",
        return_value=replace(real_pref_sched, scheduled_occurrences=dup_occ),
    ):
        with pytest.raises(DependencyAnalysisError, match="Duplicate occurrence index"):
            build_p1_execution_plan(ops, schema, representation=P1Representation.PREFIX_READY)

    substituted_ops = [AddAttrOp("Z", "n1", DataType.DOUBLE, -0.0)]
    wrong_snap_sched = schedule_operations_prefix_ready(
        [AddAttrOp("Z", "n1", DataType.DOUBLE, 0.0)], schema
    )
    with patch(
        "src.execution_plans.schedule_operations_prefix_ready",
        return_value=wrong_snap_sched,
    ):
        with pytest.raises(DependencyAnalysisError, match="snapshot mismatch"):
            build_p1_execution_plan(
                substituted_ops, schema, representation=P1Representation.PREFIX_READY
            )

    # Unexpected internal error / UnsupportedOperationError / bogus ReorderedScheduleSchemaRejectionError -> NO fallback
    with patch(
        "src.execution_plans.schedule_operations_prefix_ready",
        side_effect=RuntimeError("unexpected scheduler bug"),
    ):
        with pytest.raises(RuntimeError, match="unexpected scheduler bug"):
            build_p1_execution_plan(ops, schema, representation=P1Representation.PREFIX_READY)

    with patch(
        "src.execution_plans.schedule_c4_rolling_barrier",
        side_effect=UnsupportedOperationError("unexpected unsupported op"),
    ):
        with pytest.raises(UnsupportedOperationError):
            build_c4_execution_plan(ops, schema)

    with patch(
        "src.execution_plans.schedule_c4_rolling_barrier",
        side_effect=ReorderedScheduleSchemaRejectionError(
            config_label="P1(explicit_dag)",
            reason="wrong label",
            original_error=SchemaValidationError("wrong label"),
        ),
    ):
        with pytest.raises(PlanIntegrityError, match="config_label"):
            build_c4_execution_plan(ops, schema)

    with patch(
        "src.execution_plans.schedule_c4_rolling_barrier",
        side_effect=ReorderedScheduleSchemaRejectionError(
            config_label="C4",
            reason="non-schema",
            original_error=RuntimeError("wrong origin"),
        ),
    ):
        with pytest.raises(PlanIntegrityError, match="authentic"):
            build_c4_execution_plan(ops, schema)

    # 3. Invalid C2 fallback plan -> aborts with GroupingRejectionError (no B1 cascade)
    class RejectAllReordersValidator(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, operations):
            idxs = [o.original_index for o in operations if hasattr(o, "original_index")]
            if idxs != list(range(len(operations))):
                raise SchemaValidationError("Reject every reordered sequence including C2")
            return super().validate_and_apply_sequence(initial_schema, operations)

    for cfg, p1_rep in (
        (MigrationConfig.C4, None),
        (MigrationConfig.P1, P1Representation.EXPLICIT_DAG),
        (MigrationConfig.P1, P1Representation.PREFIX_READY),
    ):
        with pytest.raises(GroupingRejectionError):
            build_execution_plan(
                cfg, ops, schema, validator=RejectAllReordersValidator(), p1_representation=p1_rep
            )

    # 4. Task D trust boundary: structurally consistent + dependency-preserving != exact policy!
    # C2 grouped order (0, 2, 3, 1) preserves all dependencies on (Z: ADD, A: ADD, Z: DEL, Z: ADD)
    # yet violates C4 and P1(SET_ADD affinity -> 0, 3, 2, 1)!
    c2_plan = build_execution_plan(MigrationConfig.C2, ops, schema)
    for target_plan, err_match in (
        (c4_ok, "C4 rolling-barrier"),
        (pref_ok, "prefix_ready"),
        (dag_ok, "explicit_dag"),
    ):
        calls, fin_schema, acc = _derive_calls_and_accounting(
            target_plan.actual_config,
            target_plan.original_occurrences,
            c2_plan.scheduled_occurrences,
            schema,
            LogicalSchemaValidator(),
            dag_node_count=target_plan.accounting.dag_node_count,
            dag_edge_count=target_plan.accounting.dag_edge_count,
            planning_time_ms=0.0,
        )
        policy_inconsistent = replace(
            target_plan,
            scheduled_occurrences=c2_plan.scheduled_occurrences,
            actual_emitted_occurrence_indices=c2_plan.actual_emitted_occurrence_indices,
            client_calls=calls,
            frozen_final_schema=fin_schema,
            accounting=acc,
        )
        # Structurally & dependency-wise valid under verify_policy_schedule=False
        verify_execution_plan(policy_inconsistent, verify_policy_schedule=False)
        # Rejected when full policy check is enabled (graph-free for C4 and prefix_ready!)
        with pytest.raises(PlanIntegrityError, match=err_match):
            verify_execution_plan(policy_inconsistent, verify_policy_schedule=True)

    # 5. Tampered P1(explicit_dag) dag_edge_count & request/fallback metadata spoofing
    with pytest.raises(PlanIntegrityError, match="dag_edge_count"):
        verify_execution_plan(
            replace(dag_ok, accounting=replace(dag_ok.accounting, dag_edge_count=99)),
            verify_policy_schedule=False,
        )
    # Valid range (e.g. 5 <= 6) wrong exact edge count caught under verify_policy_schedule=True
    wrong_edge_count = 1 if dag_ok.accounting.dag_edge_count != 1 else 2
    with pytest.raises(PlanIntegrityError, match="dag_edge_count"):
        verify_execution_plan(
            replace(
                dag_ok, accounting=replace(dag_ok.accounting, dag_edge_count=wrong_edge_count)
            ),
            verify_policy_schedule=True,
        )

    # Wrong expected_config / expected_p1_representation / expected_database_name / BSON signed-zero tamper
    with pytest.raises(PlanIntegrityError, match="requested_config"):
        verify_execution_plan(c4_ok, expected_config=MigrationConfig.B1)
    with pytest.raises(PlanIntegrityError, match="requested_scheduler_representation"):
        verify_execution_plan(
            dag_ok,
            expected_config=MigrationConfig.P1,
            expected_p1_representation=P1Representation.PREFIX_READY,
        )
    with pytest.raises(PlanIntegrityError, match="database schema identity"):
        verify_execution_plan(c4_ok, expected_database_name="other_db")

    neg_zero_plan = build_c4_execution_plan(
        [AddAttrOp("Z", "nz", DataType.DOUBLE, -0.0)], schema
    )
    tampered_plus_zero_call = replace(
        neg_zero_plan.client_calls[0],
        entries=(
            replace(
                neg_zero_plan.client_calls[0].entries[0],
                update_bson=_encode_bson_wrapper(
                    [{"$addFields": {"nz": {"$literal": 0.0}}}]
                ),
            ),
        ),
    )
    with pytest.raises(PlanIntegrityError, match="ClientCallGroup"):
        verify_execution_plan(replace(neg_zero_plan, client_calls=(tampered_plus_zero_call,)))

    # Fabricated or inconsistent fallback metadata rejected
    single_coll_schema = LogicalSchema.from_dict("db", {"Z": {"d1": DataType.INT}})
    single_coll_ops: list[SchemaChangeOperation] = [
        AddAttrOp("Z", "n1", DataType.INT, 1),
        DeleteFeatureOp("Z", "d1"),
        AddAttrOp("Z", "n2", DataType.INT, 2),
    ]

    class RejectSingleReorder(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, operations):
            idxs = [o.original_index for o in operations if hasattr(o, "original_index")]
            if idxs != list(range(len(operations))):
                raise SchemaValidationError("single-coll post-reorder rejection")
            return super().validate_and_apply_sequence(initial_schema, operations)

    fb_valid = build_execution_plan(
        MigrationConfig.P1,
        single_coll_ops,
        single_coll_schema,
        validator=RejectSingleReorder(),
        p1_representation=P1Representation.PREFIX_READY,
    )
    c3_equivalent = build_execution_plan(MigrationConfig.C3, single_coll_ops, single_coll_schema)

    spoofed_fallbacks = [
        # B1 claiming fallback
        replace(
            fb_valid,
            requested_config=MigrationConfig.B1,
            requested_scheduler_representation=None,
        ),
        # Fallback targeting C3 instead of C2
        replace(
            fb_valid,
            actual_config=MigrationConfig.C3,
            client_calls=c3_equivalent.client_calls,
            accounting=c3_equivalent.accounting,
        ),
        # C2 claiming fallback=True with C3 commands
        replace(
            fb_valid,
            client_calls=c3_equivalent.client_calls,
            accounting=c3_equivalent.accounting,
        ),
        # P1 fallback still leaving scheduler_representation="prefix_ready"
        replace(fb_valid, scheduler_representation="prefix_ready"),
        # P1 fallback erasing requested_scheduler_representation
        replace(fb_valid, requested_scheduler_representation=None),
        # C4 fallback claiming requested_scheduler_representation
        replace(
            fb_valid,
            requested_config=MigrationConfig.C4,
            requested_scheduler_representation="prefix_ready",
            fallback_reason=f"{FALLBACK_REASON_PREFIX}[C4]: bad",
        ),
        # Non-canonical or empty fallback_reason
        replace(fb_valid, fallback_reason=""),
        replace(fb_valid, fallback_reason="arbitrary non-canonical reason"),
        replace(
            fb_valid,
            fallback_reason=f"{FALLBACK_REASON_PREFIX}[C4]: wrong prefix label",
        ),
        # Fallback with non-zero DAG counts
        replace(fb_valid, accounting=replace(fb_valid.accounting, dag_node_count=3)),
    ]
    for bad_fb in spoofed_fallbacks:
        with pytest.raises((PlanIntegrityError, DependencyAnalysisError)):
            verify_execution_plan(bad_fb)

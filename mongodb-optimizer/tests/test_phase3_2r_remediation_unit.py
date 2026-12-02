"""Phase 3.2R unit regression tests: execution-plan trust, fallback provenance, and immutability (F1-F4)."""

from __future__ import annotations

import gc
import weakref
from dataclasses import FrozenInstanceError, replace
from unittest.mock import patch

import pytest

from src import (
    FALLBACK_REASON_PREFIX,
    AddAttrOp,
    CastAttrOp,
    DataType,
    DeleteFeatureOp,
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
from src.execution_plans import (
    _ACCEPTED_PLAN_RECORDS,
    ClientCallExecutionRecord,
    ClientCallGroup,
    DispatchMode,
    ExecutedPlanResult,
    FrozenUpdateEntry,
    P1RepresentationEquivalenceReport,
    ReusableExecutionPlan,
    _derive_calls_and_accounting,
    _lookup_accepted_plan_record,
    compare_p1_representations,
)
from src.fusion_feasibility import OperationTranslation
from src.grouping import GroupingRejectionError, stable_group_by_collection
from src.operations import AddAttrOp as AddOp
from src.scheduler import (
    ScheduleResult,
    schedule_c4_rolling_barrier,
    schedule_operations,
    schedule_operations_prefix_ready,
)
from src.stage_consolidation import (
    ConsolidatedPipeline,
    ConsolidationDecision,
    TaggedStage,
    consolidate_pipeline_stages,
)


def _sample_schema() -> LogicalSchema:
    return LogicalSchema.from_dict(
        "db",
        {
            "Z": {
                "a": DataType.STRING,
                "d1": DataType.INT,
                "src_z": DataType.STRING,
            },
            "A": {
                "x": DataType.STRING,
                "old": DataType.INT,
                "s": DataType.STRING,
            },
            "B": {
                "p": DataType.INT,
            },
        },
    )


def _codex_f1_ops() -> list[SchemaChangeOperation]:
    """Exact off-policy reproducer family from audit F1: [Add(A,x), Add(B,q), Del(A,old), Add(A,y)]."""
    return [
        AddAttrOp("A", "new_x", DataType.INT, 1),
        AddAttrOp("B", "q", DataType.INT, 2),
        DeleteFeatureOp("A", "old"),
        AddAttrOp("A", "new_y", DataType.INT, 3),
    ]


def _make_off_policy_c3_candidate(
    ops: list[SchemaChangeOperation],
    schema: LogicalSchema,
    *,
    requested_config: MigrationConfig,
    p1_representation: P1Representation | None = None,
) -> ReusableExecutionPlan:
    good = build_execution_plan(
        requested_config,
        ops,
        schema,
        p1_representation=p1_representation,
    )
    c3 = build_execution_plan(MigrationConfig.C3, ops, schema)
    # Construct an off-policy C3 sequence [0, 2, 3, 1] inside a requested C4/P1 candidate.
    assert [o.original_index for o in c3.scheduled_occurrences] == [0, 2, 3, 1]
    c3_calls, c3_final, c3_acc = _derive_calls_and_accounting(
        requested_config,
        good.original_occurrences,
        c3.scheduled_occurrences,
        schema,
        LogicalSchemaValidator(),
        dag_node_count=good.accounting.dag_node_count,
        dag_edge_count=good.accounting.dag_edge_count,
        planning_time_ms=good.accounting.planning_time_ms,
    )
    return replace(
        good,
        scheduled_occurrences=c3.scheduled_occurrences,
        frozen_final_schema=c3_final,
        client_calls=c3_calls,
        accounting=c3_acc,
        actual_emitted_occurrence_indices=c3.actual_emitted_occurrence_indices,
    )


def test_f1_off_policy_copied_and_external_plans_rejected_and_accepted_reusable() -> None:
    schema = _sample_schema()
    ops = _codex_f1_ops()

    for req_cfg, p1_rep in (
        (MigrationConfig.C4, None),
        (MigrationConfig.P1, P1Representation.EXPLICIT_DAG),
        (MigrationConfig.P1, P1Representation.PREFIX_READY),
    ):
        good = build_execution_plan(req_cfg, ops, schema, p1_representation=p1_rep)
        forged = _make_off_policy_c3_candidate(
            ops, schema, requested_config=req_cfg, p1_representation=p1_rep
        )

        # 1. Policy check rejects off-policy C3 candidate.
        with pytest.raises(PlanIntegrityError, match="policy"):
            verify_execution_plan(forged, verify_policy_schedule=True)
        with pytest.raises(PlanIntegrityError, match="policy"):
            forged.verify(verify_policy_schedule=True)

        # 2. Diagnostic verification succeeds on structural invariants WITHOUT admitting forged.
        verify_execution_plan(forged)
        forged.verify()
        assert _lookup_accepted_plan_record(forged) is None

        # 3. Execution-acceptance gate rejects forged even after diagnostic verify().
        with pytest.raises(PlanIntegrityError, match="unaccepted"):
            verify_execution_plan(forged, require_accepted=True)
        with pytest.raises(PlanIntegrityError, match="unaccepted"):
            forged.verify(require_accepted=True)

        # 4. Exact field-for-field dataclasses.replace(good) copy (== good but not is good) is rejected.
        structurally_equal_copy = replace(good)
        assert structurally_equal_copy == good
        assert structurally_equal_copy is not good
        assert _lookup_accepted_plan_record(structurally_equal_copy) is None
        with pytest.raises(PlanIntegrityError, match="unaccepted"):
            verify_execution_plan(structurally_equal_copy, require_accepted=True)

        # 5. Externally instantiated ReusableExecutionPlan with identical payloads is rejected.
        external = ReusableExecutionPlan(
            requested_config=good.requested_config,
            actual_config=good.actual_config,
            frozen_initial_schema=good.frozen_initial_schema,
            original_occurrences=good.original_occurrences,
            scheduled_occurrences=good.scheduled_occurrences,
            frozen_final_schema=good.frozen_final_schema,
            client_calls=good.client_calls,
            accounting=good.accounting,
            scheduler_representation=good.scheduler_representation,
            fallback_used=good.fallback_used,
            fallback_reason=good.fallback_reason,
            actual_emitted_occurrence_indices=good.actual_emitted_occurrence_indices,
            requested_scheduler_representation=good.requested_scheduler_representation,
        )
        assert external == good
        assert _lookup_accepted_plan_record(external) is None
        verify_execution_plan(external, verify_policy_schedule=True)
        with pytest.raises(PlanIntegrityError, match="unaccepted"):
            verify_execution_plan(external, require_accepted=True)

        # 6. Original accepted instance passes require_accepted=True repeatedly with zero rebuilds.
        verify_execution_plan(good, require_accepted=True)
        good.verify(require_accepted=True)


def test_f1_weakref_gc_eviction_and_failed_build_non_registration() -> None:
    schema = _sample_schema()
    ops = _codex_f1_ops()

    ephemeral = build_execution_plan(MigrationConfig.C4, ops, schema)
    ephemeral_id = id(ephemeral)
    ephemeral_ref = weakref.ref(ephemeral)
    assert ephemeral_id in _ACCEPTED_PLAN_RECORDS
    assert _lookup_accepted_plan_record(ephemeral) is not None

    del ephemeral
    gc.collect()
    assert ephemeral_ref() is None
    assert ephemeral_id not in _ACCEPTED_PLAN_RECORDS

    before_ids = set(_ACCEPTED_PLAN_RECORDS.keys())
    with patch(
        "src.execution_plans._verify_execution_plan_impl",
        side_effect=PlanIntegrityError("forced verification failure before admission"),
    ):
        with pytest.raises(PlanIntegrityError, match="forced verification failure"):
            build_execution_plan(MigrationConfig.C4, ops, schema)
    gc.collect()
    assert set(_ACCEPTED_PLAN_RECORDS.keys()) == before_ids


def test_f2_fabricated_and_copied_fallback_rejected_even_in_diagnostic_verify() -> None:
    schema = _sample_schema()
    ops: list[SchemaChangeOperation] = [
        AddAttrOp("Z", "n1", DataType.INT, 1),
        AddAttrOp("A", "a1", DataType.INT, 2),
        DeleteFeatureOp("Z", "d1"),
        AddAttrOp("Z", "n2", DataType.INT, 3),
    ]
    c2_plan = build_execution_plan(MigrationConfig.C2, ops, schema)

    fabricated_cases = [
        replace(
            c2_plan,
            requested_config=MigrationConfig.C4,
            requested_scheduler_representation=None,
            fallback_used=True,
            fallback_reason=f"{FALLBACK_REASON_PREFIX}[C4]: fabricated fault",
        ),
        replace(
            c2_plan,
            requested_config=MigrationConfig.P1,
            requested_scheduler_representation="explicit_dag",
            fallback_used=True,
            fallback_reason=f"{FALLBACK_REASON_PREFIX}[P1(explicit_dag)]: fabricated fault",
        ),
        replace(
            c2_plan,
            requested_config=MigrationConfig.P1,
            requested_scheduler_representation="prefix_ready",
            fallback_used=True,
            fallback_reason=f"{FALLBACK_REASON_PREFIX}[P1(prefix_ready)]: fabricated fault",
        ),
    ]
    for fake_fb in fabricated_cases:
        with pytest.raises(PlanIntegrityError, match="provenance"):
            verify_execution_plan(fake_fb, verify_policy_schedule=False)
        with pytest.raises(PlanIntegrityError, match="provenance"):
            verify_execution_plan(fake_fb, verify_policy_schedule=True)
        with pytest.raises(PlanIntegrityError):
            fake_fb.verify(verify_policy_schedule=False)
        with pytest.raises(PlanIntegrityError):
            fake_fb.verify(verify_policy_schedule=True)

    # Genuine fallback passes repeatedly without fault validator, while exact copies are rejected.
    c2_indices = list(c2_plan.actual_emitted_occurrence_indices)

    class RejectPostReorderOnly(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, seq_ops):
            indices = [o.original_index for o in seq_ops if hasattr(o, "original_index")]
            if indices not in (list(range(len(seq_ops))), c2_indices):
                raise SchemaValidationError("Authentic post-reorder revalidation rejection")
            return super().validate_and_apply_sequence(initial_schema, seq_ops)

    fault = RejectPostReorderOnly()
    for req_cfg, p1_rep in (
        (MigrationConfig.C4, None),
        (MigrationConfig.P1, P1Representation.PREFIX_READY),
        (MigrationConfig.P1, P1Representation.EXPLICIT_DAG),
    ):
        genuine_fb = build_execution_plan(
            req_cfg, ops, schema, validator=fault, p1_representation=p1_rep
        )
        assert genuine_fb.requested_config == req_cfg
        assert genuine_fb.actual_config == MigrationConfig.C2
        assert genuine_fb.scheduler_representation is None
        assert genuine_fb.fallback_used is True
        assert genuine_fb.client_calls == c2_plan.client_calls
        assert genuine_fb.actual_emitted_occurrence_indices == c2_plan.actual_emitted_occurrence_indices

        with (
            patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("no DAG")),
            patch("src.execution_plans.schedule_c4_rolling_barrier", side_effect=AssertionError("no C4")),
            patch("src.execution_plans.schedule_operations", side_effect=AssertionError("no P1 DAG")),
            patch(
                "src.execution_plans.schedule_operations_prefix_ready",
                side_effect=AssertionError("no P1 prefix"),
            ),
        ):
            verify_execution_plan(genuine_fb, verify_policy_schedule=True, require_accepted=True)
            genuine_fb.verify(verify_policy_schedule=False, require_accepted=True)

        copied_genuine_fb = replace(genuine_fb)
        assert copied_genuine_fb == genuine_fb
        assert copied_genuine_fb is not genuine_fb
        with pytest.raises(PlanIntegrityError, match="provenance"):
            verify_execution_plan(copied_genuine_fb, verify_policy_schedule=False)
        with pytest.raises(PlanIntegrityError, match="provenance"):
            verify_execution_plan(copied_genuine_fb, verify_policy_schedule=True)


def test_f3_counterexamples_a_and_b_abort_strictly_before_fallback() -> None:
    schema = _sample_schema()
    ops = _codex_f1_ops()

    # Counterexample A: strict schedule_operations returning fell_back_to_original=True with corrupt schedule.
    good_sched = schedule_operations(ops, schema)
    broken_empty = replace(
        good_sched,
        fell_back_to_original=True,
        fallback_reason="invariant failed",
        scheduled_occurrences=(),
    )
    broken_nonempty = replace(
        good_sched,
        fell_back_to_original=True,
        fallback_reason="invariant failed",
    )
    for broken in (broken_empty, broken_nonempty):
        with (
            patch("src.execution_plans.schedule_operations", return_value=broken),
            patch(
                "src.execution_plans.stable_group_by_collection",
                wraps=stable_group_by_collection,
            ) as spy_group,
        ):
            with pytest.raises(PlanIntegrityError, match="fell_back_to_original"):
                build_p1_execution_plan(ops, schema, representation=P1Representation.EXPLICIT_DAG)
            assert spy_group.call_count == 0

    # Historical compatibility: direct Phase 2.4 raise_on_revalidation_failure=False retains original fallback.
    class RejectReorderedLegacy(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, seq_ops):
            indices = [o.original_index for o in seq_ops if hasattr(o, "original_index")]
            if indices != list(range(len(seq_ops))):
                raise SchemaValidationError("Legacy fallback allowed only for raise_on_revalidation_failure=False")
            return super().validate_and_apply_sequence(initial_schema, seq_ops)

    legacy_res = schedule_operations(
        ops, schema, validator=RejectReorderedLegacy(), raise_on_revalidation_failure=False
    )
    assert legacy_res.fell_back_to_original is True
    assert [o.original_index for o in legacy_res.scheduled_occurrences] == [0, 1, 2, 3]

    # Counterexample B: ReorderedScheduleSchemaRejectionError injected inside scheduler pre-revalidation.
    for req_cfg, p1_rep, expected_label, patch_target in (
        (MigrationConfig.C4, None, "C4", "src.scheduler._prepare_bucketed_occurrences"),
        (
            MigrationConfig.P1,
            P1Representation.EXPLICIT_DAG,
            "P1(explicit_dag)",
            "src.scheduler.build_dependency_graph",
        ),
        (
            MigrationConfig.P1,
            P1Representation.PREFIX_READY,
            "P1(prefix_ready)",
            "src.scheduler._prepare_bucketed_occurrences",
        ),
    ):
        early_exc = ReorderedScheduleSchemaRejectionError(
            config_label=expected_label,
            reason="injected early before revalidation boundary",
            original_error=SchemaValidationError("injected early"),
        )
        with (
            patch(patch_target, side_effect=early_exc),
            patch(
                "src.execution_plans.stable_group_by_collection",
                wraps=stable_group_by_collection,
            ) as spy_group,
        ):
            with pytest.raises(PlanIntegrityError, match="revalidation boundary"):
                build_execution_plan(req_cfg, ops, schema, p1_representation=p1_rep)
            assert spy_group.call_count == 0

    # Standalone scheduler rejections CANNOT transfer into production build_execution_plan (Blocker B);
    # while genuine in-attempt rejection inside build_execution_plan works once and cannot replay outside.
    class RejectPostReorderOnce(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, seq_ops):
            indices = [o.original_index for o in seq_ops if hasattr(o, "original_index")]
            if tuple(indices) == (0, 3, 2, 1):
                raise SchemaValidationError("Authentic post-reorder revalidation rejection")
            return super().validate_and_apply_sequence(initial_schema, seq_ops)

    with pytest.raises(ReorderedScheduleSchemaRejectionError) as caught_info:
        schedule_c4_rolling_barrier(ops, schema, validator=RejectPostReorderOnce())
    standalone_exc = caught_info.value

    with (
        patch("src.execution_plans.schedule_c4_rolling_barrier", side_effect=standalone_exc),
        patch("src.execution_plans.stable_group_by_collection", wraps=stable_group_by_collection) as spy_group,
    ):
        with pytest.raises(PlanIntegrityError, match="planning attempt"):
            build_c4_execution_plan(ops, schema)
        assert spy_group.call_count == 0

    fb_ok = build_c4_execution_plan(ops, schema, validator=RejectPostReorderOnce())
    assert fb_ok.fallback_used is True and fb_ok.actual_config == MigrationConfig.C2

    # UnsupportedOperationError inside post-reorder validate_and_apply_sequence does NOT trigger C2 fallback.
    class RaiseUnsupportedValidator(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, seq_ops):
            indices = [o.original_index for o in seq_ops if hasattr(o, "original_index")]
            if indices != list(range(len(seq_ops))):
                raise UnsupportedOperationError("unsupported at revalidation")
            return super().validate_and_apply_sequence(initial_schema, seq_ops)

    with patch("src.execution_plans.stable_group_by_collection", wraps=stable_group_by_collection) as spy_group:
        with pytest.raises(UnsupportedOperationError):
            build_c4_execution_plan(ops, schema, validator=RaiseUnsupportedValidator())
        assert spy_group.call_count == 0

    # Final-schema drift inside post-reorder verification raises DependencyAnalysisError without fallback.
    class DriftValidator(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, seq_ops):
            res = super().validate_and_apply_sequence(initial_schema, seq_ops)
            indices = [o.original_index for o in seq_ops if hasattr(o, "original_index")]
            if indices != list(range(len(seq_ops))):
                drifted = res.copy()
                drifted.collections["A"].fields["phantom_drift"] = res.collections["A"].fields["x"]
                return drifted
            return res

    with patch("src.execution_plans.stable_group_by_collection", wraps=stable_group_by_collection) as spy_group:
        with pytest.raises(DependencyAnalysisError, match="field drift"):
            build_c4_execution_plan(ops, schema, validator=DriftValidator())
        assert spy_group.call_count == 0


def test_f4_nested_consolidation_and_plan_result_dataclasses_immutable() -> None:
    schema = LogicalSchema.from_dict("db", {"C": {"x": DataType.STRING, "old": DataType.INT}})
    ops: list[SchemaChangeOperation] = [
        AddAttrOp("C", "a", DataType.INT, 1),
        AddAttrOp("C", "b", DataType.INT, 2),
        CastAttrOp("C", ("x",), DataType.INT),
        RenameFeatureOp("C", "old", "renamed_old"),
    ]
    plan = build_p1_execution_plan(ops, schema, representation=P1Representation.PREFIX_READY)
    report = compare_p1_representations(ops, schema)

    pipeline_entries = [
        entry
        for call in plan.client_calls
        for entry in call.entries
        if not entry.is_native_modifier and entry.consolidated_decisions
    ]
    assert pipeline_entries
    entry = pipeline_entries[0]
    dec = entry.consolidated_decisions[0]

    # Re-calling __init__ or mutating/deleting attributes must fail immediately on ConsolidationDecision.
    orig_left, orig_right, orig_merged, orig_reason = (
        dec.left_kind,
        dec.right_kind,
        dec.merged,
        dec.reason,
    )
    with pytest.raises(AttributeError):
        dec.__init__("changed", "changed", False, "altered")  # type: ignore[misc]
    with pytest.raises((FrozenInstanceError, AttributeError)):
        dec.reason = "altered"  # type: ignore[misc]
    with pytest.raises((FrozenInstanceError, AttributeError)):
        del dec.reason  # type: ignore[misc]
    assert (dec.left_kind, dec.right_kind, dec.merged, dec.reason) == (
        orig_left,
        orig_right,
        orig_merged,
        orig_reason,
    )

    # TaggedStage and ConsolidatedPipeline are also hardened.
    cons = consolidate_pipeline_stages(
        [
            OperationTranslation(0, AddOp("C", "a"), "ADD_ATTR", ({"$addFields": {"a": 1}},)),
            OperationTranslation(1, AddOp("C", "b"), "ADD_ATTR", ({"$addFields": {"b": 2}},)),
            OperationTranslation(2, AddOp("C", "old"), "DELETE", ({"$unset": ["old"]},)),
            OperationTranslation(3, AddOp("C", "c"), "ADD_ATTR", ({"$addFields": {"c": 3}},)),
        ]
    )
    assert cons.stage_provenances == ("ADD_ATTR+ADD_ATTR", "DELETE", "ADD_ATTR")
    assert cons.decisions[1].left_kind == "ADD_ATTR"
    assert cons.decisions[1].right_kind == "DELETE"
    assert cons.decisions[1].merged is False

    tagged = TaggedStage(0, "ADD_ATTR", {"$addFields": {"a": 1}})
    with pytest.raises(AttributeError):
        tagged.__init__(1, "DELETE", {"$unset": ["a"]})  # type: ignore[misc]
    with pytest.raises(AttributeError):
        cons.__init__((), (), (), ())  # type: ignore[misc]

    # Newly added Phase 3.2 execution/result dataclasses reject __init__ re-invocation too.
    exec_rec = ClientCallExecutionRecord(
        call_index=0,
        collection="C",
        dispatch_mode=DispatchMode.UPDATE_MANY,
        ordered=False,
        occurrence_indices=(0,),
        update_entry_count=1,
        matched_count=1,
        modified_count=1,
        upserted_count=0,
    )
    exec_res = ExecutedPlanResult(
        plan=plan,
        initial_schema=plan.initial_schema,
        final_schema=plan.final_schema,
        call_records=(exec_rec,),
        applied=True,
    )
    for frozen_obj, args in (
        (plan, ()),
        (plan.accounting, ()),
        (plan.client_calls[0], ()),
        (entry, ()),
        (exec_rec, ()),
        (exec_res, ()),
        (report, ()),
    ):
        with pytest.raises(AttributeError):
            frozen_obj.__init__(*args)  # type: ignore[misc]

    # FrozenUpdateEntry validates exact ConsolidationDecision instances.
    with pytest.raises(PlanIntegrityError, match="ConsolidationDecision"):
        FrozenUpdateEntry.from_command(
            collection="C",
            occurrence_indices=(0,),
            filter_doc={},
            update_spec={"$set": {"k": 1}},
            upsert=False,
            is_native_modifier=True,
            stages_before_consolidation=0,
            stages_after_consolidation=0,
            consolidated_decisions=(("ADD_ATTR", "ADD_ATTR", True, "bogus"),),  # type: ignore[arg-type]
        )

    # Fresh legitimate ConsolidationDecision construction works cleanly.
    fresh = ConsolidationDecision("ADD_ATTR", "ADD_ATTR", True, "disjoint_$addFields")
    assert fresh.merged is True

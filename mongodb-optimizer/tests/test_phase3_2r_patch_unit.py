"""Phase 3.2R final release patch unit tests: Blocker A (independent policy gate) & Blocker B (attempt binding)."""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import replace
from unittest.mock import patch

import pytest

from src import (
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
    build_execution_plan,
)
from src import execution_plans as ep
from src import scheduler as sch
from src.dependency import DependencyAnalysisError
from src.execution_plans import _ACCEPTED_PLAN_RECORDS, _lookup_accepted_plan_record
from src.grouping import stable_group_by_collection
from src.policy_check import (
    get_active_planning_attempt,
    independent_touched_fields,
    verify_candidate_policy_independently,
)
from src.scheduler import (
    _REVALIDATION_REJECTIONS,
    schedule_c4_rolling_barrier,
    schedule_operations,
    schedule_operations_prefix_ready,
)


def _patch_schema(db_name: str = "db") -> LogicalSchema:
    return LogicalSchema.from_dict(
        db_name,
        {
            "A": {"old": DataType.INT},
            "B": {},
        },
    )


def _request_ops(x_val: int) -> list[SchemaChangeOperation]:
    """Exact counterexample family: 0. ADD A.x, 1. ADD B.q, 2. DEL A.old, 3. ADD A.y."""
    return [
        AddAttrOp("A", "x", DataType.INT, x_val),
        AddAttrOp("B", "q", DataType.INT, 9),
        DeleteFeatureOp("A", "old"),
        AddAttrOp("A", "y", DataType.INT, 2),
    ]


def test_blocker_a_coherent_wrong_scheduler_return_rejected_and_unregistered() -> None:
    schema = _patch_schema()
    ops = _request_ops(1)
    c2 = build_execution_plan(MigrationConfig.C2, ops, schema)
    c3 = build_execution_plan(MigrationConfig.C3, ops, schema)
    assert c2.actual_emitted_occurrence_indices == (0, 2, 3, 1)
    assert c3.actual_emitted_occurrence_indices == (0, 2, 3, 1)

    for cfg, rep, fn_name, extra in (
        (MigrationConfig.C4, None, "schedule_c4_rolling_barrier", {}),
        (MigrationConfig.P1, "explicit_dag", "schedule_operations", {"raise_on_revalidation_failure": True}),
        (MigrationConfig.P1, "prefix_ready", "schedule_operations_prefix_ready", {}),
    ):
        good = build_execution_plan(cfg, ops, schema, p1_representation=rep)
        assert good.actual_emitted_occurrence_indices == (0, 3, 2, 1)

        out = getattr(sch, fn_name)(ops, schema, **extra)
        wrong = replace(
            out,
            scheduled_occurrences=c3.scheduled_occurrences,
            scheduled_operations=c3.scheduled_operations,
            reordered_op_count=c3.accounting.displaced_occurrence_count,
        )

        before_keys = set(_ACCEPTED_PLAN_RECORDS.keys())
        with (
            patch.object(ep, fn_name, return_value=wrong),
            patch.object(ep, "stable_group_by_collection", wraps=stable_group_by_collection) as spy_group,
            patch.object(ep, "_register_accepted_plan", wraps=ep._register_accepted_plan) as spy_reg,
        ):
            with pytest.raises(PlanIntegrityError, match="policy"):
                build_execution_plan(cfg, ops, schema, p1_representation=rep)
            assert spy_group.call_count == 0
            assert spy_reg.call_count == 0
        assert set(_ACCEPTED_PLAN_RECORDS.keys()) == before_keys


def test_blocker_a_faulty_consolidation_family_blocked_before_fallback_across_c4_and_p1() -> None:
    schema = _patch_schema()
    ops = _request_ops(1)

    class RejectWrongC3OrderOnce(LogicalSchemaValidator):
        def __init__(self) -> None:
            self.hit = False

        def validate_and_apply_sequence(self, initial_schema, seq_ops):
            indices = tuple(getattr(o, "original_index", None) for o in seq_ops)
            if indices == (0, 2, 3, 1) and not self.hit:
                self.hit = True
                raise SchemaValidationError("reject off-policy candidate")
            return super().validate_and_apply_sequence(initial_schema, seq_ops)

    for cfg, rep, mod_patch in (
        (MigrationConfig.C4, None, "RENAME"),
        (MigrationConfig.P1, "prefix_ready", "RENAME"),
        (MigrationConfig.P1, "explicit_dag", "RENAME"),
    ):
        fault = RejectWrongC3OrderOnce()
        before_keys = set(_ACCEPTED_PLAN_RECORDS.keys())
        with (
            patch.object(sch, "_consolidation_family", return_value=mod_patch),
            patch.object(ep, "stable_group_by_collection", wraps=stable_group_by_collection) as spy_group,
            patch.object(ep, "_register_accepted_plan", wraps=ep._register_accepted_plan) as spy_reg,
        ):
            with pytest.raises((PlanIntegrityError, DependencyAnalysisError), match="policy"):
                build_execution_plan(cfg, ops, schema, validator=fault, p1_representation=rep)
            # Lower-level revalidation boundary rejected before validator was even invoked!
            assert fault.hit is False
            assert spy_group.call_count == 0
            assert spy_reg.call_count == 0
        assert set(_ACCEPTED_PLAN_RECORDS.keys()) == before_keys

    # Also verify graph-free configs build 0 DAGs during planning + verification.
    for cfg, rep in ((MigrationConfig.C4, None), (MigrationConfig.P1, "prefix_ready")):
        with ExitStack() as guards:
            guards.enter_context(patch.object(ep, "build_dependency_graph", side_effect=AssertionError("no DAG")))
            guards.enter_context(patch.object(sch, "build_dependency_graph", side_effect=AssertionError("no DAG")))
            guards.enter_context(
                patch("src.dependency.build_dependency_graph", side_effect=AssertionError("no DAG"))
            )
            plan = build_execution_plan(cfg, ops, schema, p1_representation=rep)
            assert plan.actual_emitted_occurrence_indices == (0, 3, 2, 1)
            assert plan.accounting.dag_node_count == 0
            assert plan.accounting.dag_edge_count == 0


def test_blocker_a_independent_checker_blocked_middle_rename_and_touch_validation() -> None:
    schema = LogicalSchema.from_dict(
        "db",
        {"C": {"a": DataType.STRING, "c": DataType.STRING, "r": DataType.INT}},
    )
    ops: list[SchemaChangeOperation] = [
        CastAttrOp("C", ("a",), DataType.INT),
        CastAttrOp("C", ("a", "c"), DataType.INT),
        RenameFeatureOp("C", "r", "r2"),
        CastAttrOp("C", ("c",), DataType.INT),
        AddAttrOp("C", "tail", DataType.INT, 5),
    ]
    p1_pref = build_execution_plan(MigrationConfig.P1, ops, schema, p1_representation="prefix_ready")
    p1_dag = build_execution_plan(MigrationConfig.P1, ops, schema, p1_representation="explicit_dag")
    assert p1_pref.actual_emitted_occurrence_indices == p1_dag.actual_emitted_occurrence_indices
    # 0(SET_ADD a), then 1(SET_ADD a,c), 3(SET_ADD c), 4(SET_ADD tail), and RENAME 2 delayed last!
    assert p1_pref.actual_emitted_occurrence_indices == (0, 1, 3, 4, 2)

    # Putting RENAME earlier or jumping a later SET_ADD ahead of an earlier ready SET_ADD fails policy check.
    for bogus_order in ((0, 2, 1, 3, 4), (0, 4, 1, 3, 2)):
        bad_order = tuple(p1_pref.original_occurrences[i] for i in bogus_order)
        with pytest.raises(DependencyAnalysisError, match="policy"):
            verify_candidate_policy_independently(
                p1_pref.original_occurrences,
                bad_order,
                config_label="P1(prefix_ready)",
            )
    # Transitive blocked-middle violation (3 before 1) fails dependency check even if both look ready without propagation.
    blocked_middle_violation = tuple(p1_pref.original_occurrences[i] for i in (0, 3, 1, 4, 2))
    with pytest.raises(DependencyAnalysisError, match="Dependency violation"):
        verify_candidate_policy_independently(
            p1_pref.original_occurrences,
            blocked_middle_violation,
            config_label="P1(prefix_ready)",
        )

    # Touch extraction validates compute_footprint consistency.
    with patch(
        "src.policy_check.compute_footprint",
        side_effect=lambda occ: replace(
            __import__("src.dependency", fromlist=["compute_footprint"]).compute_footprint(occ),
            write_set=frozenset({"forged_field"}),
        ),
    ):
        with pytest.raises(DependencyAnalysisError, match="Footprint touch mismatch"):
            independent_touched_fields(p1_pref.original_occurrences[0])


def test_blocker_b_cross_request_and_cross_attempt_rejection_transfers_blocked() -> None:
    schema = _patch_schema()
    ops_a = _request_ops(1)
    ops_b = _request_ops(17)

    class RejectCorrectC4OrP1(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, seq_ops):
            indices = tuple(getattr(o, "original_index", None) for o in seq_ops)
            if indices == (0, 3, 2, 1):
                raise SchemaValidationError("source request rejection")
            return super().validate_and_apply_sequence(initial_schema, seq_ops)

    # 1. Standalone scheduler rejection cannot transfer to request B OR identical request A'.
    for cfg, rep, fn_name, extra in (
        (MigrationConfig.C4, None, "schedule_c4_rolling_barrier", {}),
        (MigrationConfig.P1, "explicit_dag", "schedule_operations", {"raise_on_revalidation_failure": True}),
        (MigrationConfig.P1, "prefix_ready", "schedule_operations_prefix_ready", {}),
    ):
        with pytest.raises(ReorderedScheduleSchemaRejectionError) as caught:
            getattr(sch, fn_name)(ops_a, schema, validator=RejectCorrectC4OrP1(), **extra)
        standalone_err = caught.value
        assert len(_REVALIDATION_REJECTIONS) == 0  # standalone call mints ZERO production tokens!

        for target_ops in (ops_b, ops_a):
            with (
                patch.object(ep, fn_name, side_effect=standalone_err),
                patch.object(ep, "stable_group_by_collection", wraps=stable_group_by_collection) as spy_group,
                patch.object(ep, "_register_accepted_plan", wraps=ep._register_accepted_plan) as spy_reg,
            ):
                with pytest.raises(PlanIntegrityError, match="active planning attempt"):
                    build_execution_plan(cfg, target_ops, schema, p1_representation=rep)
                assert spy_group.call_count == 0
                assert spy_reg.call_count == 0

    # 2. Capture authentic rejection minted INSIDE production Attempt A (even before consumption),
    #    then exit Attempt A via spy re-raise and attempt replay into Attempt B (identical AND x=17).
    for cfg, rep, fn_name in (
        (MigrationConfig.C4, None, "schedule_c4_rolling_barrier"),
        (MigrationConfig.P1, "explicit_dag", "schedule_operations"),
        (MigrationConfig.P1, "prefix_ready", "schedule_operations_prefix_ready"),
    ):
        real_fn = getattr(ep, fn_name)
        captured: list[ReorderedScheduleSchemaRejectionError] = []

        def intercept_abort(*args, **kwargs):
            try:
                return real_fn(*args, **kwargs)
            except ReorderedScheduleSchemaRejectionError as err:
                captured.append(err)
                raise RuntimeError("abort attempt A before fallback consumption") from err

        with patch.object(ep, fn_name, side_effect=intercept_abort):
            with pytest.raises(RuntimeError, match="abort attempt A"):
                build_execution_plan(
                    cfg, ops_a, schema, validator=RejectCorrectC4OrP1(), p1_representation=rep
                )
        assert len(captured) == 1
        assert get_active_planning_attempt() is None
        # Cleanup purged Attempt A's unconsumed rejection upon unwind.
        assert id(captured[0]) not in _REVALIDATION_REJECTIONS

        for target_ops in (ops_b, ops_a):
            with (
                patch.object(ep, fn_name, side_effect=captured[0]),
                patch.object(ep, "stable_group_by_collection", wraps=stable_group_by_collection) as spy_group,
            ):
                with pytest.raises(PlanIntegrityError, match="active planning attempt"):
                    build_execution_plan(cfg, target_ops, schema, p1_representation=rep)
                assert spy_group.call_count == 0

    # 3. Attempt B nested inside Attempt A's validator keeps isolated Attempt IDs and restores cleanly.
    nested_attempt_ids: list[str] = []

    class NestedAttemptValidator(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, seq_ops):
            indices = tuple(getattr(o, "original_index", None) for o in seq_ops)
            if indices == (0, 3, 2, 1):
                outer = get_active_planning_attempt()
                assert outer is not None
                nested_attempt_ids.append(outer.attempt_id)
                inner_plan = build_execution_plan(MigrationConfig.C2, ops_b, schema)
                assert inner_plan.actual_config == MigrationConfig.C2
                assert get_active_planning_attempt() is outer
                raise SchemaValidationError("outer authentic rejection")
            return super().validate_and_apply_sequence(initial_schema, seq_ops)

    fb_outer = build_execution_plan(
        MigrationConfig.C4, ops_a, schema, validator=NestedAttemptValidator()
    )
    assert len(nested_attempt_ids) == 1
    assert fb_outer.fallback_used is True and fb_outer.actual_config == MigrationConfig.C2
    assert get_active_planning_attempt() is None
    assert _lookup_accepted_plan_record(fb_outer) is not None

    # 4. Substituting DB name / config / representation / candidate / repeated consumption rejects.
    from src.policy_check import create_planning_attempt, planning_attempt_scope
    from src.scheduler import _consume_authentic_revalidation_rejection, _purge_attempt_rejections

    trusted_a, fin_a = LogicalSchemaValidator().validate_and_snapshot_sequence(schema, ops_a)
    attempt_ref = create_planning_attempt(
        requested_config_value="C4",
        requested_scheduler_representation=None,
        expected_config_label="C4",
        initial_schema=schema,
        expected_final_schema=fin_a,
        trusted_occurrences=trusted_a,
    )
    captured_in_scope: list[ReorderedScheduleSchemaRejectionError] = []
    with planning_attempt_scope(attempt_ref):
        with pytest.raises(ReorderedScheduleSchemaRejectionError) as caught_scope:
            sch.schedule_c4_rolling_barrier(ops_a, schema, validator=RejectCorrectC4OrP1())
        captured_in_scope.append(caught_scope.value)
        err_scoped = captured_in_scope[0]

        # Substituting schema (different db.name), config, or representation must be rejected.
        wrong_db_attempt = replace(
            attempt_ref,
            initial_schema_signature=ep.canonical_schema_signature(_patch_schema("other_db")),
        )
        assert (
            _consume_authentic_revalidation_rejection(
                err_scoped, expected_attempt=wrong_db_attempt, expected_label="C4"
            )
            is None
        )
        wrong_cfg_attempt = replace(
            attempt_ref, requested_config_value="P1", expected_config_label="P1(prefix_ready)"
        )
        assert (
            _consume_authentic_revalidation_rejection(
                err_scoped, expected_attempt=wrong_cfg_attempt, expected_label="P1(prefix_ready)"
            )
            is None
        )
        wrong_rep_attempt = replace(
            attempt_ref,
            requested_config_value="P1",
            requested_scheduler_representation="explicit_dag",
            expected_config_label="P1(prefix_ready)",
        )
        assert (
            _consume_authentic_revalidation_rejection(
                err_scoped, expected_attempt=wrong_rep_attempt, expected_label="P1(prefix_ready)"
            )
            is None
        )

        # Valid matching attempt consumes a fresh rejection ONCE; second consumption fails (one-shot).
        with pytest.raises(ReorderedScheduleSchemaRejectionError) as caught_valid:
            sch.schedule_c4_rolling_barrier(ops_a, schema, validator=RejectCorrectC4OrP1())
        err_valid = caught_valid.value
        consumed = _consume_authentic_revalidation_rejection(
            err_valid, expected_attempt=attempt_ref, expected_label="C4"
        )
        assert consumed is not None and consumed.attempt_id == attempt_ref.attempt_id
        assert (
            _consume_authentic_revalidation_rejection(
                err_valid, expected_attempt=attempt_ref, expected_label="C4"
            )
            is None
        )

    _purge_attempt_rejections(attempt_ref.attempt_id)
    assert id(err_scoped) not in _REVALIDATION_REJECTIONS

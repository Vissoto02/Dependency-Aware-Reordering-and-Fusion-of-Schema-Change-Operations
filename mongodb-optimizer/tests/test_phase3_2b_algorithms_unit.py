"""Phase 3.2B unit tests: incremental consolidation (Audit A6), C4, prefix-ready P1, & equivalence."""

from __future__ import annotations

from dataclasses import replace
from random import Random
from typing import Any, Sequence
from unittest.mock import patch

import pytest
from bson import BSON, Int64, ObjectId

from src.dependency import DependencyAnalysisError, verify_dependency_order_graph_free
from src.execution_plans import (
    MigrationConfig,
    PlanIntegrityError,
    assert_p1_representations_equivalent,
    build_c4_execution_plan,
    build_execution_plan,
    build_p1_execution_plan,
    verify_execution_plan,
)
from src.fusion_feasibility import OperationTranslation, build_fused_pipeline
from src.operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from src.scheduler import (
    P1Representation,
    ReorderedScheduleSchemaRejectionError,
    schedule_c4_rolling_barrier,
    schedule_operations,
    schedule_operations_prefix_ready,
)
from src.schema import LogicalSchema, LogicalSchemaValidator, SchemaValidationError
from src.stage_consolidation import (
    ConsolidatedPipeline,
    ConsolidationDecision,
    TaggedStage,
    consolidate_pipeline_stages,
    extract_referenced_fields,
)
from src.types import DataType


# ---------------------------------------------------------------------------
# Independent Pre-Refactor Consolidation Reference (Audit A6 Differential Oracle)
# ---------------------------------------------------------------------------


def _ref_stage_op(stage: dict[str, Any]) -> str:
    return next(iter(stage.keys()))


def _legacy_try_merge(
    left: TaggedStage,
    right: TaggedStage,
) -> tuple[TaggedStage | None, ConsolidationDecision]:
    left_op = _ref_stage_op(left.stage)
    right_op = _ref_stage_op(right.stage)
    if left.is_protected or right.is_protected:
        return None, ConsolidationDecision(
            left_kind=left.source_kind,
            right_kind=right.source_kind,
            merged=False,
            reason="Protected stage boundary (two-stage RENAME treated conservatively).",
        )
    if left_op == "$unset" and right_op == "$unset":
        u1 = list(left.stage["$unset"])
        u2 = list(right.stage["$unset"])
        overlap = sorted(set(u1) & set(u2))
        if overlap:
            return None, ConsolidationDecision(
                left_kind=left.source_kind,
                right_kind=right.source_kind,
                merged=False,
                reason=f"Overlapping $unset fields refused conservatively: {overlap}.",
            )
        return (
            TaggedStage(f"{left.source_kind}+{right.source_kind}", {"$unset": u1 + u2}, False),
            ConsolidationDecision(
                left.source_kind,
                right.source_kind,
                True,
                "Merged disjoint adjacent $unset stages.",
            ),
        )
    if left_op in ("$addFields", "$set") and right_op in ("$addFields", "$set"):
        m1, m2 = left.stage[left_op], right.stage[right_op]
        w1, w2 = set(m1.keys()), set(m2.keys())
        r2 = set()
        for expr in m2.values():
            r2.update(extract_referenced_fields(expr))
        write_overlap = sorted(w1 & w2)
        if write_overlap:
            return None, ConsolidationDecision(
                left.source_kind,
                right.source_kind,
                False,
                f"Conflicting/overlapping field assignments refused: {write_overlap}.",
            )
        raw_conflict = sorted(w1 & r2)
        if raw_conflict:
            return None, ConsolidationDecision(
                left.source_kind,
                right.source_kind,
                False,
                (
                    f"Right stage reads field(s) {raw_conflict} written by left stage; "
                    "merging would read pre-update values."
                ),
            )
        merged_op = "$addFields" if (left_op == "$addFields" and right_op == "$addFields") else "$set"
        return (
            TaggedStage(
                f"{left.source_kind}+{right.source_kind}",
                {merged_op: {**m1, **m2}},
                False,
            ),
            ConsolidationDecision(
                left.source_kind,
                right.source_kind,
                True,
                f"Merged independent disjoint {left_op} and {right_op} into {merged_op}.",
            ),
        )
    return None, ConsolidationDecision(
        left.source_kind,
        right.source_kind,
        False,
        f"Incompatible stage operators: {left_op} vs {right_op}.",
    )


def _legacy_consolidate_reference(
    translations: Sequence[OperationTranslation],
) -> tuple[ConsolidatedPipeline, tuple[str, ...]]:
    tagged: list[TaggedStage] = []
    raw_stages: list[dict[str, Any]] = []
    for trans in translations:
        prot = trans.operation_kind == "RENAME"
        for stage in trans.stages:
            raw_stages.append(stage)
            tagged.append(TaggedStage(trans.operation_kind, stage, prot))
    if not tagged:
        return (
            ConsolidatedPipeline((), [], 0, 0, 0, ()),
            (),
        )
    out: list[TaggedStage] = [tagged[0]]
    decisions: list[ConsolidationDecision] = []
    for nxt in tagged[1:]:
        merged, dec = _legacy_try_merge(out[-1], nxt)
        decisions.append(dec)
        if merged is not None:
            out[-1] = merged
        else:
            out.append(nxt)
    stages_after = [t.stage for t in out]
    provs = tuple(t.source_kind for t in out)
    return (
        ConsolidatedPipeline(
            stages_before=tuple(raw_stages),
            stages_after=stages_after,
            stages_before_count=len(raw_stages),
            stages_after_count=len(stages_after),
            stages_eliminated=len(raw_stages) - len(stages_after),
            decisions=tuple(decisions),
        ),
        provs,
    )


def _assert_consolidator_matches_reference(translations: Sequence[OperationTranslation]) -> None:
    new_res = consolidate_pipeline_stages(translations)
    old_res, old_provs = _legacy_consolidate_reference(translations)
    assert new_res.stages_before_count == old_res.stages_before_count
    assert new_res.stages_after_count == old_res.stages_after_count
    assert new_res.stages_eliminated == old_res.stages_eliminated
    assert new_res.stage_provenances == old_provs
    # Exact canonical BSON equivalence preserves dict insertion order, -0.0, Int64
    assert BSON.encode({"s": new_res.stages_after}) == BSON.encode({"s": old_res.stages_after})
    assert len(new_res.decisions) == len(old_res.decisions)
    for nd, od in zip(new_res.decisions, old_res.decisions):
        assert nd.merged == od.merged
        assert nd.reason == od.reason
        assert nd.right_kind == od.right_kind


# ---------------------------------------------------------------------------
# Task A3 — Incremental Consolidation Differential & Structural Tests
# ---------------------------------------------------------------------------


def test_task_a_incremental_consolidation_differential_vs_legacy_reference() -> None:
    oid = ObjectId("650000000000000000000011")

    # 1. Empty and singleton
    assert consolidate_pipeline_stages([]).stages_after == []
    _assert_consolidator_matches_reference([])
    fp_single, _ = build_fused_pipeline([AddAttrOp("c", "a", DataType.INT, 1)])
    _assert_consolidator_matches_reference(fp_single.per_operation_translations)

    # 2. Nested literals with $ strings, maps, -0.0, Int64, ObjectId + dependent ADD->CAST
    ops_complex: list[SchemaChangeOperation] = [
        AddAttrOp(
            "c",
            "cfg",
            DataType.MAP,
            {"$dollar": "$other", "neg": -0.0, "big": Int64(2**40), "id": oid},
        ),
        AddAttrOp("c", "other", DataType.STRING, "$cfg"),
        CastAttrOp("c", ("other",), DataType.STRING),  # refuses merge with prev ADD other!
        DeleteFeatureOp("c", ("d1", "d2")),
        DeleteFeatureOp("c", "d3"),
        DeleteFeatureOp("c", "d1"),  # overlapping $unset refused!
        RenameFeatureOp("c", "r1", "r2"),  # protected boundary
        CastAttrOp("c", ("m1", "m2"), DataType.INT),
    ]
    fp_complex, _ = build_fused_pipeline(ops_complex)
    _assert_consolidator_matches_reference(fp_complex.per_operation_translations)
    # Also ensure input stages_before dicts/lists were NOT mutated by incremental accumulator
    assert list(fp_complex.per_operation_translations[3].stages[0]["$unset"]) == ["d1", "d2"]
    assert list(fp_complex.per_operation_translations[0].stages[0]["$addFields"].keys()) == ["cfg"]

    # 3. $addFields + $addFields -> $addFields vs + $set -> $set promotion + RAW read refusal
    t_raw = [
        OperationTranslation(0, AddAttrOp("c", "x", DataType.INT, 1), "ADD_ATTR", ({"$addFields": {"x": {"$literal": 1}}},)),
        OperationTranslation(1, AddAttrOp("c", "y", DataType.INT, 2), "ADD_ATTR", ({"$addFields": {"y": {"$literal": 2}}},)),
        OperationTranslation(2, CastAttrOp("c", ("z",), DataType.INT), "CAST_ATTR", ({"$set": {"z": {"$convert": {"input": "$z", "to": 16}}}},)),
        OperationTranslation(3, CastAttrOp("c", ("w",), DataType.INT), "CAST_ATTR", ({"$set": {"w": {"$convert": {"input": "$x", "to": 16}}}},)),
    ]
    res_raw = consolidate_pipeline_stages(t_raw)
    _assert_consolidator_matches_reference(t_raw)
    assert res_raw.stages_after_count == 2
    assert res_raw.stages_after[0] == {
        "$set": {"x": {"$literal": 1}, "y": {"$literal": 2}, "z": {"$convert": {"input": "$z", "to": 16}}}
    }
    assert res_raw.stage_provenances == ("ADD_ATTR+ADD_ATTR+CAST_ATTR", "CAST_ATTR")

    # 4. Large 250-op independent chain: finalized cleanly once, order preserved
    large_ops = [AddAttrOp("c", f"f_{i}", DataType.INT, i) for i in range(150)] + [
        DeleteFeatureOp("c", f"g_{i}") for i in range(100)
    ]
    fp_large, _ = build_fused_pipeline(large_ops)
    res_large = consolidate_pipeline_stages(fp_large.per_operation_translations)
    _assert_consolidator_matches_reference(fp_large.per_operation_translations)
    assert res_large.stages_after_count == 2
    assert list(res_large.stages_after[0]["$addFields"].keys()) == [f"f_{i}" for i in range(150)]
    assert res_large.stages_after[1]["$unset"] == [f"g_{i}" for i in range(100)]

    # 5. Seeded random single-collection scripts differential comparison
    rng = Random(42)
    fields = list("abcdefghij")
    for _ in range(80):
        ops_rand: list[SchemaChangeOperation] = []
        for _step in range(rng.randint(2, 20)):
            kind = rng.choice((AddAttrOp, DeleteFeatureOp, RenameFeatureOp, CastAttrOp))
            if kind is AddAttrOp:
                ops_rand.append(AddAttrOp("c", rng.choice(fields), DataType.INT, 1))
            elif kind is DeleteFeatureOp:
                fs = tuple(rng.sample(fields, rng.randint(1, 2)))
                ops_rand.append(DeleteFeatureOp("c", fs))
            elif kind is RenameFeatureOp:
                s, d = rng.sample(fields, 2)
                ops_rand.append(RenameFeatureOp("c", s, d))
            else:
                fs = tuple(rng.sample(fields, rng.randint(1, 2)))
                ops_rand.append(CastAttrOp("c", fs, DataType.INT))
        fp_r, _ = build_fused_pipeline(ops_rand)
        _assert_consolidator_matches_reference(fp_r.per_operation_translations)


# ---------------------------------------------------------------------------
# Task B — C4 Rolling-Barrier Greedy Scheduler Unit Tests
# ---------------------------------------------------------------------------


def test_task_b_c4_rolling_barrier_semantics_boundaries_and_no_dag() -> None:
    # 1. Stable first-seen collection order ("Z" before "A") + blocked_fields propagation + RENAME singleton
    schema = LogicalSchema.from_dict(
        "db",
        {
            "Z": {"d1": DataType.INT, "r1": DataType.STRING, "r2": DataType.STRING},
            "A": {"x": DataType.STRING, "y": DataType.STRING},
        },
    )
    reused_add = AddAttrOp("A", "x", DataType.INT, 9)
    ops: list[SchemaChangeOperation] = [
        AddAttrOp("Z", "z_add", DataType.INT, 1),       # 0: Z
        AddAttrOp("A", "a1", DataType.INT, 1),          # 1: A batch 0 (SET_ADD)
        DeleteFeatureOp("A", ("x", "y")),               # 2: A UNSET deferred -> blocks {x, y}!
        reused_add,                                     # 3: A SET_ADD on x -> deferred (blocked!)
        RenameFeatureOp("Z", "r1", "r1_new"),           # 4: Z RENAME
        RenameFeatureOp("Z", "r2", "r2_new"),           # 5: Z second RENAME (separate singleton seed)
        AddAttrOp("A", "y", DataType.INT, 7),           # 6: A SET_ADD on y -> deferred (blocked by DEL(x,y)!)
        AddAttrOp("A", "a2", DataType.INT, 2),          # 7: A SET_ADD on a2 -> disjoint from {x,y} -> ADMITTED to batch 0!
        CastAttrOp("A", ("x",), DataType.STRING),       # 8: A SET_ADD on x (follows reused_add x) -> blocked by {x, y}!
    ]

    with (
        patch("src.scheduler.build_dependency_graph", side_effect=AssertionError("DAG forbidden")),
        patch("src.scheduler.schedule_operations", side_effect=AssertionError("DAG P1 forbidden")),
        patch("src.scheduler.schedule_operations_prefix_ready", side_effect=AssertionError("Prefix P1 forbidden")),
        patch("src.scheduler.verify_dependency_order_preserved", side_effect=AssertionError("DAG verify forbidden")),
        patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("DAG forbidden")),
    ):
        c4_res = schedule_c4_rolling_barrier(ops, schema)
        c4_plan = build_c4_execution_plan(ops, schema)
        c4_plan.verify(verify_policy_schedule=True)

    # Z collected first: 0 (ADD), 4 (RENAME), 5 (RENAME)
    # A batch 0: 1 (seed a1), 7 (a2 disjoint from blocked {x, y})
    # A batch 1: 2 (DEL(x,y) seed), A batch 2: 3, 6, 8 (remaining SET_ADD blocked earlier)
    assert [o.original_index for o in c4_res.scheduled_occurrences] == [
        0,
        4,
        5,
        1,
        7,
        2,
        3,
        6,
        8,
    ]
    assert c4_plan.actual_emitted_occurrence_indices == (0, 4, 5, 1, 7, 2, 3, 6, 8)
    assert c4_res.batch_count == 6
    assert c4_plan.accounting.dag_node_count == 0
    assert c4_plan.accounting.dag_edge_count == 0
    assert c4_plan.scheduler_representation is None
    assert c4_plan.original_occurrences[3].to_operation() == reused_add

    # Repeated exact op instance across interleaved collections preserves distinct indices
    rep_schema = LogicalSchema.from_dict("db", {"A": {"k": DataType.STRING}, "B": {"b": DataType.INT}})
    rep_cast = CastAttrOp("A", ("k",), DataType.INT)
    rep_ops = [rep_cast, DeleteFeatureOp("B", "b"), rep_cast]
    assert rep_ops[0] is rep_ops[2]
    rep_c4 = build_c4_execution_plan(rep_ops, rep_schema)
    assert rep_c4.actual_emitted_occurrence_indices == (0, 2, 1)

    # 2. Expected schema revalidation rejection -> direct scheduler raises ReorderedScheduleSchemaRejectionError;
    #    Phase 3.2C build_c4_execution_plan orchestrates verified pre-write C2 fallback if C2 is valid,
    #    or aborts with GroupingRejectionError if C2 grouping also fails revalidation.
    from src.grouping import GroupingRejectionError

    class RejectPostReorderValidator(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, operations):
            indices = [o.original_index for o in operations if hasattr(o, "original_index")]
            if indices != list(range(len(operations))):
                raise SchemaValidationError("Expected post-reorder schema mismatch")
            return super().validate_and_apply_sequence(initial_schema, operations)

    with pytest.raises(ReorderedScheduleSchemaRejectionError) as exc_info:
        schedule_c4_rolling_barrier(ops, schema, validator=RejectPostReorderValidator())
    assert isinstance(exc_info.value, SchemaValidationError)
    assert exc_info.value.config_label == "C4"

    # Multi-collection ops reorder both in C4 and C2 -> C2 fallback must abort cleanly (no B1 cascade)
    with pytest.raises(GroupingRejectionError):
        build_c4_execution_plan(ops, schema, validator=RejectPostReorderValidator())

    # 3. Corrupted dependency order inside build_c4 raises DependencyAnalysisError (NOT ReorderedScheduleSchemaRejectionError)
    bad_order = tuple(reversed(c4_res.original_occurrences))
    tampered_res = replace(c4_res, scheduled_occurrences=bad_order)
    with patch("src.execution_plans.schedule_c4_rolling_barrier", return_value=tampered_res):
        with pytest.raises(DependencyAnalysisError):
            build_c4_execution_plan(ops, schema)

    # 4. Dependency-preserving schedule != C4 policy schedule (Task E distinction)
    # Build a valid plan in original order for simple independent SET_ADD + UNSET on A
    simple_schema = LogicalSchema.from_dict("db", {"A": {"d": DataType.INT}})
    simple_ops = [
        AddAttrOp("A", "a1", DataType.INT, 1),
        DeleteFeatureOp("A", "d"),
        AddAttrOp("A", "a2", DataType.INT, 2),
    ]
    c4_simple = build_c4_execution_plan(simple_ops, simple_schema)
    b1_simple = build_execution_plan(MigrationConfig.B1, simple_ops, simple_schema)
    # Original order (0, 1, 2) preserves all dependencies cleanly, yet differs from C4 (0, 2, 1)!
    from src.execution_plans import _derive_calls_and_accounting

    dep_ok_calls, dep_ok_schema, dep_ok_acc = _derive_calls_and_accounting(
        MigrationConfig.C4,
        c4_simple.original_occurrences,
        b1_simple.original_occurrences,
        simple_schema,
        LogicalSchemaValidator(),
        dag_node_count=0,
        dag_edge_count=0,
        planning_time_ms=0.0,
    )
    dep_valid_not_c4 = replace(
        c4_simple,
        scheduled_occurrences=b1_simple.original_occurrences,
        actual_emitted_occurrence_indices=(0, 1, 2),
        client_calls=dep_ok_calls,
        frozen_final_schema=dep_ok_schema,
        accounting=dep_ok_acc,
    )
    verify_execution_plan(dep_valid_not_c4, verify_policy_schedule=False)  # dependency-valid
    with pytest.raises(PlanIntegrityError, match="C4 rolling-barrier"):
        verify_execution_plan(dep_valid_not_c4, verify_policy_schedule=True)  # policy mismatch!


# ---------------------------------------------------------------------------
# Task C & E — Prefix-Ready P1, Zero DAG, Priority Rules, & Trust Boundaries
# ---------------------------------------------------------------------------


def test_task_c_prefix_ready_p1_priority_blocked_middle_and_no_dag() -> None:
    schema = LogicalSchema.from_dict(
        "db",
        {
            "C": {"x": DataType.INT, "y": DataType.INT, "r1": DataType.STRING, "r2": DataType.STRING},
            "U": {"u": DataType.INT},
        },
    )
    # Blocked-middle regression: CAST x; CAST (x,y); CAST y; ADD z
    # Middle CAST(x,y) is blocked by CAST x, yet MUST add y to prefix_touched so CAST y stays blocked!
    # ADD z (on field z) IS ready and may run ahead of CAST(x,y) under SET_ADD affinity.
    blocked_mid_ops: list[SchemaChangeOperation] = [
        CastAttrOp("C", ("x",), DataType.STRING),
        CastAttrOp("C", ("x", "y"), DataType.INT),
        CastAttrOp("C", ("y",), DataType.DOUBLE),
        AddAttrOp("C", "z", DataType.INT, 1),
    ]

    # RENAME start & RENAME affinity: when first op is RENAME, no start penalty; if second RENAME is ready,
    # RENAME affinity picks it before SET_ADD! Collection switch to U resets active_family to None.
    rename_ops: list[SchemaChangeOperation] = [
        RenameFeatureOp("C", "r1", "r1_b"),
        AddAttrOp("C", "a", DataType.INT, 1),
        RenameFeatureOp("C", "r2", "r2_b"),
        DeleteFeatureOp("U", "u"),
    ]

    with (
        patch("src.scheduler.build_dependency_graph", side_effect=AssertionError("DAG forbidden")),
        patch("src.scheduler.schedule_operations", side_effect=AssertionError("DAG P1 forbidden")),
        patch("src.scheduler.verify_dependency_order_preserved", side_effect=AssertionError("DAG verify forbidden")),
        patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("DAG forbidden")),
    ):
        pref_bm = schedule_operations_prefix_ready(
            blocked_mid_ops, schema, record_ready_sets=True
        )
        pref_plan = build_p1_execution_plan(
            blocked_mid_ops, schema, representation=P1Representation.PREFIX_READY
        )
        pref_plan.verify(verify_policy_schedule=True)

        pref_ren = schedule_operations_prefix_ready(rename_ops, schema, record_ready_sets=True)

    # In blocked_mid_ops: step 0 ready is {0 (CAST x), 3 (ADD z)} — index 2 (CAST y) is BLOCKED!
    assert pref_bm.step_ready_index_sets[0] == frozenset({0, 3})
    bm_indices = [o.original_index for o in pref_bm.scheduled_occurrences]
    assert bm_indices == [0, 1, 2, 3]
    assert bm_indices.index(0) < bm_indices.index(1) < bm_indices.index(2)

    # Disjoint family affinity overtaking while middle op stays blocked
    overtake_schema = LogicalSchema.from_dict("db", {"C": {"d1": DataType.INT, "d2": DataType.INT, "x": DataType.INT, "y": DataType.INT}})
    overtake_ops: list[SchemaChangeOperation] = [
        DeleteFeatureOp("C", "d1"),
        CastAttrOp("C", ("x",), DataType.INT),
        CastAttrOp("C", ("x", "y"), DataType.INT),
        CastAttrOp("C", ("y",), DataType.INT),
        DeleteFeatureOp("C", "d2"),
    ]
    pref_over = schedule_operations_prefix_ready(overtake_ops, overtake_schema, record_ready_sets=True)
    assert pref_over.step_ready_index_sets[0] == frozenset({0, 1, 4})
    assert [o.original_index for o in pref_over.scheduled_occurrences] == [0, 4, 1, 2, 3]

    # In rename_ops: step 0 picks RENAME 0 (no penalty at start); step 1 RENAME affinity picks 2 ahead of ADD 1;
    # step 2 picks ADD 1; step 3 switches to U (DELETE 3).
    assert [o.original_index for o in pref_ren.scheduled_occurrences] == [0, 2, 1, 3]
    assert pref_plan.scheduler_representation == "prefix_ready"
    assert pref_plan.accounting.dag_node_count == 0
    assert pref_plan.accounting.dag_edge_count == 0

    # Scheduler representation & database identity tamper checks (Task E)
    dag_plan = build_p1_execution_plan(
        blocked_mid_ops, schema, representation=P1Representation.EXPLICIT_DAG
    )
    assert dag_plan.scheduler_representation == "explicit_dag"
    assert dag_plan.accounting.dag_node_count == 4

    with pytest.raises(PlanIntegrityError, match="zero DAG"):
        verify_execution_plan(replace(dag_plan, scheduler_representation="prefix_ready"))
    with pytest.raises(PlanIntegrityError, match="dag_node_count"):
        verify_execution_plan(replace(pref_plan, scheduler_representation="explicit_dag"))

    c4_plan = build_c4_execution_plan(blocked_mid_ops, schema)
    with pytest.raises(PlanIntegrityError, match="scheduler_representation=None"):
        verify_execution_plan(replace(c4_plan, scheduler_representation="prefix_ready"))

    wrong_db_schema = LogicalSchema.from_dict("other_db", {"C": {"x": DataType.INT, "y": DataType.INT, "r1": DataType.STRING, "r2": DataType.STRING}, "U": {"u": DataType.INT}})
    with pytest.raises(PlanIntegrityError, match="database schema identity"):
        verify_execution_plan(pref_plan, expected_initial_schema=wrong_db_schema)

    # Mocked wrong prefix-ready scheduler substitution rejected (length mismatch and snapshot mismatch)
    short_wrong_pref = schedule_operations_prefix_ready(
        [AddAttrOp("C", "z", DataType.INT, 999)], schema
    )
    with patch("src.execution_plans.schedule_operations_prefix_ready", return_value=short_wrong_pref):
        with pytest.raises(DependencyAnalysisError, match="length mismatch"):
            build_p1_execution_plan(
                blocked_mid_ops, schema, representation=P1Representation.PREFIX_READY
            )

    mismatch_wrong_pref = schedule_operations_prefix_ready(
        blocked_mid_ops[:-1] + [AddAttrOp("C", "z", DataType.INT, 999)], schema
    )
    with patch("src.execution_plans.schedule_operations_prefix_ready", return_value=mismatch_wrong_pref):
        with pytest.raises(DependencyAnalysisError, match="snapshot mismatch"):
            build_p1_execution_plan(
                blocked_mid_ops, schema, representation=P1Representation.PREFIX_READY
            )


# ---------------------------------------------------------------------------
# Task D — Exact 8-Level P1 Representation Equivalence & K1/K2 Counts
# ---------------------------------------------------------------------------


def test_task_d_exact_p1_equivalence_and_k1_k2_structural_unit() -> None:
    schema = LogicalSchema.from_dict(
        "db",
        {
            "C": {"a": DataType.INT, "c": DataType.INT, "d1": DataType.INT},
            "U": {"u1": DataType.INT},
        },
    )
    k1: list[SchemaChangeOperation] = [
        DeleteFeatureOp("C", "d1"),
        RenameFeatureOp("C", "a", "b"),
        AddAttrOp("C", "x", DataType.INT, 1),
        CastAttrOp("C", ("b",), DataType.INT),
    ]
    k2: list[SchemaChangeOperation] = [
        RenameFeatureOp("C", "a", "b"),
        AddAttrOp("C", "x", DataType.INT, 1),
        CastAttrOp("C", ("b",), DataType.INT),
        RenameFeatureOp("C", "c", "d"),
        AddAttrOp("C", "y", DataType.INT, 1),
        CastAttrOp("C", ("d",), DataType.INT),
    ]

    rep_empty = assert_p1_representations_equivalent([], schema)
    assert rep_empty.equivalent
    assert build_c4_execution_plan([], schema).accounting.aggregation_stage_count == 0

    rep_k1 = assert_p1_representations_equivalent(k1, schema)
    c4_k1 = build_c4_execution_plan(k1, schema)
    assert c4_k1.accounting.aggregation_stage_count == 4
    assert rep_k1.prefix_ready_plan.accounting.aggregation_stage_count == 5

    rep_k2 = assert_p1_representations_equivalent(k2, schema)
    c4_k2 = build_c4_execution_plan(k2, schema)
    assert c4_k2.accounting.aggregation_stage_count == 6
    assert rep_k2.prefix_ready_plan.accounting.aggregation_stage_count == 5

    # Blocked-middle & aliasing
    cast_a = CastAttrOp("C", ("a",), DataType.INT)
    for ops_case in (
        [CastAttrOp("C", ("a",), DataType.INT), CastAttrOp("C", ("a", "c"), DataType.INT), CastAttrOp("C", ("c",), DataType.INT), AddAttrOp("C", "z", DataType.INT, 1)],
        [cast_a, cast_a],
        [cast_a, AddAttrOp("U", "new_u", DataType.INT, 1), cast_a],
        [DeleteFeatureOp("C", "a"), AddAttrOp("C", "a", DataType.INT, 1), DeleteFeatureOp("C", "a")],
    ):
        assert_p1_representations_equivalent(ops_case, schema)

    # Seeded random valid scripts across multi-collection schemas
    fields = list("abcdef")
    rng = Random(7)
    for _ in range(50):
        spec = {c: {f: DataType.INT for f in rng.sample(fields, rng.randint(0, 6))} for c in ("A", "B")}
        rand_schema = LogicalSchema.from_dict("rand_db", spec)
        rand_ops: list[SchemaChangeOperation] = []
        for _step in range(rng.randint(1, 18)):
            c = rng.choice(("A", "B"))
            used, free = sorted(spec[c]), sorted(set(fields) - spec[c].keys())
            choices = ([AddAttrOp] if free else []) + ([DeleteFeatureOp, CastAttrOp] if used else []) + ([RenameFeatureOp] if used and free else [])
            kind = rng.choice(choices)
            if kind is AddAttrOp:
                f = rng.choice(free)
                rand_ops.append(AddAttrOp(c, f, DataType.INT, 1))
                spec[c][f] = DataType.INT
            elif kind is RenameFeatureOp:
                s, d = rng.choice(used), rng.choice(free)
                rand_ops.append(RenameFeatureOp(c, s, d))
                spec[c][d] = spec[c].pop(s)
            elif kind is DeleteFeatureOp:
                fs = tuple(rng.sample(used, rng.randint(1, min(2, len(used)))))
                rand_ops.append(DeleteFeatureOp(c, fs))
                for f in fs:
                    del spec[c][f]
            else:
                fs = tuple(rng.sample(used, rng.randint(1, min(2, len(used)))))
                t = rng.choice([DataType.INT, DataType.DOUBLE])
                rand_ops.append(CastAttrOp(c, fs, t))
                spec[c].update(dict.fromkeys(fs, t))
        assert_p1_representations_equivalent(rand_ops, rand_schema)

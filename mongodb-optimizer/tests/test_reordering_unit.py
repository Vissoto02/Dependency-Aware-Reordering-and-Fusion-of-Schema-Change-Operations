"""Unit tests for Phase 2.4 grouping, dependency DAG, scheduler, and consolidation."""

from __future__ import annotations

from dataclasses import dataclass

import pytest

from src.dependency import (
    DependencyAnalysisError,
    DependencyEdge,
    DependencyGraph,
    DependencyKind,
    _verify_acyclic,
    build_dependency_graph,
    compute_footprint,
    verify_dependency_order_preserved,
)
from src.feasibility_configs import FeasibilityConfig, plan_configuration
from src.fusion_feasibility import OperationTranslation, translate_sco_to_pipeline_stages
from src.grouping import GroupingRejectionError, stable_group_by_collection
from src.operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
)
from src.scheduler import schedule_operations
from src.schema import LogicalSchema, LogicalSchemaValidator, SchemaValidationError
from src.stage_consolidation import (
    consolidate_pipeline_stages,
    extract_referenced_fields,
)
from src.types import DataType


def test_footprint_read_write_and_schema_sets() -> None:
    fp_add = compute_footprint(0, AddAttrOp("u", "x", DataType.INT, 1))
    assert fp_add.read_set == frozenset()
    assert fp_add.write_set == frozenset({"x"})
    assert fp_add.created_fields == frozenset({"x"})
    assert fp_add.required_absent_fields == frozenset({"x"})

    fp_del = compute_footprint(1, DeleteFeatureOp("u", ("a", "b")))
    assert fp_del.read_set == frozenset()
    assert fp_del.write_set == frozenset({"a", "b"})
    assert fp_del.removed_fields == frozenset({"a", "b"})
    assert fp_del.required_existing_fields == frozenset({"a", "b"})

    fp_ren = compute_footprint(2, RenameFeatureOp("u", "src", "dst"))
    assert fp_ren.read_set == frozenset({"src", "dst"})
    assert fp_ren.write_set == frozenset({"src", "dst"})
    assert fp_ren.created_fields == frozenset({"dst"})
    assert fp_ren.removed_fields == frozenset({"src"})
    assert fp_ren.required_existing_fields == frozenset({"src"})
    assert fp_ren.required_absent_fields == frozenset({"dst"})

    fp_cast = compute_footprint(3, CastAttrOp("u", ("age",), DataType.INT))
    assert fp_cast.read_set == frozenset({"age"})
    assert fp_cast.write_set == frozenset({"age"})
    assert fp_cast.required_existing_fields == frozenset({"age"})


def test_dependency_categories_and_swap_edges() -> None:
    schema = LogicalSchema.from_dict(
        "db", {"u": {"a": DataType.INT, "b": DataType.STRING}}
    )
    ops = [
        RenameFeatureOp("u", "a", "tmp"),
        RenameFeatureOp("u", "b", "a"),
        RenameFeatureOp("u", "tmp", "b"),
    ]
    graph = build_dependency_graph(ops, schema)
    assert graph.node_count == 3
    assert graph.edge_count == 3

    edge_map = {(e.source_index, e.target_index): e for e in graph.edges}
    assert DependencyKind.WAR in edge_map[(0, 1)].categories
    assert DependencyKind.SCHEMA_REMOVE_CREATE in edge_map[(0, 1)].categories
    assert DependencyKind.RAW in edge_map[(0, 2)].categories
    assert DependencyKind.SCHEMA_CREATE_USE in edge_map[(0, 2)].categories
    assert DependencyKind.WAR in edge_map[(1, 2)].categories


def test_cycle_detection_reports_without_deleting_operations() -> None:
    fp0 = compute_footprint(0, AddAttrOp("u", "a", DataType.INT, 1))
    fp1 = compute_footprint(1, AddAttrOp("u", "b", DataType.INT, 2))
    cyclic_graph = DependencyGraph(
        footprints=(fp0, fp1),
        edges=(
            DependencyEdge(0, 1, "u", (DependencyKind.WAW,), ("a",)),
            DependencyEdge(1, 0, "u", (DependencyKind.WAW,), ("a",)),
        ),
        adjacency={0: (1,), 1: (0,)},
        in_degrees={0: 1, 1: 1},
    )
    with pytest.raises(DependencyAnalysisError, match="cycle"):
        _verify_acyclic(cyclic_graph)


def test_verify_dependency_order_rejects_inverted_ops() -> None:
    schema = LogicalSchema.from_dict("db", {"u": {"age": DataType.STRING}})
    ops = [
        RenameFeatureOp("u", "age", "years"),
        CastAttrOp("u", ("years",), DataType.INT),
    ]
    graph = build_dependency_graph(ops, schema)
    with pytest.raises(DependencyAnalysisError, match="Dependency violation"):
        verify_dependency_order_preserved(graph, [ops[1], ops[0]])


def test_stable_grouping_preserves_intra_collection_order_and_rejects_invalid() -> None:
    schema = LogicalSchema.from_dict(
        "db",
        {
            "users": {"a": DataType.STRING, "b": DataType.STRING},
            "orders": {"x": DataType.STRING},
        },
    )
    ops = [
        AddAttrOp("users", "u1", DataType.INT, 1),
        CastAttrOp("orders", ("x",), DataType.DOUBLE),
        RenameFeatureOp("users", "a", "a_new"),
        AddAttrOp("orders", "o1", DataType.BOOL, True),
        CastAttrOp("users", ("b",), DataType.INT),
    ]
    res = stable_group_by_collection(ops, schema)
    assert res.collection_order == ("users", "orders")
    assert [op.collection for op in res.grouped_operations] == [
        "users",
        "users",
        "users",
        "orders",
        "orders",
    ]
    assert res.grouped_operations[:3] == (ops[0], ops[2], ops[4])
    assert res.grouped_operations[3:] == (ops[1], ops[3])

    @dataclass
    class BadOp:
        collection: str = "users"

    with pytest.raises(GroupingRejectionError):
        stable_group_by_collection([BadOp()], schema)  # type: ignore[list-item]


def test_extract_referenced_fields_ignores_dollar_literals() -> None:
    assert extract_referenced_fields({"$literal": "$secret_field"}) == set()
    assert extract_referenced_fields({"$literal": {"$set": "$x"}}) == set()
    assert extract_referenced_fields({"$convert": {"input": "$age", "to": 16}}) == {
        "age"
    }
    assert extract_referenced_fields("$$REMOVE") == set()


def test_stage_consolidation_merge_and_refusal_rules() -> None:
    def make_trans(ops_list):
        out = []
        for idx, op in enumerate(ops_list):
            kind, stages = translate_sco_to_pipeline_stages(op)
            out.append(OperationTranslation(idx, op, kind, stages))
        return out

    # 1. ADD age followed by CAST age MUST BE REFUSED
    cons_dep = consolidate_pipeline_stages(
        make_trans(
            [
                AddAttrOp("u", "age", DataType.STRING, "42"),
                CastAttrOp("u", ("age",), DataType.INT),
            ]
        )
    )
    assert cons_dep.stages_before_count == 2
    assert cons_dep.stages_after_count == 2
    assert cons_dep.stages_eliminated == 0
    assert cons_dep.decisions[0].merged is False

    # 2. Independent ADD + ADD + CAST (disjoint fields) merges cleanly
    cons_indep = consolidate_pipeline_stages(
        make_trans(
            [
                AddAttrOp("u", "a", DataType.STRING, "$b"),
                AddAttrOp("u", "c", DataType.INT, 1),
                CastAttrOp("u", ("b",), DataType.INT),
            ]
        )
    )
    assert cons_indep.stages_before_count == 3
    assert cons_indep.stages_after_count == 1
    assert cons_indep.stages_eliminated == 2

    # 3. CAST v -> Double followed by CAST v -> Int MUST BE REFUSED
    cons_cast_overlap = consolidate_pipeline_stages(
        make_trans(
            [
                CastAttrOp("u", ("v",), DataType.DOUBLE),
                CastAttrOp("u", ("v",), DataType.INT),
            ]
        )
    )
    assert cons_cast_overlap.stages_after_count == 2
    assert cons_cast_overlap.decisions[0].merged is False

    # 4. RENAME is protected conservatively even next to CAST/DELETE
    cons_ren = consolidate_pipeline_stages(
        make_trans(
            [
                CastAttrOp("u", ("x",), DataType.INT),
                RenameFeatureOp("u", "y", "z"),
                DeleteFeatureOp("u", ("w",)),
            ]
        )
    )
    assert cons_ren.stages_before_count == 4
    assert cons_ren.stages_after_count == 4
    assert all(not d.merged for d in cons_ren.decisions)


def test_scheduler_fallback_on_revalidation_failure() -> None:
    class RejectSecondPassValidator(LogicalSchemaValidator):
        def __init__(self) -> None:
            self.calls = 0

        def validate_and_apply_sequence(self, initial_schema, operations):
            self.calls += 1
            # Fail on the post-schedule revalidation call (3rd call)
            if self.calls == 3:
                raise SchemaValidationError("Forced post-schedule validation failure")
            return super().validate_and_apply_sequence(initial_schema, operations)

    schema = LogicalSchema.from_dict("db", {"u": {"d1": DataType.INT}})
    ops = [
        AddAttrOp("u", "a", DataType.INT, 1),
        DeleteFeatureOp("u", ("d1",)),
        AddAttrOp("u", "b", DataType.INT, 2),
    ]
    res = schedule_operations(ops, schema, validator=RejectSecondPassValidator())
    assert res.fell_back_to_original is True
    assert res.scheduled_operations == tuple(ops)
    assert res.reordered_op_count == 0


def test_plan_configurations_a_through_e_counts() -> None:
    schema = LogicalSchema.from_dict(
        "db",
        {
            "users": {"d1": DataType.INT, "d2": DataType.INT, "c1": DataType.STRING},
            "orders": {"o_del": DataType.INT},
        },
    )
    ops = [
        AddAttrOp("users", "a1", DataType.INT, 1),
        DeleteFeatureOp("orders", ("o_del",)),
        DeleteFeatureOp("users", ("d1",)),
        AddAttrOp("orders", "o_add", DataType.STRING, "x"),
        AddAttrOp("users", "a2", DataType.INT, 2),
        DeleteFeatureOp("users", ("d2",)),
        CastAttrOp("users", ("c1",), DataType.INT),
    ]
    plans = {
        cfg: plan_configuration(cfg, ops, schema)
        for cfg in FeasibilityConfig
    }
    assert plans[FeasibilityConfig.A_B1_SEQUENTIAL].update_operation_count == 7
    assert plans[FeasibilityConfig.B_ORIG_ORDER_FUSION].update_operation_count == 5
    assert plans[FeasibilityConfig.C_G2_GROUPING_FUSION].update_operation_count == 2
    assert plans[FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION].update_operation_count == 2
    assert plans[FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION].update_operation_count == 2

    # Stages: C=7 -> D=7 (no adjacent merges inside G2!) -> E=4 (users: SET_ADD(a1,a2,c1)+UNSET(d1,d2)=2, orders: 2)
    assert plans[FeasibilityConfig.C_G2_GROUPING_FUSION].stages_after_consolidation == 7
    assert plans[FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION].stages_after_consolidation == 7
    assert plans[FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION].stages_after_consolidation == 4

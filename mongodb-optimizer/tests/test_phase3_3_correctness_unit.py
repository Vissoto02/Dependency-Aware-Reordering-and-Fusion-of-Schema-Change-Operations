"""Unit tests for Phase 3.3 correctness suite, independent oracle, and planner invariants."""

from __future__ import annotations

import math
from unittest.mock import patch

import pytest
from bson import BSON, Int64, ObjectId

from src.execution_plans import MigrationConfig, P1Representation, build_execution_plan
from src.operations import AddAttrOp, CastAttrOp, RenameFeatureOp
from src.schema import LogicalSchema
from src.types import DataType
from tests.phase3_3_correctness_suite import (
    ALL_A1_TAGS,
    ALL_A2_TAGS,
    build_deterministic_workloads,
    build_seeded_workloads,
    compute_independent_expected_state,
    retarget_workload,
)


def test_deterministic_matrix_covers_all_a1_and_a2_tags() -> None:
    workloads = build_deterministic_workloads()
    assert 20 <= len(workloads) <= 30
    wids = [w.workload_id for w in workloads]
    assert len(set(wids)) == len(workloads)

    seen_a1: set[str] = set()
    seen_a2: set[str] = set()
    for w in workloads:
        seen_a1.update(w.a1_tags)
        seen_a2.update(w.a2_tags)
    assert set(ALL_A1_TAGS).issubset(seen_a1), f"Missing A1 tags: {set(ALL_A1_TAGS) - seen_a1}"
    assert set(ALL_A2_TAGS).issubset(seen_a2), f"Missing A2 tags: {set(ALL_A2_TAGS) - seen_a2}"


def test_seeded_workloads_are_deterministic_and_varied() -> None:
    batch_a = build_seeded_workloads()
    batch_b = build_seeded_workloads()
    assert len(batch_a) == 20

    coll_counts: set[int] = set()
    op_counts: set[int] = set()
    for wa, wb in zip(batch_a, batch_b):
        assert wa.workload_id == wb.workload_id
        assert wa.seed == wb.seed
        assert BSON.encode({"d": wa.initial_docs_by_coll}) == BSON.encode({"d": wb.initial_docs_by_coll})
        assert wa.initial_schema_spec == wb.initial_schema_spec
        assert wa.ops_factory() == wb.ops_factory()
        coll_counts.add(len(wa.initial_docs_by_coll))
        op_counts.add(len(wa.ops_factory()))

    assert len(coll_counts) >= 3
    assert len(op_counts) >= 5


def test_independent_oracle_first_principles_and_unsupported_boundary() -> None:
    from tests.phase3_3_correctness_suite import IndependentOracleUnsupportedError

    schema = LogicalSchema.from_dict(
        "sco_research_dev",
        {"items": {"src": DataType.STRING, "n": DataType.DOUBLE, "i": DataType.INT}},
    )
    init_docs = {
        "items": [
            {"_id": 1, "src": None, "n": -0.0, "i": Int64(7), "unmodeled": "keep"},
            {"_id": 2, "dst": "stray_keep", "n": 12.0, "i": True},
        ]
    }
    ops = [
        RenameFeatureOp("items", "src", "dst"),
        CastAttrOp("items", ("n",), DataType.STRING),
        CastAttrOp("items", ("i",), DataType.INT),
        AddAttrOp("items", "lit", DataType.STRING, "$src"),
    ]
    out = compute_independent_expected_state("sco_research_dev", ops, schema, init_docs)
    d1, d2 = out.final_docs_by_coll["items"]
    assert d1["dst"] is None
    assert "src" not in d1
    assert d1["n"] == "-0"
    assert type(d1["i"]) is int and d1["i"] == 7
    assert d1["lit"] == "$src"
    assert d1["unmodeled"] == "keep"

    assert d2["dst"] == "stray_keep"
    assert d2["n"] == "12"
    assert type(d2["i"]) is int and d2["i"] == 1
    assert out.touched_fields_by_coll == {"items": {"src", "dst", "n", "i", "lit"}}

    # Unmodeled non-integer string -> INT must explicitly refuse to guess
    bad_schema = LogicalSchema.from_dict("sco_research_dev", {"items": {"s": DataType.STRING}})
    with pytest.raises(IndependentOracleUnsupportedError):
        compute_independent_expected_state(
            "sco_research_dev",
            [CastAttrOp("items", ("s",), DataType.INT)],
            bad_schema,
            {"items": [{"_id": 1, "s": "12.9"}]},
        )

    # Retargeting preserves SCO object identity aliasing in D12
    d12 = next(w for w in build_deterministic_workloads() if w.workload_id == "D12")
    cmap = {lc: f"phys_{lc}" for lc in d12.initial_docs_by_coll}
    p_ops, _, _ = retarget_workload(d12, "sco_research_dev", cmap)
    assert p_ops[0] is p_ops[6]
    assert p_ops[1] is p_ops[5]


def test_all_46_workloads_plan_valid_p1_equivalent_and_graph_free() -> None:
    from src.execution_plans import assert_p1_representations_equivalent

    all_workloads = build_deterministic_workloads() + build_seeded_workloads()
    assert len(all_workloads) == 46

    graph_free_variants: tuple[tuple[MigrationConfig, P1Representation | None], ...] = (
        (MigrationConfig.B1, None),
        (MigrationConfig.B2, None),
        (MigrationConfig.C1, None),
        (MigrationConfig.C2, None),
        (MigrationConfig.C3, None),
        (MigrationConfig.C4, None),
        (MigrationConfig.P1, P1Representation.PREFIX_READY),
    )

    for w in all_workloads:
        cmap = {lc: f"unit_{w.workload_id}_{lc}" for lc in w.initial_docs_by_coll}
        ops, schema, docs = retarget_workload(w, "sco_research_dev", cmap)
        indep = compute_independent_expected_state("sco_research_dev", ops, schema, docs)
        assert indep.final_schema.name == "sco_research_dev"

        eq_report = assert_p1_representations_equivalent(ops, schema)
        assert eq_report.equivalent is True
        assert eq_report.accounting_matches is True

        with (
            patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("No DAG")),
            patch("src.scheduler.build_dependency_graph", side_effect=AssertionError("No DAG")),
        ):
            for cfg, rep in graph_free_variants:
                plan = build_execution_plan(cfg, ops, schema, p1_representation=rep)
                assert plan.accounting.dag_node_count == 0
                assert plan.accounting.dag_edge_count == 0

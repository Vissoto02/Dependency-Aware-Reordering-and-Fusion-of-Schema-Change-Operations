"""Phase 3.2B offline differential verification: incremental consolidation, C4, K1/K2, and 800-case P1 equivalence."""

from __future__ import annotations

import sys
from collections import Counter
from pathlib import Path
from random import Random
from typing import Sequence

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "audit-probes-167ed75d"))
sys.path.insert(0, str(ROOT / "audit-phase31-b26d"))

import schedule_probe as prev_probe  # type: ignore[import-not-found]
from bson import BSON

from src.execution_plans import (
    MigrationConfig,
    assert_p1_representations_equivalent,
    build_c4_execution_plan,
    build_execution_plan,
)
from src.operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from src.scheduler import P1Representation, schedule_operations, schedule_operations_prefix_ready
from src.schema import LogicalSchema
from src.types import DataType


def _audit_ref_c4_and_p1(
    schema: LogicalSchema,
    ops: Sequence[SchemaChangeOperation],
) -> tuple[list[int], list[int], int, int]:
    """Compatibility adapter using schedule_probe.py reference helpers without id(op)."""
    touched = [prev_probe.touches(op) for op in ops]
    families = [prev_probe.family(op) for op in ops]
    buckets: dict[str, list[int]] = {}
    for i, op in enumerate(ops):
        buckets.setdefault(op.collection, []).append(i)
    ref_p1: list[int] = []
    ref_c4: list[int] = []
    for bucket in buckets.values():
        ref_c4.extend(prev_probe.roll(bucket, families, touched))
        work = list(bucket)
        active = None
        while work:
            ready = prev_probe.prefix_ready(work, touched)
            chosen = (
                min(ready)
                if active is None
                else min(ready, key=lambda i: (families[i] != active, families[i] == "rename", i))
            )
            ref_p1.append(chosen)
            work.remove(chosen)
            active = families[chosen]
    p1_pipes = prev_probe.pipelines(ref_p1, ops)
    c4_pipes = prev_probe.pipelines(ref_c4, ops)
    return (
        ref_p1,
        ref_c4,
        sum(len(x[2]) for x in p1_pipes),
        sum(len(x[2]) for x in c4_pipes),
    )


def main() -> int:
    print("=== Phase 3.2B Production Equivalence & Historical Reference Comparison ===")

    # 1. K1 and K2 exact structural stage counts
    base_schema = LogicalSchema.from_dict(
        "audit",
        {
            "C": {"a": DataType.INT, "c": DataType.INT, "d1": DataType.INT},
            "U": {},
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

    for label, ops in (("empty", []), ("K1", k1), ("K2", k2)):
        rep = assert_p1_representations_equivalent(ops, base_schema)
        c4_plan = build_c4_execution_plan(ops, base_schema)
        p1_stages = rep.prefix_ready_plan.accounting.aggregation_stage_count
        c4_stages = c4_plan.accounting.aggregation_stage_count
        assert rep.explicit_plan.frozen_final_schema == c4_plan.frozen_final_schema
        print(f"  {label:<6}: P1(dag==prefix)={p1_stages} stages, C4={c4_stages} stages")
        if label == "K1":
            assert (c4_stages, p1_stages) == (4, 5)
        elif label == "K2":
            assert (c4_stages, p1_stages) == (6, 5)

    # 2. Blocked-middle chain + aliasing cases
    cast_a = CastAttrOp("C", ("a",), DataType.INT)
    del_a = DeleteFeatureOp("C", "a")
    edge_cases: list[tuple[str, list[SchemaChangeOperation]]] = [
        (
            "blocked-middle",
            [
                CastAttrOp("C", ("a",), DataType.INT),
                CastAttrOp("C", ("a", "c"), DataType.INT),
                CastAttrOp("C", ("c",), DataType.INT),
                AddAttrOp("C", "z", DataType.INT, 1),
                AddAttrOp("U", "u1", DataType.INT, 1),
            ],
        ),
        ("alias-2", [cast_a, cast_a]),
        ("alias-interleaved", [cast_a, AddAttrOp("U", "u1", DataType.INT, 1), cast_a]),
        ("alias-del-add-del", [del_a, AddAttrOp("C", "a", DataType.INT, 1), del_a]),
    ]
    for name, ops in edge_cases:
        rep = assert_p1_representations_equivalent(ops, base_schema)
        c4_plan = build_c4_execution_plan(ops, base_schema)
        assert rep.explicit_plan.frozen_final_schema == c4_plan.frozen_final_schema
        print(
            f"  {name:<18}: P1_indices={rep.prefix_ready_plan.actual_emitted_occurrence_indices}, "
            f"C4_indices={c4_plan.actual_emitted_occurrence_indices}"
        )

    # 3. Historical 10 fixed + demo fixture cases from audit probe
    fixture_count = 0
    for name, spec, ops in prev_probe.fixture_cases():
        fixture_count += 1
        schema = LogicalSchema.from_dict("audit", spec)
        rep = assert_p1_representations_equivalent(ops, schema)
        c4_plan = build_c4_execution_plan(ops, schema)
        assert rep.explicit_plan.frozen_final_schema == c4_plan.frozen_final_schema
        # Cross-check against preserved independent audit reference (compatible adapter)
        ref_p1, ref_c4, ref_p1_st, ref_c4_st = _audit_ref_c4_and_p1(schema, ops)
        assert list(rep.prefix_ready_plan.actual_emitted_occurrence_indices) == ref_p1
        assert list(c4_plan.actual_emitted_occurrence_indices) == ref_c4
        assert rep.prefix_ready_plan.accounting.aggregation_stage_count == ref_p1_st
        assert c4_plan.accounting.aggregation_stage_count == ref_c4_st
        print(f"  fixture {name:<22}: P1={ref_p1_st}, C4={ref_c4_st} stages (8-level eq=True)")

    # 4. All 800 seeded valid random scripts (20 seeds x 40 trials)
    prod_counts: Counter[str] = Counter()
    ref_counts: Counter[str] = Counter()
    for seed in range(20):
        rng = Random(seed)
        for _ in range(40):
            schema, ops = prev_probe.random_case(rng)
            rep = assert_p1_representations_equivalent(ops, schema)
            c4_plan = build_c4_execution_plan(ops, schema)
            assert rep.explicit_plan.frozen_final_schema == c4_plan.frozen_final_schema

            # Cross-check exact C4 & P1 matches independent probe reference
            ref_p1, ref_c4, ref_p1_st, ref_c4_st = _audit_ref_c4_and_p1(schema, ops)
            assert list(rep.prefix_ready_plan.actual_emitted_occurrence_indices) == ref_p1
            assert list(c4_plan.actual_emitted_occurrence_indices) == ref_c4
            p1_st = rep.prefix_ready_plan.accounting.aggregation_stage_count
            c4_st = c4_plan.accounting.aggregation_stage_count
            assert p1_st == ref_p1_st
            assert c4_st == ref_c4_st

            ref_counts["tie" if ref_p1_st == ref_c4_st else "p1 fewer" if ref_p1_st < ref_c4_st else "c4 fewer"] += 1
            prod_counts["tie" if p1_st == c4_st else "p1 fewer" if p1_st < c4_st else "c4 fewer"] += 1

    print(f"Fixture cases verified: {fixture_count}")
    print(f"800-case production C4 vs P1: {dict(prod_counts)}")
    print(f"800-case audit-ref  C4 vs P1: {dict(ref_counts)}")
    assert prod_counts == ref_counts == Counter({"tie": 632, "c4 fewer": 122, "p1 fewer": 46})
    print("EXACT MATCH: 8-level P1 equivalence & 800-case structural agreement verified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

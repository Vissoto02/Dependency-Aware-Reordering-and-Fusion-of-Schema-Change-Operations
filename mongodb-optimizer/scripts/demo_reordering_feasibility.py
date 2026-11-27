"""Phase 2.4 reproducible demonstration comparing configurations A through E."""

from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path
from typing import Any

from pymongo import MongoClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.dependency import build_dependency_graph, verify_dependency_order_preserved
from src.feasibility_configs import (
    FeasibilityConfig,
    execute_configuration,
    plan_configuration,
)
from src.grouping import stable_group_by_collection
from src.operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from src.scheduler import schedule_operations
from src.schema import LogicalSchema
from src.types import DataType

MONGO_URI = "mongodb://127.0.0.1:27017"
DEMO_DB = "sco_research_dev"


def format_op(op: SchemaChangeOperation) -> str:
    if isinstance(op, AddAttrOp):
        dt = op.data_type.value if op.data_type else "Untyped"
        return f"ADD {op.collection}.{op.attribute}: {dt} ({op.default_value!r})"
    if isinstance(op, DeleteFeatureOp):
        return f"DELETE {op.collection}.{','.join(op.attributes)}"
    if isinstance(op, RenameFeatureOp):
        return f"RENAME {op.collection}.{op.source_attribute} -> {op.target_attribute}"
    if isinstance(op, CastAttrOp):
        return f"CAST {op.collection}.{','.join(op.attributes)} -> {op.target_type.value}"
    return repr(op)


def main() -> int:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[DEMO_DB]

    datasets_tpl = {
        "users": [
            {"_id": "u1", "full_name": "Alice", "age_s": "28", "d1": True, "d2": "x"},
            {"_id": "u2", "full_name": "Bob", "age_s": None, "d1": False},
            {"_id": "u3", "full_name": "Carol"},
        ],
        "orders": [
            {"_id": "o1", "amount_s": "45.5", "old_flag": 1, "tmp_note": "ok"},
            {"_id": "o2", "amount_s": "10", "old_flag": 0},
        ],
    }

    schema_spec = {
        "users": {
            "full_name": DataType.STRING,
            "age_s": DataType.STRING,
            "d1": DataType.BOOL,
            "d2": DataType.STRING,
        },
        "orders": {
            "amount_s": DataType.STRING,
            "old_flag": DataType.INT,
            "tmp_note": DataType.STRING,
        },
    }

    # Mixed interleaved workload with dependent + independent SCOs across 2 collections
    ops_tpl: list[SchemaChangeOperation] = [
        AddAttrOp("users", "status", DataType.STRING, "$full_name"),
        DeleteFeatureOp("orders", ("old_flag",)),
        DeleteFeatureOp("users", ("d1",)),
        AddAttrOp("orders", "currency", DataType.STRING, "USD"),
        CastAttrOp("users", ("age_s",), DataType.INT),
        DeleteFeatureOp("users", ("d2",)),
        CastAttrOp("orders", ("amount_s",), DataType.DOUBLE),
        RenameFeatureOp("users", "full_name", "name"),
        AddAttrOp("users", "tier", DataType.STRING, "1"),
        RenameFeatureOp("orders", "tmp_note", "note"),
        CastAttrOp("users", ("tier",), DataType.INT),
    ]

    logical_schema = LogicalSchema.from_dict(DEMO_DB, schema_spec)
    graph = build_dependency_graph(ops_tpl, logical_schema)
    grouped = stable_group_by_collection(ops_tpl, logical_schema)
    scheduled = schedule_operations(ops_tpl, logical_schema)

    print(f"=== Phase 2.4 Reordering & Stage Consolidation Demo ({DEMO_DB}) ===")
    print("\n--- 1. Original Logical SCO Sequence ---")
    for i, op in enumerate(ops_tpl):
        print(f"  [{i}] {format_op(op)}")

    print(f"\n--- 2. Dependency Graph (Nodes={graph.node_count}, Edges={graph.edge_count}) ---")
    for fp in graph.footprints:
        print(
            f"  Node[{fp.index}] {fp.operation_kind:<8} coll={fp.collection:<6} "
            f"R={sorted(fp.read_set)} W={sorted(fp.write_set)} "
            f"pre=({fp.precondition_summary})"
        )
    for edge in graph.edges:
        cats = ",".join(c.value for c in edge.categories)
        print(
            f"  Edge: {edge.source_index} -> {edge.target_index} "
            f"[{edge.collection}] ({cats}) on {edge.shared_fields}"
        )

    print("\n--- 3. Stable Grouped Sequence (G2 Control) ---")
    for i, op in enumerate(grouped.grouped_operations):
        print(f"  [{i}] {format_op(op)}")

    print("\n--- 4. Dependency-Aware Reordered Sequence (Scheduler) ---")
    for i, op in enumerate(scheduled.scheduled_operations):
        print(f"  [{i}] {format_op(op)}")

    # Compare pipelines for Config C/D (before vs after adjacent consolidation) vs Config E
    plan_c = plan_configuration(FeasibilityConfig.C_G2_GROUPING_FUSION, ops_tpl, logical_schema)
    plan_d = plan_configuration(FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION, ops_tpl, logical_schema)
    plan_e = plan_configuration(FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION, ops_tpl, logical_schema)

    print("\n--- 5. Generated Pipelines Before vs After Consolidation ---")
    print("  [Config C — G2 Unconsolidated Pipelines]")
    for b in plan_c.batches:
        print(f"    {b.collection} ({b.stages_after_consolidation} stages): {json.dumps(b.update_spec)}")
    print("  [Config D — G2 + Adjacent Consolidation]")
    for b in plan_d.batches:
        print(f"    {b.collection} ({b.stages_after_consolidation} stages): {json.dumps(b.update_spec)}")
    print("  [Config E — Dependency-Aware Reordering + Consolidation]")
    for b in plan_e.batches:
        print(f"    {b.collection} ({b.stages_after_consolidation} stages): {json.dumps(b.update_spec)}")

    # Execute all 5 configurations on isolated collections and compare final states
    created_colls: list[str] = []
    final_docs_by_cfg: dict[FeasibilityConfig, dict[str, list[dict[str, Any]]]] = {}
    final_types_by_cfg: dict[FeasibilityConfig, dict[str, list[dict[str, Any]]]] = {}
    final_schemas_by_cfg: dict[FeasibilityConfig, dict[str, dict[str, str | None]]] = {}

    try:
        print("\n--- 6. Comparative Structural Measurements (A through E) ---")
        header = (
            f"  {'Config':<30} | {'SCOs':>4} | {'Colls':>5} | {'Reord':>5} | "
            f"{'UpdOps':>6} | {'StgPre':>6} | {'StgPost':>7} | {'Elim':>4} | {'Plan(ms)':>8}"
        )
        print(header)
        print("  " + "-" * (len(header) - 2))

        for cfg in FeasibilityConfig:
            tag = uuid.uuid4().hex[:8]
            cmap = {k: f"demo_p24_{cfg.name[0]}_{k}_{tag}" for k in datasets_tpl}
            for logical_c, phys_c in cmap.items():
                created_colls.append(phys_c)
                db[phys_c].insert_many([dict(d) for d in datasets_tpl[logical_c]])

            # Retarget ops and schema
            retargeted_ops: list[SchemaChangeOperation] = []
            for op in ops_tpl:
                t = cmap[op.collection]
                if isinstance(op, AddAttrOp):
                    retargeted_ops.append(AddAttrOp(t, op.attribute, op.data_type, op.default_value))
                elif isinstance(op, DeleteFeatureOp):
                    retargeted_ops.append(DeleteFeatureOp(t, op.attributes))
                elif isinstance(op, RenameFeatureOp):
                    retargeted_ops.append(RenameFeatureOp(t, op.source_attribute, op.target_attribute))
                elif isinstance(op, CastAttrOp):
                    retargeted_ops.append(CastAttrOp(t, op.attributes, op.target_type))

            retargeted_schema = LogicalSchema.from_dict(
                DEMO_DB, {cmap[k]: v for k, v in schema_spec.items()}
            )
            exec_res = execute_configuration(db, cfg, retargeted_ops, retargeted_schema)
            p = exec_res.plan
            assert p.graph is not None
            verify_dependency_order_preserved(p.graph, p.planned_operations)

            print(
                f"  {cfg.value:<30} | {p.logical_sco_count:>4} | {p.target_collection_count:>5} | "
                f"{p.reordered_op_count:>5} | {p.update_operation_count:>6} | "
                f"{p.stages_before_consolidation:>6} | {p.stages_after_consolidation:>7} | "
                f"{p.stages_eliminated:>4} | {p.planning_time_ms:>8.3f}"
            )

            # Capture normalized results
            final_docs_by_cfg[cfg] = {}
            final_types_by_cfg[cfg] = {}
            final_schemas_by_cfg[cfg] = {}
            for logical_c, phys_c in cmap.items():
                docs = list(db[phys_c].find().sort("_id", 1))
                final_docs_by_cfg[cfg][logical_c] = docs
                fields = list({k for d in docs for k in d.keys() if k != "_id"} | {"d1", "d2", "old_flag", "full_name", "tmp_note"})
                proj = {f: {"$type": f"${f}"} for f in sorted(fields)}
                final_types_by_cfg[cfg][logical_c] = list(
                    db[phys_c].aggregate([{"$sort": {"_id": 1}}, {"$project": proj}])
                )
                final_schemas_by_cfg[cfg][logical_c] = {
                    fn: f.data_type.value if f.data_type else None
                    for fn, f in p.final_schema.collections[phys_c].fields.items()
                }

        # Verify all 5 configurations match B1 on docs, Python types, BSON $types, and schemas
        ref_docs = final_docs_by_cfg[FeasibilityConfig.A_B1_SEQUENTIAL]
        ref_types = final_types_by_cfg[FeasibilityConfig.A_B1_SEQUENTIAL]
        ref_schema = final_schemas_by_cfg[FeasibilityConfig.A_B1_SEQUENTIAL]
        for cfg in FeasibilityConfig:
            assert final_docs_by_cfg[cfg] == ref_docs
            assert final_types_by_cfg[cfg] == ref_types
            assert final_schemas_by_cfg[cfg] == ref_schema
            for cname in ref_docs:
                for da, db_doc in zip(ref_docs[cname], final_docs_by_cfg[cfg][cname]):
                    for k in da:
                        assert type(da[k]) is type(db_doc[k])

        print("\n--- 7. Final Database-State & Schema Equivalence ---")
        for cname in ("users", "orders"):
            print(f"  Collection '{cname}' final docs (identical across A..E):")
            for d in ref_docs[cname]:
                print("   ", d)
            print(f"  Collection '{cname}' BSON $type:")
            for t in ref_types[cname]:
                print("   ", t)
            print(f"  Collection '{cname}' schema: {final_schemas_by_cfg[FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION][cname]}")

        print("\nVerification: ALL 5 CONFIGURATIONS A..E EQUIVALENT (VALUES, BSON TYPES, SCHEMAS).")
        return 0
    finally:
        for phys_c in created_colls:
            db.drop_collection(phys_c)
        print(f"Cleanup: dropped {len(created_colls)} temporary collections.")
        client.close()


if __name__ == "__main__":
    raise SystemExit(main())

"""Phase 2.3 demonstration comparing B1 sequential execution vs single-pipeline fusion."""

from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path
from typing import Any

from pymongo import MongoClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.executor import SequentialExecutor
from src.fusion_feasibility import ExperimentalFusionExecutor
from src.operations import AddAttrOp, CastAttrOp, DeleteFeatureOp, RenameFeatureOp
from src.schema import LogicalSchema
from src.types import DataType

MONGO_URI = "mongodb://127.0.0.1:27017"
DEMO_DB = "sco_research_dev"


def fetch_docs_and_types(
    coll: Any, fields: list[str]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    docs = list(coll.find().sort("_id", 1))
    proj = {f: {"$type": f"${f}"} for f in fields}
    types = list(coll.aggregate([{"$sort": {"_id": 1}}, {"$project": proj}]))
    return docs, types


def main() -> int:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[DEMO_DB]
    tag = uuid.uuid4().hex[:8]
    coll_b1_name = f"demo_p23_b1_{tag}"
    coll_fu_name = f"demo_p23_fu_{tag}"

    initial_docs = [
        {"_id": "u1", "full_name": "Alice", "age_str": "28", "legacy": True},
        {"_id": "u2", "full_name": "Bob", "age_str": "35", "legacy": False},
        {"_id": "u3", "full_name": "Carol", "age_str": None},
        {"_id": "u4", "full_name": "Dave"},
    ]

    def make_ops(coll_name: str) -> list[Any]:
        return [
            AddAttrOp(coll_name, "status", DataType.STRING, "$full_name"),
            RenameFeatureOp(coll_name, "full_name", "name"),
            CastAttrOp(coll_name, ("age_str",), DataType.INTEGER),
            DeleteFeatureOp(coll_name, ("legacy",)),
            AddAttrOp(coll_name, "legacy", DataType.INTEGER, 0),
        ]

    def make_schema(coll_name: str) -> LogicalSchema:
        return LogicalSchema.from_dict(
            DEMO_DB,
            {
                coll_name: {
                    "full_name": DataType.STRING,
                    "age_str": DataType.STRING,
                    "legacy": DataType.BOOLEAN,
                }
            },
        )

    try:
        db[coll_b1_name].insert_many([dict(d) for d in initial_docs])
        db[coll_fu_name].insert_many([dict(d) for d in initial_docs])

        ops_b1 = make_ops(coll_b1_name)
        ops_fu = make_ops(coll_fu_name)

        print(f"=== Phase 2.3 Fusion Feasibility Demo ({DEMO_DB}) ===")
        print("\n--- Initial Documents ---")
        for d in initial_docs:
            print(" ", d)

        print("\n--- Original Logical Operation Sequence (5 SCOs) ---")
        for i, op in enumerate(ops_b1):
            print(f"  [{i}] {op}")

        # A. Sequential B1 execution
        res_b1 = SequentialExecutor(db).execute(make_schema(coll_b1_name), ops_b1)
        print("\n--- A. Sequential B1 Update Commands ---")
        for rec in res_b1.records:
            print(
                f"  [{rec.index}] {rec.command_spec.operation_kind} | "
                f"upsert={rec.command_spec.upsert} | "
                f"update={json.dumps(rec.command_spec.update_spec)}"
            )
        print(f"Total B1 update_many operations: {len(res_b1.records)}")

        # B. Experimental Single-Pipeline Fused Execution
        res_fu = ExperimentalFusionExecutor(db).execute(
            ops_fu, initial_schema=make_schema(coll_fu_name)
        )
        print("\n--- B. Experimental Fused Pipeline ---")
        print(json.dumps(res_fu.plan.pipeline_stages, indent=2))
        print(
            f"Logical SCOs: {res_fu.plan.logical_op_count} | "
            f"Pipeline Stages: {res_fu.plan.pipeline_stage_count} | "
            f"MongoDB update_many operations: {res_fu.plan.update_operation_count}"
        )

        # Compare resulting documents and BSON types
        check_fields = ["name", "age_str", "status", "legacy", "full_name"]
        docs_b1, types_b1 = fetch_docs_and_types(db[coll_b1_name], check_fields)
        docs_fu, types_fu = fetch_docs_and_types(db[coll_fu_name], check_fields)

        print("\n--- Resulting Documents (B1) ---")
        for d in docs_b1:
            print(" ", d)

        print("\n--- Resulting Documents (Fused) ---")
        for d in docs_fu:
            print(" ", d)

        print("\n--- Resulting Server BSON $type (Fused) ---")
        for t in types_fu:
            print(" ", t)

        assert docs_b1 == docs_fu
        assert types_b1 == types_fu
        for db_doc, df_doc in zip(docs_b1, docs_fu):
            assert set(db_doc.keys()) == set(df_doc.keys())
            for k in db_doc:
                assert type(db_doc[k]) is type(df_doc[k])

        b1_key_orders = [list(d.keys()) for d in docs_b1]
        fu_key_orders = [list(d.keys()) for d in docs_fu]
        print("\n--- BSON Key Order Note ---")
        print("  Top-level key order identical:", b1_key_orders == fu_key_orders)
        if b1_key_orders != fu_key_orders:
            print(
                "  (Expected MongoDB pipeline diff: fields deleted and re-added within\n"
                "   one pipeline may retain their original slot in existing docs, while\n"
                "   logical field sets, values, and BSON types match identically.)"
            )

        b1_schema = {
            k: f.data_type
            for k, f in res_b1.final_schema.collections[coll_b1_name].fields.items()
        }
        fu_schema = {
            k: f.data_type
            for k, f in res_fu.final_schema.collections[coll_fu_name].fields.items()
        }
        assert b1_schema == fu_schema
        print("\n--- Final Logical Schema Comparison ---")
        print("  B1   :", {k: v.value if v else None for k, v in b1_schema.items()})
        print("  Fused:", {k: v.value if v else None for k, v in fu_schema.items()})
        print("\nVerification: B1 vs FUSED FINAL-STATE EQUIVALENCE PASSED.")
        return 0
    finally:
        db.drop_collection(coll_b1_name)
        db.drop_collection(coll_fu_name)
        print(f"Cleanup: dropped {DEMO_DB}.{coll_b1_name} and {DEMO_DB}.{coll_fu_name}")
        client.close()


if __name__ == "__main__":
    raise SystemExit(main())

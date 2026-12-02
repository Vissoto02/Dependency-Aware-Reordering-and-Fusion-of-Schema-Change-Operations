"""Phase 3.2A standalone demonstration for immutable plans and B2 ordered bulk baseline."""

from __future__ import annotations

import sys
import uuid
from pathlib import Path
from typing import Any

from pymongo import MongoClient, monitoring

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.bson_equivalence import (
    assert_complete_migration_states,
    read_collection_documents,
)
from src.execution_plans import (
    MigrationConfig,
    OrderedBulkExecutor,
    build_execution_plan,
    execute_execution_plan,
)
from src.operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from src.schema import LogicalSchema
from src.types import DataType

MONGO_URI = "mongodb://127.0.0.1:27017"
DEMO_DB = "sco_research_dev"


class _WireListener(monitoring.CommandListener):
    def __init__(self) -> None:
        self.updates: list[dict[str, Any]] = []

    def started(self, event: monitoring.CommandStartedEvent) -> None:
        if event.command_name == "update":
            self.updates.append(dict(event.command))

    def succeeded(self, event: monitoring.CommandSucceededEvent) -> None:
        pass

    def failed(self, event: monitoring.CommandFailedEvent) -> None:
        pass


def main() -> int:
    listener = _WireListener()
    client = MongoClient(MONGO_URI, event_listeners=[listener], serverSelectionTimeoutMS=5000)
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
    expected_schema_spec = {
        "users": {
            "age_s": DataType.INT,
            "status": DataType.STRING,
            "tier": DataType.INT,
            "name": DataType.STRING,
        },
        "orders": {
            "amount_s": DataType.DOUBLE,
            "currency": DataType.STRING,
            "note": DataType.STRING,
        },
    }

    def build_ops(cmap: dict[str, str]) -> list[SchemaChangeOperation]:
        u, o = cmap["users"], cmap["orders"]
        return [
            AddAttrOp(u, "status", DataType.STRING, "$full_name"),
            DeleteFeatureOp(o, ("old_flag",)),
            DeleteFeatureOp(u, ("d1",)),
            AddAttrOp(o, "currency", DataType.STRING, "USD"),
            CastAttrOp(u, ("age_s",), DataType.INT),
            DeleteFeatureOp(u, ("d2",)),
            CastAttrOp(o, ("amount_s",), DataType.DOUBLE),
            RenameFeatureOp(u, "full_name", "name"),
            AddAttrOp(u, "tier", DataType.STRING, "1"),
            RenameFeatureOp(o, "tmp_note", "note"),
            CastAttrOp(u, ("tier",), DataType.INT),
        ]

    active_configs = (
        MigrationConfig.B1,
        MigrationConfig.B2,
        MigrationConfig.C1,
        MigrationConfig.C2,
        MigrationConfig.C3,
        MigrationConfig.P1,
    )

    temp_colls: list[str] = []
    run_id = uuid.uuid4().hex[:8]
    print("=== Phase 3.2A Immutable Plan & B2 Ordered Bulk Demonstration (sco_research_dev) ===")
    print("\nConfig | SCOs | Runs | ClientCalls | UpdEntries | NativeMod | PipeEnt | AggStgPre | AggStgPost | Displaced | Fused")
    print("-" * 109)

    b2_wire_summary: list[tuple[str, bool, int]] = []
    b2_docs: dict[str, list[dict[str, Any]]] = {}
    b2_schema: LogicalSchema | None = None
    b2_cmap: dict[str, str] = {}

    try:
        for cfg in active_configs:
            cmap = {
                "users": f"demo32a_{cfg.value}_{run_id}_users",
                "orders": f"demo32a_{cfg.value}_{run_id}_orders",
            }
            for logical_name, phys_name in cmap.items():
                temp_colls.append(phys_name)
                db[phys_name].drop()
                db[phys_name].insert_many([dict(d) for d in datasets_tpl[logical_name]])

            schema = LogicalSchema.from_dict(
                DEMO_DB, {cmap[k]: v for k, v in schema_spec.items()}
            )
            ops = build_ops(cmap)
            listener.updates.clear()
            plan = build_execution_plan(cfg, ops, schema)
            if cfg == MigrationConfig.B2:
                res = OrderedBulkExecutor(db).execute_plan(
                    plan, expected_initial_schema=schema, expected_operations=ops
                )
                b2_wire_summary = [
                    (
                        "users" if u["update"] == cmap["users"] else "orders",
                        bool(u.get("ordered")),
                        len(u["updates"]),
                    )
                    for u in listener.updates
                ]
                b2_cmap = cmap
                b2_docs = {
                    k: read_collection_documents(db, cmap[k]) for k in ("users", "orders")
                }
                b2_schema = res.final_schema
            else:
                res = execute_execution_plan(db, plan)

            actual = {
                cmap[k]: read_collection_documents(db, cmap[k]) for k in ("users", "orders")
            }
            expected_docs = {
                cmap["users"]: [
                    {"_id": "u1", "age_s": 28, "status": "$full_name", "name": "Alice", "tier": 1},
                    {"_id": "u2", "age_s": None, "status": "$full_name", "name": "Bob", "tier": 1},
                    {"_id": "u3", "status": "$full_name", "age_s": None, "name": "Carol", "tier": 1},
                ],
                cmap["orders"]: [
                    {"_id": "o1", "amount_s": 45.5, "currency": "USD", "note": "ok"},
                    {"_id": "o2", "amount_s": 10.0, "currency": "USD"},
                ],
            }
            expected_schema = LogicalSchema.from_dict(
                DEMO_DB, {cmap[k]: v for k, v in expected_schema_spec.items()}
            )
            assert_complete_migration_states(
                left_docs_by_coll=actual,
                right_docs_by_coll=expected_docs,
                left_schema=res.final_schema,
                right_schema=expected_schema,
                initial_docs_by_coll={cmap[k]: datasets_tpl[k] for k in ("users", "orders")},
                touched_fields_by_coll={
                    cmap["users"]: {"status", "d1", "age_s", "d2", "full_name", "name", "tier"},
                    cmap["orders"]: {"old_flag", "currency", "amount_s", "tmp_note", "note"},
                },
                target_collections=(cmap["users"], cmap["orders"]),
            )
            a = plan.accounting
            print(
                f"{cfg.value:<6} | {a.logical_sco_count:4d} | {a.contiguous_run_count:4d} | "
                f"{a.planned_client_call_count:11d} | {a.planned_update_entry_count:10d} | "
                f"{a.native_modifier_entry_count:9d} | {a.pipeline_update_entry_count:7d} | "
                f"{a.aggregation_stages_before_consolidation:9d} | {a.aggregation_stage_count:10d} | "
                f"{a.displaced_occurrence_count:9d} | {a.fused_operation_count:5d}"
            )

        print(f"\nB2 Monitored Wire Calls ({len(b2_wire_summary)}): {b2_wire_summary}")
        assert b2_schema is not None and b2_docs and b2_cmap
        print("Verification: ALL ACTIVE CONFIGS (B1, B2, C1, C2, C3, P1) COMPLETE-BSON EQUIVALENT.")
    finally:
        for coll_name in temp_colls:
            db.drop_collection(coll_name)
        print(f"Cleanup: dropped {len(temp_colls)} temporary collections.")
        client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

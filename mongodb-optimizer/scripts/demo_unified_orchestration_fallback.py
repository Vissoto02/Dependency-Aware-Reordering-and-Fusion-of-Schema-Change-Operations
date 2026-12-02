"""Reproducible Phase 3.2C demonstration: unified 7-config orchestration & verified C2 fallback."""

from __future__ import annotations

import sys
import uuid
from pathlib import Path
from typing import Any

from bson import BSON
from pymongo import MongoClient, monitoring

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.bson_equivalence import (  # noqa: E402
    assert_complete_migration_states,
    read_collection_documents,
)
from src.execution_plans import (  # noqa: E402
    ExecutionPlanExecutor,
    MigrationConfig,
    P1Representation,
    PlanExecutionError,
    build_execution_plan,
    execute_migration,
)
from src.operations import (  # noqa: E402
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from src.schema import LogicalSchema, LogicalSchemaValidator, SchemaValidationError  # noqa: E402
from src.types import DataType  # noqa: E402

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


def main() -> None:
    listener = _WireListener()
    client = MongoClient(MONGO_URI, event_listeners=[listener], serverSelectionTimeoutMS=5000)
    db = client[DEMO_DB]
    run_id = uuid.uuid4().hex[:8]
    created_colls: list[str] = []

    datasets_tpl = {
        "users": [
            {"_id": "u1", "full_name": "Alice", "age_s": "28", "d1": 1, "d2": 2},
            {"_id": "u2", "full_name": "Bob", "age_s": None, "d1": 3},
            {"_id": "u3", "name": "Carol", "d2": 4},
        ],
        "orders": [
            {"_id": "o1", "old_flag": True, "amount_s": "45.5", "tmp_note": "ok"},
            {"_id": "o2", "old_flag": False, "amount_s": "10"},
        ],
    }
    schema_spec = {
        "users": {
            "full_name": DataType.STRING,
            "age_s": DataType.STRING,
            "d1": DataType.INT,
            "d2": DataType.INT,
        },
        "orders": {
            "old_flag": DataType.BOOL,
            "amount_s": DataType.STRING,
            "tmp_note": DataType.STRING,
        },
    }
    expected_schema_spec = {
        "users": {
            "status": DataType.STRING,
            "age_s": DataType.INT,
            "name": DataType.STRING,
            "tier": DataType.INT,
        },
        "orders": {
            "currency": DataType.STRING,
            "amount_s": DataType.DOUBLE,
            "note": DataType.STRING,
        },
    }

    def _ops(cmap: dict[str, str]) -> list[SchemaChangeOperation]:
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

    def _expected_docs(cmap: dict[str, str]) -> dict[str, list[dict[str, Any]]]:
        return {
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

    def _seed(tag: str) -> tuple[dict[str, str], LogicalSchema, list[SchemaChangeOperation]]:
        cmap = {
            "users": f"demo32c_{tag}_{run_id}_users",
            "orders": f"demo32c_{tag}_{run_id}_orders",
        }
        for lname, pname in cmap.items():
            created_colls.append(pname)
            db[pname].drop()
            db[pname].insert_many([dict(d) for d in datasets_tpl[lname]])
        sch = LogicalSchema.from_dict(DEMO_DB, {cmap[k]: v for k, v in schema_spec.items()})
        return cmap, sch, _ops(cmap)

    print("=== Phase 3.2C Unified 7-Config Orchestration & Verified Pre-Write Fallback ===")
    print("\n1. Unified Execution Across B1..P1 (Including Both P1 Representations)")
    print("Label          | Req -> Act | ReqRep       | ActRep       | Fallback | Calls | Entries | AggStg | Displaced")
    print("-" * 107)

    variants: list[tuple[str, MigrationConfig, P1Representation | None]] = [
        ("B1", MigrationConfig.B1, None),
        ("B2", MigrationConfig.B2, None),
        ("C1", MigrationConfig.C1, None),
        ("C2", MigrationConfig.C2, None),
        ("C3", MigrationConfig.C3, None),
        ("C4", MigrationConfig.C4, None),
        ("P1_dag", MigrationConfig.P1, P1Representation.EXPLICIT_DAG),
        ("P1_prefix", MigrationConfig.P1, P1Representation.PREFIX_READY),
    ]

    executor = ExecutionPlanExecutor(db)
    c2_reference_wire: list[tuple[str, list[dict[str, Any]]]] = []
    c2_reference_docs: dict[str, list[dict[str, Any]]] = {}
    c2_reference_cmap: dict[str, str] = {}

    try:
        for label, cfg, p1_rep in variants:
            cmap, schema, ops = _seed(label)
            listener.updates.clear()
            res = executor.execute(cfg, ops, schema, p1_representation=p1_rep)
            actual = {cmap[k]: read_collection_documents(db, cmap[k]) for k in ("users", "orders")}
            rep = assert_complete_migration_states(
                left_docs_by_coll=actual,
                right_docs_by_coll=_expected_docs(cmap),
                left_schema=res.final_schema,
                right_schema=LogicalSchema.from_dict(
                    DEMO_DB, {cmap[k]: v for k, v in expected_schema_spec.items()}
                ),
                initial_docs_by_coll={cmap[k]: datasets_tpl[k] for k in ("users", "orders")},
                touched_fields_by_coll={
                    cmap["users"]: {"status", "d1", "age_s", "d2", "full_name", "name", "tier"},
                    cmap["orders"]: {"old_flag", "currency", "amount_s", "tmp_note", "note"},
                },
                target_collections=(cmap["users"], cmap["orders"]),
            )
            assert rep.complete_migration_verified
            if cfg == MigrationConfig.C2:
                c2_reference_cmap = cmap
                c2_reference_docs = {
                    k: read_collection_documents(db, cmap[k]) for k in ("users", "orders")
                }
                c2_reference_wire = [
                    ("users" if u["update"] == cmap["users"] else "orders", u["updates"])
                    for u in listener.updates
                ]

            a = res.accounting
            print(
                f"{label:<14} | {res.requested_config.value:<3} -> {res.actual_config.value:<3} | "
                f"{str(res.requested_scheduler_representation):<12} | {str(res.scheduler_representation):<12} | "
                f"{str(res.fallback_used):<8} | {a.planned_client_call_count:5d} | "
                f"{a.planned_update_entry_count:7d} | {a.aggregation_stage_count:6d} | "
                f"{a.displaced_occurrence_count:9d}"
            )

        print("\n2. Injected Post-Reorder Schema Rejection -> Verified Pre-Write C2 Fallback")
        print("Requested      | ReqRep       | Actual | ActRep | Fallback | C2WireEq | Indices")
        print("-" * 89)
        for label, cfg, p1_rep in (
            ("C4", MigrationConfig.C4, None),
            ("P1_dag", MigrationConfig.P1, P1Representation.EXPLICIT_DAG),
            ("P1_prefix", MigrationConfig.P1, P1Representation.PREFIX_READY),
        ):
            cmap, schema, ops = _seed(f"fb_{label}")
            direct_c2 = build_execution_plan(MigrationConfig.C2, ops, schema)
            c2_idxs = list(direct_c2.actual_emitted_occurrence_indices)

            class InjectedReorderRejectionValidator(LogicalSchemaValidator):
                def validate_and_apply_sequence(self, initial_schema, operations):
                    idxs = [o.original_index for o in operations if hasattr(o, "original_index")]
                    if idxs not in (list(range(len(operations))), c2_idxs):
                        raise SchemaValidationError(f"Injected post-reorder rejection ({label})")
                    return super().validate_and_apply_sequence(initial_schema, operations)

            listener.updates.clear()
            fb_res = execute_migration(
                db,
                cfg,
                ops,
                schema,
                validator=InjectedReorderRejectionValidator(),
                p1_representation=p1_rep,
                verify_policy_schedule=True,
            )
            fb_wire = [
                ("users" if u["update"] == cmap["users"] else "orders", u["updates"])
                for u in listener.updates
            ]
            wire_eq = BSON.encode({"w": fb_wire}) == BSON.encode({"w": c2_reference_wire})
            assert wire_eq
            fb_actual = {cmap[k]: read_collection_documents(db, cmap[k]) for k in ("users", "orders")}
            assert c2_reference_cmap
            assert_complete_migration_states(
                left_docs_by_coll=fb_actual,
                right_docs_by_coll={
                    cmap[k]: c2_reference_docs[k] for k in ("users", "orders")
                },
                left_schema=fb_res.final_schema,
                right_schema=LogicalSchema.from_dict(
                    DEMO_DB, {cmap[k]: v for k, v in expected_schema_spec.items()}
                ),
                initial_docs_by_coll={cmap[k]: datasets_tpl[k] for k in ("users", "orders")},
                touched_fields_by_coll={
                    cmap["users"]: {"status", "d1", "age_s", "d2", "full_name", "name", "tier"},
                    cmap["orders"]: {"old_flag", "currency", "amount_s", "tmp_note", "note"},
                },
                target_collections=(cmap["users"], cmap["orders"]),
            )
            print(
                f"{fb_res.requested_config.value:<14} | {str(fb_res.requested_scheduler_representation):<12} | "
                f"{fb_res.actual_config.value:<6} | {str(fb_res.scheduler_representation):<6} | "
                f"{str(fb_res.fallback_used):<8} | {str(wire_eq):<8} | {fb_res.actual_emitted_occurrence_indices}"
            )

        # 3. Post-write failure aborts without cascading fallback
        fail_colls = [f"demo32c_fail0_{run_id}", f"demo32c_fail1_{run_id}"]
        created_colls.extend(fail_colls)
        db[fail_colls[0]].drop()
        db[fail_colls[1]].drop()
        db[fail_colls[0]].insert_one({"_id": 1, "x": "12"})
        db[fail_colls[1]].insert_one({"_id": 2, "bad": "oops"})
        f_schema = LogicalSchema.from_dict(
            DEMO_DB, {fail_colls[0]: {"x": DataType.STRING}, fail_colls[1]: {"bad": DataType.STRING}}
        )
        f_ops: list[SchemaChangeOperation] = [
            CastAttrOp(fail_colls[0], ("x",), DataType.INT),
            CastAttrOp(fail_colls[1], ("bad",), DataType.INT),
        ]
        listener.updates.clear()
        try:
            execute_migration(db, MigrationConfig.P1, f_ops, f_schema)
            raise AssertionError("Expected PlanExecutionError on invalid cast")
        except PlanExecutionError as err:
            assert err.rolled_back is False
            assert err.failed_call_index == 1
            assert len(err.completed_call_results) == 1
            assert len(listener.updates) == 2
            print(
                f"\n3. Post-Write Failure Isolation: aborted cleanly at call[{err.failed_call_index}], "
                f"rolled_back={err.rolled_back}, wire_updates={len(listener.updates)} (no retry/fallback)."
            )

        print("Verification: ALL PHASE 3.2C UNIFIED & FALLBACK CHECKS PASSED.")
    finally:
        for pname in created_colls:
            db.drop_collection(pname)
        client.close()
        print(f"Cleanup: dropped {len(created_colls)} temporary collections.")


if __name__ == "__main__":
    main()

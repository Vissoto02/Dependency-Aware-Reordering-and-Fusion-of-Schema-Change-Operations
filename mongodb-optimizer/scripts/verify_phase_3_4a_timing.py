"""Phase 3.4A Clean Single-Build Timing & Direct-Dispatch Smoke Verification Runner.

Measures small smoke-test fixtures across all seven active configurations
(`B1..P1`, plus independent `P1(explicit_dag)` vs `P1(prefix_ready)` planner
builds executing the equivalent `P1` plan once on the database) alongside failure
and fault-injected fallback boundaries.

This outputs instrumentation verification evidence ONLY — NOT formal benchmark
results, runtime speedup conclusions, full 13-metric telemetry, or workload
generation (all deferred cleanly to Phase 3.4B / Phase 4).
"""

from __future__ import annotations

from contextlib import ExitStack
import json
from pathlib import Path
import platform
import sys
from typing import Any
from unittest.mock import patch
import uuid

from bson import Int64
import pymongo
from pymongo import MongoClient, monitoring

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src import (  # noqa: E402
    AddAttrOp,
    CastAttrOp,
    DataType,
    DeleteFeatureOp,
    LogicalSchema,
    LogicalSchemaValidator,
    MigrationConfig,
    P1Representation,
    RenameFeatureOp,
    SchemaChangeOperation,
    SchemaValidationError,
    assert_complete_migration_states,
    assert_p1_representations_equivalent,
    execute_accepted_plan_measured,
    measure_plan_build,
    read_collection_documents,
    run_measured_migration,
)
from src import dependency as dep_mod  # noqa: E402
from src import execution_plans as ep  # noqa: E402
from src import fusion_feasibility as fu_mod  # noqa: E402
from src import generator as gen_mod  # noqa: E402
from src import grouping as grp_mod  # noqa: E402
from src import policy_check as pol_mod  # noqa: E402
from src import scheduler as sch_mod  # noqa: E402
from src import stage_consolidation as sc_mod  # noqa: E402
from src import types as types_mod  # noqa: E402
from tests.phase3_3_correctness_suite import compute_independent_expected_state  # noqa: E402

MONGO_URI = "mongodb://127.0.0.1:27017"
DB_NAME = "sco_research_dev"
SMOKE_JSON_PATH = ROOT / "results" / "phase_3_4a_smoke_measurements.json"


class _SmokeListener(monitoring.CommandListener):
    def __init__(self, db_name: str) -> None:
        self.db_name = db_name
        self.events: list[tuple[str, dict[str, Any]]] = []

    def started(self, event: monitoring.CommandStartedEvent) -> None:
        if event.database_name == self.db_name:
            self.events.append((event.command_name, dict(event.command)))

    def succeeded(self, event: monitoring.CommandSucceededEvent) -> None:
        return None

    def failed(self, event: monitoring.CommandFailedEvent) -> None:
        return None

    def clear(self) -> None:
        self.events.clear()


def _no_replanning_stack() -> ExitStack:
    stack = ExitStack()
    targets = (
        (LogicalSchemaValidator, "validate_and_snapshot_sequence"),
        (LogicalSchemaValidator, "validate_and_apply_sequence"),
        (types_mod, "resolve_add_default"),
        (grp_mod, "stable_group_by_collection"),
        (ep, "stable_group_by_collection"),
        (sch_mod, "schedule_c4_rolling_barrier"),
        (ep, "schedule_c4_rolling_barrier"),
        (sch_mod, "schedule_operations"),
        (ep, "schedule_operations"),
        (sch_mod, "schedule_operations_prefix_ready"),
        (ep, "schedule_operations_prefix_ready"),
        (dep_mod, "build_dependency_graph"),
        (sch_mod, "build_dependency_graph"),
        (ep, "build_dependency_graph"),
        (pol_mod, "verify_candidate_policy_independently"),
        (ep, "verify_candidate_policy_independently"),
        (gen_mod, "generate_mongodb_operation"),
        (ep, "generate_mongodb_operation"),
        (fu_mod, "build_fused_pipeline"),
        (ep, "build_fused_pipeline"),
        (sc_mod, "consolidate_pipeline_stages"),
        (ep, "consolidate_pipeline_stages"),
        (ep, "_derive_calls_and_accounting"),
        (ep, "build_execution_plan"),
    )
    for mod_or_cls, attr in targets:
        stack.enter_context(
            patch.object(mod_or_cls, attr, side_effect=AssertionError(f"Replanning forbidden: {attr}"))
        )
    return stack


def _reset_collections(
    db: Any, mapping: dict[str, str], docs_by_coll: dict[str, list[dict[str, Any]]]
) -> None:
    for lc, docs in docs_by_coll.items():
        pname = mapping[lc]
        db[pname].drop()
        if docs:
            db[pname].insert_many([dict(d) for d in docs])
        else:
            db.create_collection(pname)


def _record_dict(label: str, m: Any, *, note: str = "") -> dict[str, Any]:
    acc = m.accounting
    return {
        "label": label,
        "status": m.status,
        "failure_phase": m.failure_phase,
        "error_type": m.error_type,
        "requested_config": m.requested_config.value,
        "actual_config": m.actual_config.value if m.actual_config else None,
        "requested_scheduler_representation": m.requested_scheduler_representation,
        "actual_scheduler_representation": m.scheduler_representation,
        "fallback_used": m.fallback_used,
        "fallback_reason": m.fallback_reason,
        "planning_time_ms": round(m.planning_time_ms, 4) if m.planning_time_ms is not None else None,
        "preflight_read_time_ms": round(m.preflight_read_time_ms, 4) if m.preflight_read_time_ms is not None else None,
        "execution_time_ms": round(m.execution_time_ms, 4) if m.execution_time_ms is not None else None,
        "end_to_end_time_ms": round(m.end_to_end_time_ms, 4) if m.end_to_end_time_ms is not None else None,
        "failed_phase_elapsed_ms": round(m.failed_phase_elapsed_ms, 4) if m.failed_phase_elapsed_ms is not None else None,
        "preflight_checked_collections": list(m.preflight_checked_collections),
        "write_concern_acknowledged": m.write_concern_acknowledged,
        "write_concern_document": dict(m.write_concern_document),
        "planned_client_call_count": acc.planned_client_call_count if acc else None,
        "actual_client_api_call_count": m.actual_client_api_call_count,
        "aggregation_stage_count": acc.aggregation_stage_count if acc else None,
        "dag_node_count": acc.dag_node_count if acc else None,
        "dag_edge_count": acc.dag_edge_count if acc else None,
        "note": note,
    }


def main() -> int:
    run_tag = uuid.uuid4().hex[:8]
    listener = _SmokeListener(DB_NAME)
    client: MongoClient[dict[str, Any]] = MongoClient(
        MONGO_URI, serverSelectionTimeoutMS=5000, event_listeners=[listener]
    )
    created: list[str] = []
    smoke_records: list[dict[str, Any]] = []

    try:
        client.admin.command("ping")
        db = client[DB_NAME]
        mongo_ver = str(db.command("buildInfo").get("version", "unknown"))
        pre_colls = sorted(c for c in db.list_collection_names() if not c.startswith("p34a_"))

        init_docs = {
            "C1": [
                {"_id": 1, "num": "12", "old": 1, "src": "x", "keep": {"nz": -0.0, "i64": Int64(2**40)}},
                {"_id": 2, "num": None, "src": None, "keep": {"nz": -0.0, "i64": Int64(2**40)}},
            ],
            "C2": [{"_id": 1, "rate": "4.5", "drop": True}],
        }
        cmap = {k: f"p34a_smoke_{run_tag}_{k}" for k in init_docs}
        created.extend(cmap.values())
        c1, c2 = cmap["C1"], cmap["C2"]
        schema = LogicalSchema.from_dict(
            DB_NAME,
            {
                c1: {"num": DataType.STRING, "old": DataType.INT, "src": DataType.STRING},
                c2: {"rate": DataType.STRING, "drop": DataType.BOOL},
            },
        )
        ops: list[SchemaChangeOperation] = [
            AddAttrOp(c1, "tag", DataType.STRING, "v1"),
            DeleteFeatureOp(c2, "drop"),
            DeleteFeatureOp(c1, "old"),
            CastAttrOp(c1, ("num",), DataType.INT),
            CastAttrOp(c2, ("rate",), DataType.DOUBLE),
            RenameFeatureOp(c1, "src", "dst"),
            AddAttrOp(c2, "ready", DataType.BOOL, True),
        ]
        phys_init = {c1: init_docs["C1"], c2: init_docs["C2"]}
        indep = compute_independent_expected_state(DB_NAME, ops, schema, phys_init)

        # Outside timed runs: confirm explicit_dag vs prefix_ready P1 equivalence once
        eq_report = assert_p1_representations_equivalent(ops, schema)
        assert eq_report.equivalent is True

        # Measure P1(explicit_dag) planner build separately (single DAG) & P1(prefix_ready) planner (0 DAGs);
        # execute equivalent P1 database plan ONCE cleanly.
        p1_dag_built = measure_plan_build(
            MigrationConfig.P1, ops, schema, p1_representation=P1Representation.EXPLICIT_DAG
        )
        with (
            patch.object(ep, "build_dependency_graph", side_effect=AssertionError("No DAG")),
            patch.object(sch_mod, "build_dependency_graph", side_effect=AssertionError("No DAG")),
        ):
            p1_pref_built = measure_plan_build(
                MigrationConfig.P1, ops, schema, p1_representation=P1Representation.PREFIX_READY
            )
        assert p1_dag_built.plan.client_calls == p1_pref_built.plan.client_calls
        assert p1_dag_built.accounting.dag_node_count == len(ops)
        assert p1_pref_built.accounting.dag_node_count == 0

        configs: tuple[tuple[str, MigrationConfig, P1Representation | None], ...] = (
            ("B1", MigrationConfig.B1, None),
            ("B2", MigrationConfig.B2, None),
            ("C1", MigrationConfig.C1, None),
            ("C2", MigrationConfig.C2, None),
            ("C3", MigrationConfig.C3, None),
            ("C4", MigrationConfig.C4, None),
            ("P1(prefix_ready_exec)", MigrationConfig.P1, P1Representation.PREFIX_READY),
        )

        for label, cfg, rep in configs:
            if rep == P1Representation.PREFIX_READY:
                built = p1_pref_built
            else:
                with (
                    patch.object(ep, "build_dependency_graph", side_effect=AssertionError("No DAG")),
                    patch.object(sch_mod, "build_dependency_graph", side_effect=AssertionError("No DAG")),
                ):
                    built = measure_plan_build(cfg, ops, schema, p1_representation=rep)

            _reset_collections(db, cmap, init_docs)
            listener.clear()
            with _no_replanning_stack():
                m = execute_accepted_plan_measured(
                    db,
                    built,
                    expected_initial_schema=schema,
                    expected_operations=ops,
                    expected_config=cfg,
                    expected_p1_representation=rep,
                )
            assert m.applied is True
            assert m.end_to_end_time_ms == (
                m.planning_time_ms + m.preflight_read_time_ms + m.execution_time_ms  # type: ignore[operator]
            )
            actual = {c1: read_collection_documents(db, c1), c2: read_collection_documents(db, c2)}
            assert_complete_migration_states(
                left_docs_by_coll=actual,
                right_docs_by_coll=indep.final_docs_by_coll,
                left_schema=built.plan.final_schema,
                right_schema=indep.final_schema,
                initial_docs_by_coll=phys_init,
                touched_fields_by_coll=indep.touched_fields_by_coll,
                target_collections=(c1, c2),
            )
            smoke_records.append(
                _record_dict(
                    label,
                    m,
                    note="instrumentation smoke run only; no_replanning=verified; oracle_verified=True",
                )
            )

        # Standalone P1(explicit_dag) planner timing check (DB plan already executed once via agreed P1 policy)
        smoke_records.append(
            {
                "label": "P1(explicit_dag_planner_only)",
                "status": "planned_equivalent_not_re_executed",
                "failure_phase": None,
                "error_type": None,
                "requested_config": "P1",
                "actual_config": "P1",
                "requested_scheduler_representation": "explicit_dag",
                "actual_scheduler_representation": "explicit_dag",
                "fallback_used": False,
                "fallback_reason": None,
                "planning_time_ms": round(p1_dag_built.planning_time_ms, 4),
                "preflight_read_time_ms": None,
                "execution_time_ms": None,
                "end_to_end_time_ms": None,
                "dag_node_count": p1_dag_built.accounting.dag_node_count,
                "dag_edge_count": p1_dag_built.accounting.dag_edge_count,
                "note": "planner-only build timing (1 DAG built; agreed P1 plan executed once above)",
            }
        )

        # Boundary checks: empty collection preflight failure, runtime cast failure, and fault-injected C2 fallback
        _reset_collections(db, cmap, init_docs)
        db[c2].delete_many({})
        pre_fail = execute_accepted_plan_measured(db, p1_pref_built, raise_on_error=False)
        assert pre_fail.status == "failed_preflight"
        assert pre_fail.preflight_read_time_ms is None
        assert pre_fail.execution_time_ms is None
        smoke_records.append(_record_dict("Smoke_EmptyCollection_PreflightFail", pre_fail))

        bad_coll = f"p34a_bad_{run_tag}"
        created.append(bad_coll)
        db[bad_coll].insert_one({"_id": 1, "bad": "not_an_int"})
        bad_schema = LogicalSchema.from_dict(DB_NAME, {bad_coll: {"bad": DataType.STRING}})
        rt_fail = run_measured_migration(
            db,
            MigrationConfig.P1,
            [CastAttrOp(bad_coll, ("bad",), DataType.INT)],
            bad_schema,
            p1_representation=P1Representation.EXPLICIT_DAG,
            raise_on_error=False,
        )
        assert rt_fail.status == "failed_execution"
        assert rt_fail.planning_time_ms is not None
        assert rt_fail.preflight_read_time_ms is not None
        assert rt_fail.execution_time_ms is None
        smoke_records.append(_record_dict("Smoke_RuntimeCast_Fail", rt_fail))

        c2_ref = measure_plan_build(MigrationConfig.C2, ops, schema)
        c2_idxs = list(c2_ref.plan.actual_emitted_occurrence_indices)

        class _FaultInjected(LogicalSchemaValidator):
            def validate_and_apply_sequence(self, initial_schema: Any, seq_ops: Any) -> Any:
                idxs = [o.original_index for o in seq_ops if hasattr(o, "original_index")]
                if idxs not in (list(range(len(seq_ops))), c2_idxs):
                    raise SchemaValidationError("Smoke fault-injected post-reorder rejection")
                return super().validate_and_apply_sequence(initial_schema, seq_ops)

        _reset_collections(db, cmap, init_docs)
        fb_m = run_measured_migration(
            db,
            MigrationConfig.C4,
            ops,
            schema,
            validator=_FaultInjected(),
        )
        assert fb_m.applied is True and fb_m.fallback_used is True and fb_m.actual_config == MigrationConfig.C2
        smoke_records.append(
            _record_dict(
                "Smoke_FaultInjected_C4_Fallback_To_C2",
                fb_m,
                note="fault_injected=True boundary check; excluded from optimizer performance attribution",
            )
        )

    finally:
        for cname in created:
            db.drop_collection(cname)
        post_colls = sorted(client[DB_NAME].list_collection_names())
        client.close()

    stray = [c for c in post_colls if c.startswith("p34a_")]
    payload = {
        "phase": "3.4A",
        "purpose": "Instrumentation smoke verification ONLY (non-benchmarking; zero speed conclusions)",
        "environment": {
            "python_version": platform.python_version(),
            "pymongo_version": pymongo.__version__,
            "mongodb_version": mongo_ver,
            "database": DB_NAME,
        },
        "cleanup": {
            "pre_existing_collections": pre_colls,
            "post_collections": post_colls,
            "stray_p34a_collections": stray,
        },
        "smoke_records": smoke_records,
    }
    SMOKE_JSON_PATH.parent.mkdir(parents=True, exist_ok=True)
    SMOKE_JSON_PATH.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    print("=" * 82)
    print("PHASE 3.4A CLEAN SINGLE-BUILD TIMING & DIRECT-DISPATCH SMOKE VERIFICATION")
    print("=" * 82)
    print("NOTE: Smoke measurements verify instrumentation boundaries ONLY (NOT benchmarks).")
    print(f"Environment: Python {platform.python_version()} | PyMongo {pymongo.__version__} | MongoDB {mongo_ver}")
    print("-" * 82)
    print(f"{'Label':<36} {'Status':<16} {'Plan(ms)':>9} {'Pre(ms)':>8} {'Exec(ms)':>9} {'E2E(ms)':>9}")
    for rec in smoke_records:
        def _fmt(v: Any) -> str:
            return "None" if v is None else f"{v:.4f}"
        print(
            f"{rec['label']:<36} {rec['status']:<16} "
            f"{_fmt(rec['planning_time_ms']):>9} {_fmt(rec['preflight_read_time_ms']):>8} "
            f"{_fmt(rec['execution_time_ms']):>9} {_fmt(rec['end_to_end_time_ms']):>9}"
        )
    print("-" * 82)
    print(f"Cleanup: stray_p34a={stray}, collections={post_colls}")
    print(f"Smoke JSON saved to: {SMOKE_JSON_PATH}")
    if stray:
        print("STATUS: CLEANUP FAILED", file=sys.stderr)
        return 1
    print("STATUS: PHASE 3.4A INSTRUMENTATION SMOKE VERIFICATION PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

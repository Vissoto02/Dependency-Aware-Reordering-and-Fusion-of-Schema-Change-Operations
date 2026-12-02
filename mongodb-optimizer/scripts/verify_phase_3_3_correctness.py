"""Phase 3.3 Comprehensive Correctness Verification Runner across B1..P1.

Executes all deterministic matrix workloads (D01-D26), seeded generated
workloads (S01-S20), and negative/boundary checks (N01-N12) against live
MongoDB 8.0.38 (`sco_research_dev`), writing structured JSON evidence to
`results/phase_3_3_correctness_results.json` and a human-readable summary to
stdout.

This script performs correctness verification ONLY — it emits no performance,
latency, throughput, or formal benchmarking claims (reserved for Phase 3.4).
"""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict
import json
from pathlib import Path
import platform
import sys
from typing import Any
import uuid

import pymongo
from pymongo import MongoClient

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tests.phase3_3_correctness_suite import (  # noqa: E402
    ALL_A1_TAGS,
    ALL_A2_TAGS,
    ConfigExecutionRecord,
    WriteTraceListener,
    build_deterministic_workloads,
    build_seeded_workloads,
    run_negative_and_boundary_suite,
    verify_workload_across_seven_configs,
)

MONGO_URI = "mongodb://127.0.0.1:27017"
DB_NAME = "sco_research_dev"
OUTPUT_JSON_PATH = ROOT / "results" / "phase_3_3_correctness_results.json"

REPORT_BUCKETS: tuple[str, ...] = (
    "independent_expected_state_verified",
    "differential_only",
    "expected_invalid_input_rejections",
    "runtime_and_server_limit_boundaries",
    "unexpected_failures",
)


def main() -> int:
    run_tag = uuid.uuid4().hex[:8]
    listener = WriteTraceListener(DB_NAME)
    client: MongoClient[dict[str, Any]] = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000,
        event_listeners=[listener],
    )
    try:
        client.admin.command("ping")
        db = client[DB_NAME]
        build_info = db.command("buildInfo")
        mongo_version = str(build_info.get("version", "unknown"))
        pre_existing_collections = sorted(
            c for c in db.list_collection_names() if not c.startswith("p33_")
        )

        deterministic = build_deterministic_workloads()
        seeded = build_seeded_workloads()
        all_records: list[ConfigExecutionRecord] = []

        for w in deterministic:
            all_records.extend(verify_workload_across_seven_configs(db, w, run_tag=run_tag))

        for w in seeded:
            all_records.extend(verify_workload_across_seven_configs(db, w, run_tag=run_tag))

        all_records.extend(run_negative_and_boundary_suite(db, listener, run_tag=run_tag))

        post_collections = sorted(db.list_collection_names())
        stray_p33 = [c for c in post_collections if c.startswith("p33_")]
        preserved_non_test = all(c in post_collections for c in pre_existing_collections)

        bucket_counts = Counter(r.classification for r in all_records)
        category_counts = Counter(r.category for r in all_records)
        config_counts = Counter(r.requested_config for r in all_records)

        # Structural stats on successful runs across B1..P1 (non-timing)
        success_records = [
            r for r in all_records if r.classification == "independent_expected_state_verified"
        ]
        by_cfg_structure: dict[str, dict[str, int]] = {}
        for r in success_records:
            agg = by_cfg_structure.setdefault(
                r.requested_config,
                {
                    "executions": 0,
                    "independent_verified": 0,
                    "b1_verified": 0,
                    "total_logical_scos": 0,
                    "total_client_calls": 0,
                    "total_update_entries": 0,
                    "total_aggregation_stages": 0,
                    "total_stages_eliminated": 0,
                },
            )
            agg["executions"] += 1
            agg["independent_verified"] += int(r.independent_complete_verified)
            agg["b1_verified"] += int(r.b1_complete_verified)
            agg["total_logical_scos"] += r.logical_sco_count
            agg["total_client_calls"] += r.planned_client_call_count or 0
            agg["total_update_entries"] += r.planned_update_entry_count or 0
            agg["total_aggregation_stages"] += r.aggregation_stage_count or 0
            agg["total_stages_eliminated"] += r.aggregation_stages_eliminated or 0

        fault_injected_records = [r for r in all_records if r.fault_injected]
        unexpected_records = [r for r in all_records if r.classification == "unexpected_failures"]
        p1_eq_checked = [r for r in success_records if r.requested_config == "P1"]

        payload: dict[str, Any] = {
            "phase": "3.3",
            "title": "Comprehensive Correctness Verification (Non-Benchmarking)",
            "environment": {
                "python_version": platform.python_version(),
                "pymongo_version": pymongo.__version__,
                "mongodb_version": mongo_version,
                "database": DB_NAME,
            },
            "coverage": {
                "deterministic_workload_count": len(deterministic),
                "seeded_workload_count": len(seeded),
                "a1_tags_covered": list(ALL_A1_TAGS),
                "a2_tags_covered": list(ALL_A2_TAGS),
                "p1_eight_level_equivalence_verified_workloads": sum(
                    1 for r in p1_eq_checked if r.p1_equivalence_verified is True
                ),
                "p1_eight_level_equivalence_total_workloads": len(p1_eq_checked),
            },
            "summary": {
                "total_recorded_executions": len(all_records),
                "counts_by_bucket": {b: bucket_counts.get(b, 0) for b in REPORT_BUCKETS},
                "counts_by_category": dict(sorted(category_counts.items())),
                "counts_by_requested_config": dict(sorted(config_counts.items())),
                "fault_injected_fallback_count": len(fault_injected_records),
                "unexpected_failure_count": len(unexpected_records),
                "structural_totals_by_config": by_cfg_structure,
            },
            "cleanup_verification": {
                "pre_existing_collections": pre_existing_collections,
                "post_collections": post_collections,
                "stray_p33_collections": stray_p33,
                "pre_existing_preserved": preserved_non_test,
            },
            "records_by_bucket": {
                b: [asdict(r) for r in all_records if r.classification == b]
                for b in REPORT_BUCKETS
            },
        }

        OUTPUT_JSON_PATH.parent.mkdir(parents=True, exist_ok=True)
        OUTPUT_JSON_PATH.write_text(json.dumps(payload, indent=2), encoding="utf-8")

        # Concise readable summary (written to stdout for tee archival)
        print("=" * 78)
        print("PHASE 3.3 COMPREHENSIVE CORRECTNESS VERIFICATION SUMMARY")
        print("=" * 78)
        print(
            f"Environment: Python {platform.python_version()} | "
            f"PyMongo {pymongo.__version__} | MongoDB {mongo_version} | DB={DB_NAME}"
        )
        print(
            f"Workloads: {len(deterministic)} deterministic (D01-D26) + "
            f"{len(seeded)} seeded (S01-S20, seeds 3301-3320) + negative/boundary suite (N01-N12)"
        )
        print(
            f"P1 8-level representation equivalence (explicit_dag == prefix_ready): "
            f"{payload['coverage']['p1_eight_level_equivalence_verified_workloads']}/"
            f"{payload['coverage']['p1_eight_level_equivalence_total_workloads']} passed"
        )
        print("-" * 78)
        print("SEPARATED RESULT BUCKETS:")
        for b in REPORT_BUCKETS:
            print(f"  - {b}: {bucket_counts.get(b, 0)}")
        print(
            f"  (Note: fault_injected cases in runtime_and_server_limit_boundaries = "
            f"{len(fault_injected_records)})"
        )
        print("-" * 78)
        print("STRUCTURAL VERIFICATION TOTALS ACROSS ALL 46 SUCCESSFUL WORKLOADS (BY CONFIG):")
        print(
            f"{'Config':<8} {'Runs':>5} {'IndepOK':>8} {'B1_OK':>6} "
            f"{'Calls':>7} {'Entries':>8} {'Stages':>8} {'Elim':>7}"
        )
        for cfg_name in ("B1", "B2", "C1", "C2", "C3", "C4", "P1"):
            row = by_cfg_structure.get(cfg_name, {})
            print(
                f"{cfg_name:<8} "
                f"{row.get('executions', 0):>5} "
                f"{row.get('independent_verified', 0):>8} "
                f"{row.get('b1_verified', 0):>6} "
                f"{row.get('total_client_calls', 0):>7} "
                f"{row.get('total_update_entries', 0):>8} "
                f"{row.get('total_aggregation_stages', 0):>8} "
                f"{row.get('total_stages_eliminated', 0):>7}"
            )
        print("-" * 78)
        print(
            f"Cleanup verification: stray_p33={stray_p33}, "
            f"pre_existing_preserved={preserved_non_test}, collections={post_collections}"
        )
        print(f"JSON results written to: {OUTPUT_JSON_PATH}")

        if unexpected_records or stray_p33 or not preserved_non_test:
            print("STATUS: VERIFICATION FAILED", file=sys.stderr)
            return 1
        print("STATUS: ALL PHASE 3.3 CORRECTNESS CHECKS PASSED")
        return 0
    finally:
        client.close()


if __name__ == "__main__":
    raise SystemExit(main())

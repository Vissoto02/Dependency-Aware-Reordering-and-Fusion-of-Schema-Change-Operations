"""CLI entry point for reproducible Phase 3.4B benchmark execution and smoke verification."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path
import sys
from typing import Any
import uuid

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmarks.runner import (  # noqa: E402
    ACTIVE_SEVEN_CONFIGS,
    BenchmarkRunConfig,
    BenchmarkRunner,
)
from benchmarks.workload_generator import (  # noqa: E402
    build_smoke_boundary_specs,
    build_smoke_workload_specs,
)
from src.execution_plans import P1Representation  # noqa: E402


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run reproducible MongoDB SCO benchmark workloads across B1..P1."
    )
    parser.add_argument(
        "--mongo-uri",
        default="mongodb://127.0.0.1:27017",
        help="MongoDB connection URI (default: mongodb://127.0.0.1:27017).",
    )
    parser.add_argument(
        "--database",
        default="sco_research_dev",
        help="Target MongoDB database name (default: sco_research_dev).",
    )
    parser.add_argument(
        "--warmups",
        type=int,
        default=1,
        help="Warm-up repetitions per workload (default: 1).",
    )
    parser.add_argument(
        "--repetitions",
        type=int,
        default=2,
        help="Measured repetitions per workload (default: 2).",
    )
    parser.add_argument(
        "--ordering-seed",
        type=int,
        default=3400,
        help="Deterministic seed for balanced configuration ordering (default: 3400).",
    )
    parser.add_argument(
        "--p1-representation",
        choices=("prefix_ready", "explicit_dag"),
        default="prefix_ready",
        help="P1 representation whose single equivalent plan executes on MongoDB (default: prefix_ready).",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Unique output directory path (default: results/phase_3_4b_runs/<experiment_id>).",
    )
    parser.add_argument(
        "--experiment-id",
        default=None,
        help="Optional explicit unique experiment identifier.",
    )
    parser.add_argument(
        "--skip-explain",
        action="store_true",
        help="Disable non-timed offline explain diagnostic collection.",
    )
    parser.add_argument(
        "--skip-boundaries",
        action="store_true",
        help="Skip separate negative/boundary control execution.",
    )
    return parser.parse_args(argv)


def _validate_cli_run_outcomes(
    result: Any,
    *,
    boundaries_requested: Sequence[Any],
) -> list[str]:
    failures: list[str] = []
    if result.experiment_status != "completed":
        failures.append(f"experiment_status={result.experiment_status!r} != 'completed'")
    if result.stray_runner_collections:
        failures.append(f"stray_runner_collections={list(result.stray_runner_collections)}")
    if not result.pre_existing_collections_preserved:
        failures.append("pre_existing_collections_preserved is False")

    measured = [r for r in result.raw_observations if not r.is_warmup]
    matched_measured = [r for r in measured if r.matched_comparison_eligible]
    if not matched_measured:
        failures.append("No measured matched-eligible observations recorded.")
    corr_ok = sum(1 for r in matched_measured if r.correctness_verified)
    if corr_ok != len(matched_measured):
        failures.append(
            f"measured correctness failed: {corr_ok}/{len(matched_measured)} verified."
        )
    bad_status = [
        r.run_id for r in result.raw_observations if r.matched_comparison_eligible and r.status != "succeeded"
    ]
    if bad_status:
        failures.append(f"Unexpected non-succeeded feasible runs: {bad_status}")

    p1_ok = sum(1 for r in result.p1_planner_observations if r.representations_equivalent)
    if p1_ok != len(result.p1_planner_observations):
        failures.append(
            f"P1 equivalence failed: {p1_ok}/{len(result.p1_planner_observations)} equivalent."
        )

    if boundaries_requested:
        by_cat: dict[str, list[Any]] = {}
        for b in result.boundary_observations:
            by_cat.setdefault(b.boundary_category, []).append(b)
        for bw in boundaries_requested:
            status_exp = bw.boundary_mode
            wid = bw.workload_id
            wrows = [b for b in result.boundary_observations if b.workload_id == wid]
            if not wrows:
                failures.append(f"Missing boundary observations for {wid!r}.")
                continue
            for b in wrows:
                if b.boundary_category == "empty_collection_preflight":
                    if (
                        b.status != "failed_preflight"
                        or b.failure_phase != "preflight"
                        or b.wire_update_command_attempts != 0
                        or b.actual_wire_update_entry_count != 0
                    ):
                        failures.append(
                            f"Boundary {b.control_id} violated empty_collection_preflight expectation: "
                            f"status={b.status}, phase={b.failure_phase}, wire_attempts={b.wire_update_command_attempts}"
                        )
                elif b.boundary_category == "expected_runtime_failure":
                    if b.status != "failed_execution":
                        failures.append(
                            f"Boundary {b.control_id} violated expected_runtime_failure: status={b.status}"
                        )
                elif b.boundary_category == "partial_config_feasible":
                    if b.requested_config == "B2" and b.status != "succeeded":
                        failures.append(
                            f"Boundary {b.control_id} expected B2 succeeded under partial_config_feasible, got {b.status}"
                        )
                    elif b.requested_config == "P1" and b.status == "succeeded":
                        failures.append(
                            f"Boundary {b.control_id} expected P1 failure under partial_config_feasible, got succeeded"
                        )
                elif b.boundary_category == "server_limit_exceeded":
                    if b.status != "classified_infeasible":
                        failures.append(
                            f"Boundary {b.control_id} expected classified_infeasible, got {b.status}"
                        )
        fb_rows = by_cat.get("fault_injected_pre_write_fallback", [])
        if not fb_rows or any(
            (not b.fault_injected)
            or (b.status != "succeeded")
            or (not b.fallback_used)
            or (b.actual_config != "C2")
            for b in fb_rows
        ):
            failures.append("Fault-injected pre-write fallback control did not pass cleanly.")

    return failures


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    exp_id = args.experiment_id or (
        f"p34b_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"
    )
    if args.output_dir:
        out_dir = Path(args.output_dir)
        if not out_dir.is_absolute():
            out_dir = ROOT / out_dir
    else:
        out_dir = ROOT / "results" / "phase_3_4b_runs" / exp_id

    if out_dir.exists() and any(out_dir.iterdir()):
        print(
            f"Refusing to overwrite non-empty output directory: {out_dir}. "
            "Specify a new unique --output-dir or --experiment-id.",
            file=sys.stderr,
        )
        return 1

    run_cfg = BenchmarkRunConfig(
        experiment_id=exp_id,
        mongo_uri=args.mongo_uri,
        database_name=args.database,
        configs=ACTIVE_SEVEN_CONFIGS,
        p1_execution_representation=P1Representation(args.p1_representation),
        measure_both_p1_representations=True,
        warmup_repetitions=args.warmups,
        measured_repetitions=args.repetitions,
        ordering_mode="balanced_seeded",
        ordering_seed=args.ordering_seed,
        collect_explain_diagnostics=not args.skip_explain,
        include_fault_injected_fallback_control=not args.skip_boundaries,
        save_workload_bson_bundles=True,
        output_dir=str(out_dir),
    )

    workloads = build_smoke_workload_specs()
    boundaries = () if args.skip_boundaries else build_smoke_boundary_specs()

    runner = BenchmarkRunner(run_cfg)
    result = runner.run(workloads, boundary_specs=boundaries)

    measured = [r for r in result.raw_observations if not r.is_warmup]
    warmups = [r for r in result.raw_observations if r.is_warmup]
    corr_ok = sum(1 for r in measured if r.correctness_verified)
    p1_ok = sum(1 for r in result.p1_planner_observations if r.representations_equivalent)

    print("=" * 86)
    print("PHASE 3.4R BENCHMARK INFRASTRUCTURE & TELEMETRY RUNNER")
    print("=" * 86)
    print(
        "NOTE: Infrastructure smoke output ONLY — zero formal performance claims or winner selection."
    )
    print(f"Experiment ID : {run_cfg.experiment_id}")
    print(f"Status        : {result.experiment_status}")
    print(f"Output Dir    : {result.output_dir}")
    print(
        f"Environment   : Python {result.environment_metadata.python_version} | "
        f"PyMongo {result.environment_metadata.pymongo_version} | "
        f"MongoDB {result.environment_metadata.mongodb_version}"
    )
    print(
        f"Observations  : total={len(result.raw_observations)} "
        f"(warmups={len(warmups)}, measured={len(measured)}, "
        f"measured_correct={corr_ok}/{len(measured)})"
    )
    print(
        f"P1 Planner    : comparisons={len(result.p1_planner_observations)}, "
        f"equivalent={p1_ok}/{len(result.p1_planner_observations)}, "
        f"db_executed_rep={run_cfg.p1_execution_representation.value}"
    )
    print(
        f"Boundaries    : controls={len(result.boundary_observations)} | "
        f"Explain reports={len(result.explain_diagnostics)}"
    )
    print("-" * 86)
    print(
        f"{'Workload':<13} {'W/M':<4} {'Cfg':<3} {'Ord':>3} {'Status':<10} "
        f"{'PlanMs':>8} {'PreMs':>7} {'ExecMs':>8} {'E2EMs':>8} "
        f"{'WireAtt':>7} {'WireEnt':>7} {'OK'}"
    )
    for r in result.raw_observations:
        wm = f"W{r.repetition_index}" if r.is_warmup else f"M{r.repetition_index}"
        def _f(v: float | None) -> str:
            return "None" if v is None else f"{v:.3f}"
        print(
            f"{r.workload_id:<13} {wm:<4} {r.requested_config:<3} {r.execution_order_position:>3} "
            f"{r.status:<10} {_f(r.planning_time_ms):>8} {_f(r.preflight_read_time_ms):>7} "
            f"{_f(r.execution_time_ms):>8} {_f(r.end_to_end_time_ms):>8} "
            f"{r.wire_update_command_attempts:>7} {r.actual_wire_update_entry_count:>7} "
            f"{r.correctness_verified}"
        )
    print("-" * 86)
    print(
        f"Cleanup       : pre_existing_preserved={result.pre_existing_collections_preserved}, "
        f"stray={list(result.stray_runner_collections)}, db_colls={list(result.post_database_collections)}"
    )
    cli_failures = _validate_cli_run_outcomes(result, boundaries_requested=boundaries)
    if cli_failures:
        print("STATUS: BENCHMARK RUNNER CHECK FAILED:", file=sys.stderr)
        for msg in cli_failures:
            print(f"  - {msg}", file=sys.stderr)
        return 1
    print("STATUS: PHASE 3.4R BENCHMARK INFRASTRUCTURE RUN COMPLETED CLEANLY")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

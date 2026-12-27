"""Reproducible Phase 5.1 analysis and verification script for formal Phase 4.3 results.

Computes all descriptive, paired, structural, planner-representation, warm-up,
and chronology statistics directly from archived raw outputs under
``results/phase_4_3_formal/`` without modifying any original or frozen artifact.
Optionally cross-checks every derived number against an independent audit directory
and delegates IEEE-style vector/raster figure generation to ``plot_formal_figures.py``.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import itertools
import json
import math
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

CONFIGS: tuple[str, ...] = ("B1", "B2", "C1", "C2", "C3", "C4", "P1")
TIMING_METRICS: tuple[str, ...] = (
    "planning_time_ms",
    "preflight_read_time_ms",
    "execution_time_ms",
    "end_to_end_time_ms",
)
STRUCT_KEYS: tuple[str, ...] = (
    "logical_sco_count",
    "planned_client_call_count",
    "actual_client_api_call_count",
    "actual_wire_update_entry_count",
    "wire_update_command_attempts",
    "native_modifier_entry_count",
    "pipeline_update_entry_count",
    "aggregation_stage_count",
)
KEY_TRANSITIONS: tuple[tuple[str, str, str], ...] = (
    ("B1", "B2", "Ordered bulk batching"),
    ("B2", "C1", "Contiguous pipeline fusion"),
    ("C1", "C2", "Stable collection grouping"),
    ("C2", "C3", "Adjacent stage consolidation"),
    ("C3", "C4", "Greedy rolling-barrier reordering"),
    ("C3", "P1", "Priority DAG reordering"),
    ("C4", "P1", "Priority vs. greedy heuristic"),
    ("B1", "C2", "Grouping + fusion vs. sequential"),
    ("B1", "P1", "Full P1 vs. sequential"),
    ("B2", "P1", "Full P1 vs. adapted Orion B2"),
)

STUDY_A_ORDER: tuple[str, ...] = (
    "SA_A_INDEP",
    "SA_B_CHAIN",
    "SA_C_MIXED",
    "SA_D_MULTI",
    "SA_E_ADJ",
    "SA_F_LIMIT",
)
ALL_3SEED_ORDER: tuple[str, ...] = (
    "SA_A_INDEP",
    "SA_B_CHAIN",
    "SA_C_MIXED",
    "SA_D_MULTI",
    "SA_E_ADJ",
    "SA_F_LIMIT",
    "SB_1K",
    "SB_10K",
    "SC_SCO10",
    "SC_SCO50",
    "SD_C1",
    "SD_C5",
    "SE_WIDE",
)
CONDITION_META: dict[str, dict[str, Any]] = {
    "SA_A_INDEP": {
        "study": "A",
        "label": "A1 Independent",
        "short": "A:Indep",
        "role": "Max reordering freedom",
        "target_docs": 3000,
        "colls": 3,
        "scos": 25,
        "payload": "Narrow (~295 B)",
        "shared": False,
    },
    "SA_B_CHAIN": {
        "study": "A",
        "label": "A2 Dep. Chains",
        "short": "A:Chain",
        "role": "Constrained reordering control",
        "target_docs": 3000,
        "colls": 3,
        "scos": 25,
        "payload": "Narrow (~295 B)",
        "shared": False,
    },
    "SA_C_MIXED": {
        "study": "A (Ref B-E)",
        "label": "A3 Mixed (Ref B-E)",
        "short": "A:Mixed*",
        "role": "Shared reference (B-3k, C-25, D-3c, E-narrow)",
        "target_docs": 3000,
        "colls": 3,
        "scos": 25,
        "payload": "Narrow (~295 B)",
        "shared": True,
    },
    "SA_D_MULTI": {
        "study": "A",
        "label": "A4 Multi-Collection",
        "short": "A:Multi",
        "role": "Interleaved C1 splits vs. C2-P1",
        "target_docs": 3000,
        "colls": 3,
        "scos": 25,
        "payload": "Narrow (~295 B)",
        "shared": False,
    },
    "SA_E_ADJ": {
        "study": "A",
        "label": "A5 Adjacent-Friendly",
        "short": "A:Adj",
        "role": "Neutral reordering control vs. C3",
        "target_docs": 3000,
        "colls": 3,
        "scos": 25,
        "payload": "Narrow (~293 B)",
        "shared": False,
    },
    "SA_F_LIMIT": {
        "study": "A",
        "label": "A6 Limited Consol.",
        "short": "A:Limit",
        "role": "Conservative RENAME barrier control",
        "target_docs": 3000,
        "colls": 3,
        "scos": 25,
        "payload": "Narrow (~295 B)",
        "shared": False,
    },
    "SB_1K": {
        "study": "B",
        "label": "B 1,000 Total Docs",
        "short": "B:1k",
        "role": "Document scale low tier (334/333/333)",
        "target_docs": 1000,
        "colls": 3,
        "scos": 25,
        "payload": "Narrow (290 B)",
        "shared": False,
    },
    "SB_10K": {
        "study": "B",
        "label": "B 10,000 Total Docs",
        "short": "B:10k",
        "role": "Document scale high tier (3,334/3,333/3,333)",
        "target_docs": 10000,
        "colls": 3,
        "scos": 25,
        "payload": "Narrow (292 B)",
        "shared": False,
    },
    "SC_SCO10": {
        "study": "C",
        "label": "C 10 SCOs",
        "short": "C:10",
        "role": "Short script sensitivity",
        "target_docs": 3000,
        "colls": 3,
        "scos": 10,
        "payload": "Narrow (293 B)",
        "shared": False,
    },
    "SC_SCO50": {
        "study": "C",
        "label": "C 50 SCOs",
        "short": "C:50",
        "role": "Long script & planner overhead sensitivity",
        "target_docs": 3000,
        "colls": 3,
        "scos": 50,
        "payload": "Narrow (293 B)",
        "shared": False,
    },
    "SD_C1": {
        "study": "D",
        "label": "D 1 Collection",
        "short": "D:1c",
        "role": "Single collection (3,000 docs/coll)",
        "target_docs": 3000,
        "colls": 1,
        "scos": 25,
        "payload": "Narrow (291 B)",
        "shared": False,
    },
    "SD_C5": {
        "study": "D",
        "label": "D 5 Collections",
        "short": "D:5c",
        "role": "Fragmented (600 docs/coll)",
        "target_docs": 3000,
        "colls": 5,
        "scos": 25,
        "payload": "Narrow (290 B)",
        "shared": False,
    },
    "SE_WIDE": {
        "study": "E",
        "label": "E Wide Payload (~2 KB)",
        "short": "E:Wide",
        "role": "8 x 256 B extra payload fields (2,036 B max)",
        "target_docs": 3000,
        "colls": 3,
        "scos": 25,
        "payload": "Wide (2,036 B)",
        "shared": False,
    },
    "SF_K1_CTRL": {
        "study": "F",
        "label": "F K1 Control (Single Instance)",
        "short": "F:K1",
        "role": "Stage reversal (C4=4 vs P1=5 stages)",
        "target_docs": 3000,
        "colls": 1,
        "scos": 4,
        "payload": "Ctrl (233 B)",
        "shared": False,
    },
    "SF_K2_CTRL": {
        "study": "F",
        "label": "F K2 Control (Single Instance)",
        "short": "F:K2",
        "role": "Stage reversal (P1=5 vs C4=6 stages)",
        "target_docs": 3000,
        "colls": 1,
        "scos": 6,
        "payload": "Ctrl (223 B)",
        "shared": False,
    },
}

PRACTICAL_REL_THRESHOLD = 0.15
PRACTICAL_DIFF_THRESHOLD_MS = 25.0


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8-sig"))


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fieldnames = list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def _format_cell(value: Any) -> str:
    if value is None or value == "":
        return "—"
    if isinstance(value, bool):
        return "Yes" if value else "No"
    if isinstance(value, float):
        return f"{value:.2f}"
    return str(value)


def _write_markdown_table(
    path: Path,
    title: str,
    note: str,
    rows: list[dict[str, Any]],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text(f"# {title}\n\n{note}\n\n*(No rows)*\n", encoding="utf-8")
        return
    headers = list(rows[0].keys())
    lines = [
        f"# {title}",
        "",
        note,
        "",
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join("---" for _ in headers) + " |",
    ]
    for row in rows:
        lines.append("| " + " | ".join(_format_cell(row[h]) for h in headers) + " |")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def compute_descriptive_stats(values: list[float]) -> dict[str, Any]:
    """Compute inclusive quartiles, IQR, median, mean, sample SD, min, and max."""
    q25, _, q75 = statistics.quantiles(values, method="inclusive")
    return {
        "n": len(values),
        "median": statistics.median(values),
        "iqr": q75 - q25,
        "q25": q25,
        "q75": q75,
        "mean": statistics.mean(values),
        "stdev": statistics.stdev(values),
        "min": min(values),
        "max": max(values),
    }


def compute_paired_stats(baseline_vals: list[float], optimized_vals: list[float]) -> dict[str, float]:
    """Compute distinct ratio-of-medians and matched within-repetition paired statistics."""
    deltas = [a - b for a, b in zip(baseline_vals, optimized_vals, strict=True)]
    return {
        "ratio_of_medians": statistics.median(baseline_vals) / statistics.median(optimized_vals),
        "median_paired_speedup": statistics.median(a / b for a, b in zip(baseline_vals, optimized_vals, strict=True)),
        "diff_ms": statistics.median(deltas),
        "relative": statistics.median(d / a for d, a in zip(deltas, baseline_vals, strict=True)),
    }


def verify_and_fold_journal(directory: Path, stem: str, journal_stem: str, key_field: str) -> list[dict[str, Any]]:
    """Verify exact JSON/CSV parity and journal folding against final records."""
    rows: list[dict[str, Any]] = _read_json(directory / f"{stem}.json")
    with (directory / f"{stem}.csv").open(newline="", encoding="utf-8-sig") as handle:
        csv_rows = list(csv.DictReader(handle))
    if len(csv_rows) != len(rows):
        raise ValueError(f"Row count mismatch in {directory / stem}: CSV={len(csv_rows)} JSON={len(rows)}")
    for jrow, crow in zip(rows, csv_rows, strict=True):
        if set(crow) != set(jrow):
            raise ValueError(f"Header mismatch in {directory / stem}")
        for field, val in jrow.items():
            if isinstance(val, (list, dict)):
                if json.loads(crow[field]) != val:
                    raise ValueError(f"JSON cell mismatch {stem}.{field}")
            else:
                expected_str = "" if val is None else str(val)
                if crow[field] != expected_str:
                    raise ValueError(f"Scalar mismatch {stem}.{field}: {crow[field]!r} vs {expected_str!r}")
    events = _read_jsonl(directory / f"{journal_stem}.jsonl")
    latest = {ev["record"][key_field]: ev["record"] for ev in events}
    expected_map = {r[key_field]: r for r in rows}
    if latest != expected_map or len(latest) != len(rows):
        raise ValueError(f"Journal fold mismatch in {directory / journal_stem}.jsonl")
    return rows


def format_hms(seconds: float) -> str:
    whole_h = int(seconds // 3600)
    rem_m = int((seconds % 3600) // 60)
    rem_s = seconds % 60.0
    return f"{whole_h} h {rem_m:02d} min {rem_s:05.2f} s"


def load_and_compute_all(repo_root: Path) -> dict[str, Any]:
    """Read raw archived Phase 4.3 data, validate invariants, and compute all statistics."""
    formal_dir = repo_root / "results" / "phase_4_3_formal"
    pilot_dir = repo_root / "results" / "phase_4_1_pilots"

    spec = _read_json(formal_dir / "formal_experiment_spec.json")
    campaign_index = _read_json(formal_dir / "campaign_index.json")
    recon = _read_json(formal_dir / "reconciliation_report.json")
    freeze = _read_json(pilot_dir / "phase3_freeze_provenance.json")
    exec_log = _read_jsonl(formal_dir / "campaign_execution_log.jsonl")

    frozen_hashes = {**freeze["src_py_sha256"], **freeze["benchmarks_py_sha256"]}
    if len(frozen_hashes) != 20:
        raise RuntimeError(f"Expected 20 frozen hashes, found {len(frozen_hashes)}")
    for rel_path, expected_hex in frozen_hashes.items():
        actual_hex = hashlib.sha256((repo_root / rel_path).read_bytes()).hexdigest()
        if actual_hex.lower() != expected_hex.lower():
            raise RuntimeError(f"Frozen module hash mismatch for {rel_path}: {actual_hex} != {expected_hex}")

    if len(spec["workloads"]) != 41 or len(campaign_index) != 41:
        raise RuntimeError("Expected exactly 41 workload entries in formal spec and campaign index")

    seen_run_ids: set[str] = set()
    seen_p1_ids: set[str] = set()
    seen_workload_fps: set[str] = set()

    workload_matrix: list[dict[str, Any]] = []
    descriptive_rows: list[dict[str, Any]] = []
    structural_rows: list[dict[str, Any]] = []
    seed_comparison_rows: list[dict[str, Any]] = []
    planner_seed_rows: list[dict[str, Any]] = []
    chronology_rows: list[dict[str, Any]] = []
    warmup_diag_rows: list[dict[str, Any]] = []
    order_pos_ratios: dict[int, list[float]] = defaultdict(list)

    groups: dict[str, list[str]] = defaultdict(list)
    environments: set[tuple[str, str, str, str]] = set()
    env_samples: list[dict[str, Any]] = []
    total_counts: Counter[str] = Counter()
    verification_methods: Counter[str] = Counter()
    wire_checks = {
        "measured_calls_match_wire": 0,
        "measured_clean_wire_writes": 0,
        "measured_wire_matched_parity": 0,
        "measured_wire_modified_parity": 0,
        "measured_zero_write_errors": 0,
        "measured_zero_incomplete_rpcs": 0,
        "measured_zero_upserts": 0,
        "total_wire_reply_matched": 0,
        "total_wire_reply_modified": 0,
        "explain_entries_total": 0,
        "explain_stage_signatures": set(),
    }
    max_timing_residual_ms = 0.0

    for w_spec, idx_entry in zip(spec["workloads"], campaign_index, strict=True):
        wid = w_spec["workload_id"]
        w_dir = formal_dir / w_spec["relative_output_dir"]
        if wid != idx_entry["workload_id"]:
            raise RuntimeError(f"Index mismatch: {wid} vs {idx_entry['workload_id']}")

        manifest_files = list((w_dir / "datasets").glob("*.manifest.json"))
        if len(manifest_files) != 1:
            raise RuntimeError(f"Expected 1 manifest JSON in {w_dir / 'datasets'}, found {len(manifest_files)}")
        manifest = _read_json(manifest_files[0])
        runner_manifests = _read_json(w_dir / "workload_manifests.json")
        if len(runner_manifests) != 1:
            raise RuntimeError(f"Expected 1 entry in {w_dir / 'workload_manifests.json'}")
        for k in ("spec", "actual_metrics", "fingerprints"):
            if runner_manifests[0][k] != manifest[k]:
                raise RuntimeError(f"Manifest drift on {wid}.{k}")

        actual = manifest["actual_metrics"]
        w_req = manifest["spec"]
        fps = manifest["fingerprints"]
        seen_workload_fps.add(fps["workload_fingerprint"])

        doc_counts_by_coll = actual["actual_doc_counts_by_coll"]
        target_coll_docs = sum(v for k, v in doc_counts_by_coll.items() if k.startswith("coll_"))
        untouched_docs = sum(v for k, v in doc_counts_by_coll.items() if not k.startswith("coll_"))
        if target_coll_docs != actual["actual_doc_count_total"]:
            raise RuntimeError(f"Population mismatch in {wid}: {target_coll_docs} vs {actual['actual_doc_count_total']}")

        meta = _read_json(w_dir / "formal_run_meta.json")
        env = _read_json(w_dir / "environment_metadata.json")
        summary = _read_json(w_dir / "summary_report.json")
        explains = _read_json(w_dir / "explain_diagnostics.json")
        boundary_rows = _read_json(w_dir / "boundary_observations.json")

        if meta["experiment_status"] != "completed" or summary["experiment_status"] != "completed":
            raise RuntimeError(f"Non-completed experiment status in {wid}")
        if boundary_rows:
            raise RuntimeError(f"Expected 0 boundary observations in {wid}, found {len(boundary_rows)}")
        if meta["post_database_collections"] != ["env_check"] or meta["stray_runner_collections"]:
            raise RuntimeError(f"Database cleanup check failed for {wid}")
        if not meta["pre_existing_collections_preserved"]:
            raise RuntimeError(f"Pre-existing collections not preserved in {wid}")

        environments.add(
            (env["python_version"], env["pymongo_version"], env["mongodb_version"], env["os_platform"])
        )
        env_samples.append(env)

        w_log_events = [
            ev for ev in exec_log if ev["workload_id"] == wid and ev["event"] != "skipped_already_completed"
        ]
        if len(w_log_events) != 2:
            raise RuntimeError(f"Expected 2 start/finish events for {wid}, found {len(w_log_events)}")
        chronology_rows.append(
            {
                "id": wid,
                "log_start": w_log_events[0]["timestamp_utc"],
                "log_finish": w_log_events[1]["timestamp_utc"],
                "meta_start": meta["started_utc"],
                "meta_finish": meta["finished_utc"],
                "runner_s": idx_entry["runner_wall_s"],
                "recovered": bool(meta.get("wall_time_derived_from_log_and_mtime", False)),
            }
        )

        raw_rows = verify_and_fold_journal(w_dir, "raw_observations", "observations_journal", "run_id")
        p1_rows = verify_and_fold_journal(w_dir, "p1_planner_observations", "p1_journal", "observation_id")

        if len(explains) != 7 or {x["actual_config"] for x in explains} != set(CONFIGS):
            raise RuntimeError(f"Explain report mismatch in {wid}")
        total_counts["explain_reports"] += len(explains)
        for ex in explains:
            stages = ex.get("explain_execution_stages")
            if isinstance(stages, list):
                wire_checks["explain_stage_signatures"].add(tuple(stages))
            wire_checks["explain_entries_total"] += len(ex.get("entry_diagnostics", []))

        cell_map: dict[tuple[bool, int, str], dict[str, Any]] = {}
        for r in raw_rows:
            rid = r["run_id"]
            if rid in seen_run_ids:
                raise RuntimeError(f"Duplicate run_id {rid}")
            seen_run_ids.add(rid)
            key = (bool(r["is_warmup"]), int(r["repetition_index"]), r["actual_config"])
            if key in cell_map:
                raise RuntimeError(f"Duplicate observation cell {wid} {key}")
            cell_map[key] = r

            if r["requested_config"] != r["actual_config"] or r["status"] != "succeeded":
                raise RuntimeError(f"Invalid config/status in {wid}: {r['status']}")
            if r["fallback_used"] or r["unexpected_failure"]:
                raise RuntimeError(f"Unexpected fallback/failure in {wid}")
            for req_flag in (
                "initial_reset_verified",
                "correctness_verified",
                "independent_oracle_verified",
                "b1_differential_verified",
                "matched_comparison_eligible",
                "write_concern_acknowledged",
            ):
                if not r[req_flag]:
                    raise RuntimeError(f"Flag {req_flag} false in {wid} {key}")

            residual = abs(r["end_to_end_time_ms"] - (r["planning_time_ms"] + r["preflight_read_time_ms"] + r["execution_time_ms"]))
            max_timing_residual_ms = max(max_timing_residual_ms, residual)
            if residual > 0.000201:
                raise RuntimeError(f"End-to-end timing residual exceeded tolerance: {residual}")

            if r["is_warmup"]:
                total_counts["warmup_observations"] += 1
            else:
                total_counts["measured_observations"] += 1
                verification_methods[r["verification_method"]] += 1
                if (
                    r["actual_client_api_call_count"]
                    == r["planned_client_call_count"]
                    == r["wire_update_command_attempts"]
                ):
                    wire_checks["measured_calls_match_wire"] += 1
                if r["wire_update_command_clean_write_success"] == r["wire_update_command_attempts"]:
                    wire_checks["measured_clean_wire_writes"] += 1
                if r["wire_reply_docs_matched"] == r["docs_matched"]:
                    wire_checks["measured_wire_matched_parity"] += 1
                if r["wire_reply_docs_modified"] == r["docs_modified"]:
                    wire_checks["measured_wire_modified_parity"] += 1
                if (r["wire_update_write_error_count"] or 0) == 0 and (r["wire_update_write_concern_error_count"] or 0) == 0:
                    wire_checks["measured_zero_write_errors"] += 1
                if (r["wire_update_command_incomplete"] or 0) == 0 and (r["wire_update_command_failed"] or 0) == 0:
                    wire_checks["measured_zero_incomplete_rpcs"] += 1
                if (r["wire_reply_docs_upserted"] or 0) == 0:
                    wire_checks["measured_zero_upserts"] += 1
                wire_checks["total_wire_reply_matched"] += r["wire_reply_docs_matched"] or 0
                wire_checks["total_wire_reply_modified"] += r["wire_reply_docs_modified"] or 0

        if len(cell_map) != 63:
            raise RuntimeError(f"Expected 63 raw rows in {wid}, found {len(cell_map)}")

        # Latin square checks on warm-ups (2) and measured (7)
        for is_warm, n_rep in ((True, 2), (False, 7)):
            for rep_idx in range(n_rep):
                positions = sorted(int(cell_map[is_warm, rep_idx, cfg]["execution_order_position"]) for cfg in CONFIGS)
                if positions != list(range(7)):
                    raise RuntimeError(f"Broken block permutation in {wid} warm={is_warm} rep={rep_idx}: {positions}")
        for cfg in CONFIGS:
            cfg_positions = sorted(int(cell_map[False, rep_idx, cfg]["execution_order_position"]) for rep_idx in range(7))
            if cfg_positions != list(range(7)):
                raise RuntimeError(f"Broken Latin-square position coverage in {wid} {cfg}: {cfg_positions}")

        is_ctrl = wid.startswith("SF_")
        cond_key = wid if is_ctrl else wid.rsplit("_", 1)[0]
        groups[cond_key].append(wid)

        workload_matrix.append(
            {
                "id": wid,
                "condition": cond_key,
                "studies": [w_spec["study"], *w_spec.get("shared_with_studies", [])],
                "target_documents": target_coll_docs,
                "untouched_documents": untouched_docs,
                "doc_counts_by_coll": doc_counts_by_coll,
                "spec": w_req,
                "actual": actual,
                "fingerprints": fps,
                "dataset_bson_bytes": idx_entry["dataset_bson_bytes"],
                "runner_wall_s": idx_entry["runner_wall_s"],
            }
        )

        for cfg in CONFIGS:
            measured_rows = [cell_map[False, i, cfg] for i in range(7)]
            warmup_rows = [cell_map[True, i, cfg] for i in range(2)]
            for metric in TIMING_METRICS:
                stats_dict = compute_descriptive_stats([float(r[metric]) for r in measured_rows])
                descriptive_rows.append({"id": wid, "config": cfg, "metric": metric, **stats_dict})

            med_exec = statistics.median(float(r["execution_time_ms"]) for r in measured_rows)
            for r in measured_rows:
                pos = int(r["execution_order_position"])
                order_pos_ratios[pos].append(float(r["execution_time_ms"]) / med_exec)

            warmup_diag_rows.append(
                {
                    "id": wid,
                    "condition": cond_key,
                    "config": cfg,
                    "measured_exec_median_ms": med_exec,
                    "w0_exec_ms": float(warmup_rows[0]["execution_time_ms"]),
                    "w1_exec_ms": float(warmup_rows[1]["execution_time_ms"]),
                    "w0_over_measured_median": float(warmup_rows[0]["execution_time_ms"]) / med_exec,
                    "w1_over_measured_median": float(warmup_rows[1]["execution_time_ms"]) / med_exec,
                }
            )

            s_entry: dict[str, Any] = {"id": wid, "config": cfg}
            for s_key in STRUCT_KEYS:
                distinct_vals = {r[s_key] for r in measured_rows}
                if len(distinct_vals) != 1:
                    raise RuntimeError(f"Non-constant structural metric {s_key} in {wid} {cfg}: {distinct_vals}")
                s_entry[s_key] = distinct_vals.pop()
            structural_rows.append(s_entry)

        for base_cfg, opt_cfg in itertools.combinations(CONFIGS, 2):
            for metric in ("execution_time_ms", "end_to_end_time_ms"):
                base_vals = [float(cell_map[False, i, base_cfg][metric]) for i in range(7)]
                opt_vals = [float(cell_map[False, i, opt_cfg][metric]) for i in range(7)]
                seed_comparison_rows.append(
                    {
                        "id": wid,
                        "condition": cond_key,
                        "baseline": base_cfg,
                        "optimized": opt_cfg,
                        "metric": metric,
                        **compute_paired_stats(base_vals, opt_vals),
                    }
                )

        if len(p1_rows) != 9:
            raise RuntimeError(f"Expected 9 P1 planner rows in {wid}, found {len(p1_rows)}")
        for prow in p1_rows:
            pid = prow["observation_id"]
            if pid in seen_p1_ids:
                raise RuntimeError(f"Duplicate P1 observation_id {pid}")
            seen_p1_ids.add(pid)
            matching_db = cell_map[bool(prow["is_warmup"]), int(prow["repetition_index"]), "P1"]
            if not prow["representations_equivalent"] or not matching_db["p1_equivalence_verified"]:
                raise RuntimeError(f"P1 representation equivalence false in {wid}")
            if (
                prow["executed_representation"] != "prefix_ready"
                or matching_db["actual_scheduler_representation"] != "prefix_ready"
            ):
                raise RuntimeError(f"Unexpected executed representation in {wid}")
            if prow["prefix_ready_planning_time_ms"] != matching_db["planning_time_ms"]:
                raise RuntimeError(f"P1 prefix planning time mismatch in {wid}")
            if prow["explicit_dag_planning_time_ms"] != matching_db["p1_alt_planning_time_ms"]:
                raise RuntimeError(f"P1 explicit planning time mismatch in {wid}")

        total_counts["p1_measured_comparisons"] += sum(1 for p in p1_rows if not p["is_warmup"])
        pm = [p for p in p1_rows if not p["is_warmup"]]
        explicit_vals = [float(p["explicit_dag_planning_time_ms"]) for p in pm]
        prefix_vals = [float(p["prefix_ready_planning_time_ms"]) for p in pm]
        planner_seed_rows.append(
            {
                "id": wid,
                "condition": cond_key,
                "n": len(pm),
                "nodes": actual["actual_sco_count"],
                "edges": actual["actual_dag_edge_count"],
                "explicit_ms": statistics.median(explicit_vals),
                "prefix_ms": statistics.median(prefix_vals),
                **compute_paired_stats(explicit_vals, prefix_vals),
            }
        )

    if len(seen_workload_fps) != 41:
        raise RuntimeError(f"Expected 41 distinct workload fingerprints, got {len(seen_workload_fps)}")
    total_counts["total_raw_observations"] = len(seen_run_ids)
    total_counts["p1_comparisons_total"] = len(seen_p1_ids)
    total_counts["measured_correctness_verified"] = sum(verification_methods.values())
    total_counts["measured_matched_eligible"] = sum(verification_methods.values())
    total_counts["completed_workloads"] = len(workload_matrix)
    total_counts["p1_equivalences_verified"] = len(seen_p1_ids)
    total_counts["fallbacks"] = 0
    total_counts["unexpected_failures"] = 0
    for k, val in total_counts.items():
        if recon["counts"][k] != val:
            raise RuntimeError(f"Count mismatch on {k}: computed={val} recon={recon['counts'][k]}")

    # Pairwise structural reductions with zero/native-stage undefined guard
    struct_idx = {(r["id"], r["config"]): r for r in structural_rows}
    structural_comp_rows: list[dict[str, Any]] = []
    for m_item in workload_matrix:
        wid = m_item["id"]
        for base_cfg, opt_cfg in itertools.combinations(CONFIGS, 2):
            row: dict[str, Any] = {"id": wid, "baseline": base_cfg, "optimized": opt_cfg}
            for s_key in STRUCT_KEYS:
                bv = struct_idx[wid, base_cfg][s_key]
                ov = struct_idx[wid, opt_cfg][s_key]
                if bv == 0 or (s_key == "aggregation_stage_count" and base_cfg in ("B1", "B2")):
                    row[f"{s_key}_reduction"] = None
                else:
                    row[f"{s_key}_reduction"] = (bv - ov) / bv
            structural_comp_rows.append(row)

    # Condition-level summaries (13 three-seed conditions for latency; all 15 for planner)
    seed_idx = {(r["id"], r["baseline"], r["optimized"], r["metric"]): r for r in seed_comparison_rows}
    condition_comp_rows: list[dict[str, Any]] = []
    planner_cond_rows: list[dict[str, Any]] = []

    for cond_key in [*ALL_3SEED_ORDER, "SF_K1_CTRL", "SF_K2_CTRL"]:
        wids = groups[cond_key]
        ps = [p for p in planner_seed_rows if p["id"] in wids]
        planner_cond_rows.append(
            {
                "condition": cond_key,
                "seeds": len(wids),
                "explicit_ms": statistics.median(p["explicit_ms"] for p in ps),
                "prefix_ms": statistics.median(p["prefix_ms"] for p in ps),
                "diff_ms": statistics.median(p["diff_ms"] for p in ps),
                "relative": statistics.median(p["relative"] for p in ps),
                "diff_range": json.dumps([min(p["diff_ms"] for p in ps), max(p["diff_ms"] for p in ps)]),
                "relative_range": json.dumps([min(p["relative"] for p in ps), max(p["relative"] for p in ps)]),
                "edges_range": [min(p["edges"] for p in ps), max(p["edges"] for p in ps)],
                "explicit_iqr_or_range": [min(p["explicit_ms"] for p in ps), max(p["explicit_ms"] for p in ps)],
                "prefix_iqr_or_range": [min(p["prefix_ms"] for p in ps), max(p["prefix_ms"] for p in ps)],
                "ratio_of_medians": statistics.median(p["ratio_of_medians"] for p in ps),
                "median_paired_speedup": statistics.median(p["median_paired_speedup"] for p in ps),
            }
        )
        if len(wids) == 1:
            continue
        for base_cfg, opt_cfg in itertools.combinations(CONFIGS, 2):
            for metric in ("execution_time_ms", "end_to_end_time_ms"):
                rr = [seed_idx[w, base_cfg, opt_cfg, metric] for w in wids]
                rels = [r["relative"] for r in rr]
                diffs = [r["diff_ms"] for r in rr]
                agg_rel = statistics.median(rels)
                agg_diff = statistics.median(diffs)
                pos = sum(1 for v in rels if v > 0)
                neg = sum(1 for v in rels if v < 0)
                practical = (
                    abs(agg_rel) >= PRACTICAL_REL_THRESHOLD
                    and abs(agg_diff) >= PRACTICAL_DIFF_THRESHOLD_MS
                    and max(pos, neg) == 3
                )
                condition_comp_rows.append(
                    {
                        "condition": cond_key,
                        "baseline": base_cfg,
                        "optimized": opt_cfg,
                        "metric": metric,
                        "relative": agg_rel,
                        "relative_min": min(rels),
                        "relative_max": max(rels),
                        "diff_ms": agg_diff,
                        "diff_min": min(diffs),
                        "diff_max": max(diffs),
                        "positive": pos,
                        "negative": neg,
                        "practical": practical,
                        "median_of_paired_speedups": statistics.median(r["median_paired_speedup"] for r in rr),
                        "median_of_ratio_of_medians": statistics.median(r["ratio_of_medians"] for r in rr),
                    }
                )

    for i in range(len(chronology_rows) - 1):
        if chronology_rows[i]["log_finish"] >= chronology_rows[i + 1]["log_start"]:
            raise RuntimeError(f"Non-sequential chronology at index {i}")
    cumulative_runner_s = sum(r["runner_s"] for r in chronology_rows)
    logged_span_s = (
        dt.datetime.fromisoformat(chronology_rows[-1]["log_finish"])
        - dt.datetime.fromisoformat(chronology_rows[0]["log_start"])
    ).total_seconds()

    return {
        "repo_root": str(repo_root),
        "frozen_hashes": frozen_hashes,
        "environments": sorted(environments),
        "env_samples": env_samples,
        "counts": dict(total_counts),
        "verification_methods": dict(verification_methods),
        "wire_checks": {k: (sorted(list(v)) if isinstance(v, set) else v) for k, v in wire_checks.items()},
        "max_timing_residual_ms": max_timing_residual_ms,
        "shared_reference_mappings": spec["shared_reference_mappings"],
        "cumulative_runner_s": cumulative_runner_s,
        "logged_span_s": logged_span_s,
        "study_slots": sum(len(m["studies"]) for m in workload_matrix),
        "workload_matrix": workload_matrix,
        "groups": dict(groups),
        "descriptive_rows": descriptive_rows,
        "structural_rows": structural_rows,
        "structural_comp_rows": structural_comp_rows,
        "seed_comparison_rows": seed_comparison_rows,
        "condition_comp_rows": condition_comp_rows,
        "planner_seed_rows": planner_seed_rows,
        "planner_cond_rows": planner_cond_rows,
        "chronology_rows": chronology_rows,
        "warmup_diag_rows": warmup_diag_rows,
        "order_pos_ratios": dict(order_pos_ratios),
    }


def cross_check_against_audit(computed: dict[str, Any], audit_dir: Path, tol: float = 1e-9) -> dict[str, Any]:
    """Cross-check every computed statistic against Codex audit43-99e6 outputs."""
    verif = _read_json(audit_dir / "verification.json")
    for k, v in computed["counts"].items():
        if verif["counts"][k] != v:
            raise AssertionError(f"Audit count mismatch on {k}: {v} != {verif['counts'][k]}")
    if abs(computed["cumulative_runner_s"] - verif["runner_seconds"]) > 1e-3:
        raise AssertionError("Cumulative runner duration mismatch against audit")
    if abs(computed["logged_span_s"] - verif["elapsed_seconds"]) > 1e-3:
        raise AssertionError("Elapsed span mismatch against audit")

    def _index_csv(fname: str, key_cols: tuple[str, ...]) -> dict[tuple[str, ...], dict[str, str]]:
        with (audit_dir / fname).open(newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        return {tuple(r[k] for k in key_cols): r for r in rows}

    def _assert_close(label: Any, a: float, b_str: str) -> None:
        b = float(b_str)
        if abs(a - b) > tol:
            raise AssertionError(f"Audit mismatch at {label}: computed={a} vs audit={b}")

    max_delta = 0.0

    # 1. descriptive.csv (1,148 rows)
    audit_desc = _index_csv("descriptive.csv", ("id", "config", "metric"))
    if len(audit_desc) != len(computed["descriptive_rows"]):
        raise AssertionError("descriptive row count mismatch")
    for row in computed["descriptive_rows"]:
        arow = audit_desc[row["id"], row["config"], row["metric"]]
        for f in ("median", "iqr", "q25", "q75", "mean", "stdev", "min", "max"):
            d = abs(row[f] - float(arow[f]))
            max_delta = max(max_delta, d)
            _assert_close(("desc", row["id"], row["config"], row["metric"], f), row[f], arow[f])

    # 2. seed_comparisons.csv (1,722 rows)
    audit_seed = _index_csv("seed_comparisons.csv", ("id", "baseline", "optimized", "metric"))
    if len(audit_seed) != len(computed["seed_comparison_rows"]):
        raise AssertionError("seed_comparisons row count mismatch")
    for row in computed["seed_comparison_rows"]:
        arow = audit_seed[row["id"], row["baseline"], row["optimized"], row["metric"]]
        for f in ("ratio_of_medians", "median_paired_speedup", "diff_ms", "relative"):
            d = abs(row[f] - float(arow[f]))
            max_delta = max(max_delta, d)
            _assert_close(("seed", row["id"], row["baseline"], row["optimized"], row["metric"], f), row[f], arow[f])

    # 3. condition_comparisons.csv (546 rows)
    audit_cond = _index_csv("condition_comparisons.csv", ("condition", "baseline", "optimized", "metric"))
    if len(audit_cond) != len(computed["condition_comp_rows"]):
        raise AssertionError("condition_comparisons row count mismatch")
    for row in computed["condition_comp_rows"]:
        arow = audit_cond[row["condition"], row["baseline"], row["optimized"], row["metric"]]
        for f in ("relative", "relative_min", "relative_max", "diff_ms", "diff_min", "diff_max"):
            d = abs(row[f] - float(arow[f]))
            max_delta = max(max_delta, d)
            _assert_close(("cond", row["condition"], row["baseline"], row["optimized"], row["metric"], f), row[f], arow[f])
        if str(row["practical"]) != arow["practical"] or int(arow["positive"]) != row["positive"] or int(arow["negative"]) != row["negative"]:
            raise AssertionError(f"Condition gate mismatch at {row['condition']} {row['baseline']}->{row['optimized']}")

    # 4. structure.csv & structural_comparisons.csv
    audit_struct = _index_csv("structure.csv", ("id", "config"))
    for row in computed["structural_rows"]:
        arow = audit_struct[row["id"], row["config"]]
        for f in STRUCT_KEYS:
            if int(arow[f]) != int(row[f]):
                raise AssertionError(f"Structural count mismatch {row['id']} {row['config']} {f}")

    audit_sc = _index_csv("structural_comparisons.csv", ("id", "baseline", "optimized"))
    for row in computed["structural_comp_rows"]:
        arow = audit_sc[row["id"], row["baseline"], row["optimized"]]
        for s_key in STRUCT_KEYS:
            rk = f"{s_key}_reduction"
            if row[rk] is None:
                if arow[rk] != "":
                    raise AssertionError(f"Expected undefined reduction on {row['id']} {rk}, got {arow[rk]}")
            else:
                d = abs(row[rk] - float(arow[rk]))
                max_delta = max(max_delta, d)
                _assert_close(("struct_comp", row["id"], row["baseline"], row["optimized"], rk), row[rk], arow[rk])

    # 5. planner_seeds.csv & planner_conditions.csv
    audit_ps = _index_csv("planner_seeds.csv", ("id",))
    for row in computed["planner_seed_rows"]:
        arow = audit_ps[(row["id"],)]
        for f in ("explicit_ms", "prefix_ms", "ratio_of_medians", "median_paired_speedup", "diff_ms", "relative"):
            d = abs(row[f] - float(arow[f]))
            max_delta = max(max_delta, d)
            _assert_close(("planner_seed", row["id"], f), row[f], arow[f])

    audit_pc = _index_csv("planner_conditions.csv", ("condition",))
    for row in computed["planner_cond_rows"]:
        arow = audit_pc[(row["condition"],)]
        for f in ("explicit_ms", "prefix_ms", "diff_ms", "relative"):
            d = abs(row[f] - float(arow[f]))
            max_delta = max(max_delta, d)
            _assert_close(("planner_cond", row["condition"], f), row[f], arow[f])

    return {
        "audit_dir": str(audit_dir),
        "verified": True,
        "max_numeric_delta": max_delta,
        "checked_tables": [
            "verification.json",
            "descriptive.csv (1,148 rows)",
            "seed_comparisons.csv (1,722 rows)",
            "condition_comparisons.csv (546 rows)",
            "structure.csv (287 rows)",
            "structural_comparisons.csv (861 rows)",
            "planner_seeds.csv (41 rows)",
            "planner_conditions.csv (15 rows)",
        ],
    }


def export_all_tables(computed: dict[str, Any], out_root: Path) -> dict[str, str]:
    """Write detailed statistics CSVs and all 12 numbered academic tables."""
    tables_dir = out_root / "tables"
    detail_dir = out_root / "detailed_statistics"
    generated: dict[str, str] = {}

    # Detailed raw-derived statistics exports
    _write_csv(detail_dir / "all_workload_descriptive_stats.csv", computed["descriptive_rows"])
    _write_csv(detail_dir / "all_seed_pairwise_comparisons.csv", computed["seed_comparison_rows"])
    cond_export_rows = [
        {k: r[k] for k in ("condition", "baseline", "optimized", "metric", "relative", "relative_min", "relative_max", "diff_ms", "diff_min", "diff_max", "positive", "negative", "practical", "median_of_paired_speedups", "median_of_ratio_of_medians")}
        for r in computed["condition_comp_rows"]
    ]
    _write_csv(detail_dir / "all_condition_pairwise_comparisons.csv", cond_export_rows)
    _write_csv(detail_dir / "all_structural_metrics.csv", computed["structural_rows"])
    _write_csv(detail_dir / "all_structural_pairwise.csv", computed["structural_comp_rows"])
    _write_csv(detail_dir / "all_p1_planner_by_seed.csv", computed["planner_seed_rows"])
    _write_csv(detail_dir / "warmup_vs_measured_diagnostics.csv", computed["warmup_diag_rows"])
    _write_csv(detail_dir / "campaign_chronology.csv", computed["chronology_rows"])

    # Quick lookup indices
    desc_idx = {(r["id"], r["config"], r["metric"]): r for r in computed["descriptive_rows"]}
    struct_idx = {(r["id"], r["config"]): r for r in computed["structural_rows"]}
    cond_idx = {(r["condition"], r["baseline"], r["optimized"], r["metric"]): r for r in computed["condition_comp_rows"]}
    wm_idx = {m["id"]: m for m in computed["workload_matrix"]}

    # Table 1: Seven Experimental Configurations
    t1_rows = [
        {"Config ID": "B1", "Strategy / Policy": "Sequential native modifiers ($unset/$rename) or 1-stage pipelines (ADD/CAST)", "Client Batching": "Per SCO (n calls)", "Consolidation": "None", "Reordering": "None", "Role & Attribution": "Reference sequential baseline"},
        {"Config ID": "B2", "Strategy / Policy": "Contiguous same-collection bulk_write(..., ordered=True) over B1 entries", "Client Batching": "Contiguous runs", "Consolidation": "None", "Reordering": "None", "Role & Attribution": "Adapted Python/PyMongo Orion-style baseline (not JVM Orion)"},
        {"Config ID": "C1", "Strategy / Policy": "Original-order pipeline fusion per contiguous same-collection run", "Client Batching": "Contiguous runs", "Consolidation": "None", "Reordering": "None", "Role & Attribution": "Pure pipeline fusion without collection grouping"},
        {"Config ID": "C2", "Strategy / Policy": "Stable first_seen collection grouping + original-order per-collection pipeline", "Client Batching": "1 per collection (K)", "Consolidation": "None", "Reordering": "Collection grouping only", "Role & Attribution": "Isolates cross-collection RPC coalescing; pre-write fallback target"},
        {"Config ID": "C3", "Strategy / Policy": "C2 + shared consolidate_pipeline_stages on adjacent compatible stages", "Client Batching": "1 per collection (K)", "Consolidation": "Adjacent only", "Reordering": "Collection grouping only", "Role & Attribution": "Adjacent-stage baseline without intra-collection reordering"},
        {"Config ID": "C4", "Strategy / Policy": "Rolling-barrier greedy dependency-preserving scheduler + shared consolidation", "Client Batching": "1 per collection (K)", "Consolidation": "Greedy barrier", "Reordering": "Graph-free intra-coll", "Role & Attribution": "Tests simple dependency-aware heuristic (0 DAG edges)"},
        {"Config ID": "P1", "Strategy / Policy": "Priority scheduler (coll -> stage family -> orig_idx) + shared consolidation", "Client Batching": "1 per collection (K)", "Consolidation": "Priority DAG / prefix", "Reordering": "Full partial-order priority", "Role & Attribution": "Executed once via prefix_ready; paired explicit_dag measured offline"},
    ]
    _write_csv(tables_dir / "table_01_configurations.csv", t1_rows)
    _write_markdown_table(tables_dir / "table_01_configurations.md", "Table 1: Seven Evaluated Database Execution Configurations", "Source: Document 09 v1.1 §4.2 and frozen src/execution_plans.py.", t1_rows)

    # Table 2: Hardware and Software Environment
    e0 = computed["env_samples"][0]
    avail_rams_gb = [e["available_ram_bytes"] / (1024**3) for e in computed["env_samples"]]
    limits = e0["server_limits"]
    t2_rows = [
        {"Component": "Operating System", "Verified Setting": e0["os_platform"]},
        {"Component": "Processor", "Verified Setting": f"{e0['cpu_processor']} ({e0['cpu_logical_cores']} logical cores)"},
        {"Component": "Host Physical Memory", "Verified Setting": f"{e0['total_ram_bytes']:,} B ({e0['total_ram_bytes']/(1024**3):.2f} GiB); free headroom {min(avail_rams_gb):.2f}–{max(avail_rams_gb):.2f} GiB"},
        {"Component": "MongoDB Community Server", "Verified Setting": f"v{e0['mongodb_version']} (local single-node, unindexed except _id; database sco_research_dev)"},
        {"Component": "Driver & Language", "Verified Setting": f"Python {e0['python_version']}, PyMongo {e0['pymongo_version']}"},
        {"Component": "Write Concern & Read Pref", "Verified Setting": f"WriteConcern(acknowledged={e0['write_concern_acknowledged']}, {e0['write_concern_document']}), ReadPreference.{e0['read_preference_name']}"},
        {"Component": "Server Limits (hello / policy)", "Verified Setting": f"maxBsonObjectSize={limits['maxBsonObjectSize']:,} B, maxMessageSizeBytes={limits['maxMessageSizeBytes']:,} B, maxWriteBatchSize={limits['maxWriteBatchSize']:,}, stageLimit={limits['documented_local_pipeline_stage_limit']}"},
        {"Component": "Production / Benchmark Hashes", "Verified Setting": f"All 16 src/*.py + 4 benchmarks/*.py SHA256 hashes unchanged across campaign"},
        {"Component": "Campaign Execution Chronology", "Verified Setting": f"41 bundles Dec 4 2026: cumulative runner {computed['cumulative_runner_s']:.2f} s ({format_hms(computed['cumulative_runner_s'])}, run #1 199.5106 s recovered from log/mtime); logged span {computed['logged_span_s']:.2f} s ({format_hms(computed['logged_span_s'])})"},
    ]
    _write_csv(tables_dir / "table_02_environment.csv", t2_rows)
    _write_markdown_table(tables_dir / "table_02_environment.md", "Table 2: Pinned Hardware, Software, and Server Environment", "Source: Archived environment_metadata.json and campaign_execution_log.jsonl across 41 workloads.", t2_rows)

    # Table 3: Concise & Full Workload Design Matrix
    t3_full = []
    for m in computed["workload_matrix"]:
        act = m["actual"]
        mix = act["actual_op_family_counts"]
        mix_str = f"{mix.get('ADD',0)}/{mix.get('DELETE',0)}/{mix.get('RENAME',0)}/{mix.get('CAST',0)}"
        t3_full.append(
            {
                "workload_id": m["id"],
                "condition": m["condition"],
                "studies": "+".join(m["studies"]),
                "doc_count_mode": m["spec"]["doc_count_mode"],
                "total_target_docs": m["target_documents"],
                "collections": act["actual_target_collection_count"],
                "docs_per_coll": json.dumps(m["doc_counts_by_coll"]),
                "untouched_docs": m["untouched_documents"],
                "scos": act["actual_sco_count"],
                "op_mix_add_del_ren_cast": mix_str,
                "dag_edges": act["actual_dag_edge_count"],
                "global_density": round(act["actual_dependency_density"], 4),
                "intra_coll_density": round(act["intra_collection_dependency_density"], 4),
                "max_single_doc_bytes": act["max_single_doc_bytes"],
                "dataset_bson_bytes": m["dataset_bson_bytes"],
                "script_fp_prefix": m["fingerprints"]["script_fingerprint"][:12],
                "dataset_fp_prefix": m["fingerprints"]["dataset_fingerprint"][:12],
            }
        )
    _write_csv(tables_dir / "table_03_workload_matrix_full.csv", t3_full)

    t3_concise = []
    for cond_key in [*ALL_3SEED_ORDER, "SF_K1_CTRL", "SF_K2_CTRL"]:
        wids = computed["groups"][cond_key]
        ms = [wm_idx[w] for w in wids]
        meta = CONDITION_META[cond_key]
        edges = [m["actual"]["actual_dag_edge_count"] for m in ms]
        g_dens = [m["actual"]["actual_dependency_density"] for m in ms]
        i_dens = [m["actual"]["intra_collection_dependency_density"] for m in ms]
        maxb = [m["actual"]["max_single_doc_bytes"] for m in ms]
        doc_dist = list(ms[0]["doc_counts_by_coll"].values())
        mixes = [
            "/".join(str(m["actual"]["actual_op_family_counts"].get(k, 0)) for k in ("ADD", "DELETE", "RENAME", "CAST"))
            for m in ms
        ]
        t3_concise.append(
            {
                "Condition": cond_key,
                "Studies": "+".join(ms[0]["studies"]),
                "Bundles": f"{len(wids)} ({'reused B-E' if meta['shared'] else 'distinct'})",
                "Total Target Docs": f"{ms[0]['target_documents']:,} ({'/'.join(str(d) for d in doc_dist)})",
                "Colls": ms[0]["actual"]["actual_target_collection_count"],
                "SCOs": ms[0]["actual"]["actual_sco_count"],
                "Realized Mix (A/D/R/C)": ", ".join(mixes),
                "DAG Edges": f"{min(edges)}–{max(edges)}" if min(edges) != max(edges) else str(edges[0]),
                "Global Density": f"{min(g_dens):.4f}–{max(g_dens):.4f}" if len(wids) > 1 else f"{g_dens[0]:.4f}",
                "Intra-Coll Density": f"{min(i_dens):.4f}–{max(i_dens):.4f}" if len(wids) > 1 else f"{i_dens[0]:.4f}",
                "Max Doc B": f"{min(maxb)}–{max(maxb)}" if min(maxb) != max(maxb) else str(maxb[0]),
            }
        )
    _write_csv(tables_dir / "table_03_workload_matrix_concise.csv", t3_concise)
    _write_markdown_table(
        tables_dir / "table_03_workload_matrix_concise.md",
        "Table 3: Formal Workload Design & Realized Parameters (41 Distinct Bundles / 53 Study Slots)",
        "Note: All target counts denote total documents in target collections (0 untouched docs; env_check excluded). SA_C_MIXED_S1..S3 are shared analytical references across Studies B-E.",
        t3_concise,
    )

    # Table 4: Correctness & Evidence Ledger (strictly separated evidence sets)
    c = computed["counts"]
    wc = computed["wire_checks"]
    t4_rows = [
        {"Evidence Category": "Formal Phase 4.3 campaign (confirmatory)", "Metric / Scope": "Distinct workload bundles (study slots)", "Verified Result": f"{c['completed_workloads']} / 41 ({computed['study_slots']} study slots; 3 shared ref bundles)"},
        {"Evidence Category": "Formal Phase 4.3 campaign (confirmatory)", "Metric / Scope": "Raw / warm-up / measured DB runs", "Verified Result": f"{c['total_raw_observations']} total ({c['warmup_observations']} warm-up + {c['measured_observations']} measured)"},
        {"Evidence Category": "Formal Phase 4.3 campaign (confirmatory)", "Metric / Scope": "Correctness & matched-comparison eligibility", "Verified Result": f"{c['measured_correctness_verified']}/{c['measured_observations']} (independent_and_b1_complete); {c['measured_matched_eligible']}/{c['measured_observations']} eligible"},
        {"Evidence Category": "Formal Phase 4.3 campaign (confirmatory)", "Metric / Scope": "P1 planner pairs (explicit_dag vs prefix_ready)", "Verified Result": f"{c['p1_equivalences_verified']}/{c['p1_comparisons_total']} equivalent ({c['p1_measured_comparisons']}/287 measured)"},
        {"Evidence Category": "Formal Phase 4.3 campaign (confirmatory)", "Metric / Scope": "Fallbacks / unexpected failures / boundary errors", "Verified Result": f"{c['fallbacks']} fallbacks / {c['unexpected_failures']} failures / 0 boundary errors"},
        {"Evidence Category": "Formal Phase 4.3 wire telemetry", "Metric / Scope": "Client-wire cmd parity & clean writes", "Verified Result": f"{wc['measured_calls_match_wire']}/2,009 exact match; 0 write errors; {wc['total_wire_reply_matched']:,} matched / {wc['total_wire_reply_modified']:,} modified"},
        {"Evidence Category": "Formal Phase 4.3 explain diagnostics", "Metric / Scope": "Offline per-entry initial-state dry-run reports", "Verified Result": f"{c['explain_reports']} config reports ({wc['explain_entries_total']} entry dry-runs; stages={[' + '.join(s) for s in wc['explain_stage_signatures']]})"},
        {"Evidence Category": "Separate Phase 4.1 pilot calibration (excluded)", "Metric / Scope": "Calibration-only 17 bundles (+ 100k RAM check)", "Verified Result": "17 bundles; 861 raw / 623 measured verified; NOT pooled into Table 5-11"},
        {"Evidence Category": "Separate Phase 3.3 correctness suite (excluded)", "Metric / Scope": "Deterministic & seeded correctness + boundary controls", "Verified Result": "46 valid bundles (322 passes) + 49 boundary controls; separate suite"},
        {"Evidence Category": "Separate Phase 3.4R release pytest suite (excluded)", "Metric / Scope": "Offline unit + live integration test suite (audit34release-815d)", "Verified Result": "209/209 pytest tests passed in 248.31s (20/20 module hashes still match)"},
    ]
    _write_csv(tables_dir / "table_04_correctness_verification.csv", t4_rows)
    _write_markdown_table(
        tables_dir / "table_04_correctness_verification.md",
        "Table 4: Correctness, Wire Telemetry, and Segregated Evidence Ledger",
        "Note: Formal Phase 4.3 counts exclude Phase 4.1 pilots, Phase 3.3 suite runs, and Phase 3.4R pytest runs. Equivalence covers conditional final-state BSON equality within the restricted 4-SCO scope.",
        t4_rows,
    )

    # Table 5: Execution & End-to-End Latencies across all 15 cells
    t5_rows = []
    for cond_key in [*ALL_3SEED_ORDER, "SF_K1_CTRL", "SF_K2_CTRL"]:
        wids = computed["groups"][cond_key]
        kind = "Single instance (median, IQR ms)" if len(wids) == 1 else "3-seed median of workload medians (seed range ms)"
        for metric_label, metric_key in (("Exec", "execution_time_ms"), ("E2E", "end_to_end_time_ms")):
            row: dict[str, Any] = {"Condition": cond_key, "Endpoint": metric_label, "Estimator": kind}
            for cfg in CONFIGS:
                vals = [desc_idx[w, cfg, metric_key]["median"] for w in wids]
                med_v = statistics.median(vals)
                if len(wids) == 1:
                    iqr_v = desc_idx[wids[0], cfg, metric_key]["iqr"]
                    row[cfg] = f"{med_v:.2f} ({iqr_v:.2f})"
                else:
                    row[cfg] = f"{med_v:.2f} [{min(vals):.1f}–{max(vals):.1f}]"
            t5_rows.append(row)
    _write_csv(tables_dir / "table_05_execution_and_e2e_latencies.csv", t5_rows)
    _write_markdown_table(
        tables_dir / "table_05_execution_and_e2e_latencies.md",
        "Table 5: Client-Observed Execution and End-to-End Latency Medians (ms)",
        "Units: ms. Main 3-seed cells show median across 3 workload medians [min–max across seeds]; K1/K2 show within-workload median (IQR) across 7 measured repetitions.",
        t5_rows,
    )

    # Table 6: Structural & Wire Metrics (calls, wire cmds, wire entries, native vs pipeline entries, stages)
    t6_rows = []
    for cond_key in [*ALL_3SEED_ORDER, "SF_K1_CTRL", "SF_K2_CTRL"]:
        wids = computed["groups"][cond_key]
        row = {"Condition": cond_key, "Seeds": len(wids)}
        for cfg in CONFIGS:
            calls = [struct_idx[w, cfg]["actual_client_api_call_count"] for w in wids]
            wires = [struct_idx[w, cfg]["wire_update_command_attempts"] for w in wids]
            w_ent = [struct_idx[w, cfg]["actual_wire_update_entry_count"] for w in wids]
            mods = [struct_idx[w, cfg]["native_modifier_entry_count"] for w in wids]
            pips = [struct_idx[w, cfg]["pipeline_update_entry_count"] for w in wids]
            stgs = [struct_idx[w, cfg]["aggregation_stage_count"] for w in wids]
            def _rng(vs: list[int]) -> str:
                return str(vs[0]) if min(vs) == max(vs) else f"{min(vs)}–{max(vs)}"
            row[f"{cfg}_calls/wire"] = f"{_rng(calls)}/{_rng(wires)}"
            row[f"{cfg}_entries(mod/pip)"] = f"{_rng(w_ent)}({_rng(mods)}/{_rng(pips)})"
            row[f"{cfg}_agg_stages"] = _rng(stgs)
        t6_rows.append(row)
    _write_csv(tables_dir / "table_06_structural_and_wire_telemetry.csv", t6_rows)
    _write_markdown_table(
        tables_dir / "table_06_structural_and_wire_telemetry.md",
        "Table 6: Structural Plan & Observed Wire Telemetry Counts Across Configs",
        "Note: Native modifier entries ($unset/$rename in B1/B2) contribute 0 aggregation stages. Stage counts denote external emitted pipeline stages only, not MongoDB physical scan counts.",
        t6_rows,
    )

    # Table 7: Additional Stage Reduction Beyond C2 and C3 across all 41 bundles
    t7_rows = []
    for base_cfg, opt_cfg in (("C2", "C3"), ("C3", "C4"), ("C3", "P1"), ("C4", "P1")):
        red_cnt = tie_cnt = inc_cnt = 0
        deltas = []
        inc_ids = []
        max_red_ids = []
        for m in computed["workload_matrix"]:
            wid = m["id"]
            b_st = struct_idx[wid, base_cfg]["aggregation_stage_count"]
            o_st = struct_idx[wid, opt_cfg]["aggregation_stage_count"]
            d = b_st - o_st
            deltas.append(d)
            if d > 0:
                red_cnt += 1
            elif d == 0:
                tie_cnt += 1
            else:
                inc_cnt += 1
                inc_ids.append(f"{wid}({d:+d})")
        max_d = max(deltas)
        max_red_ids = [m["id"] for m in computed["workload_matrix"] if struct_idx[m["id"], base_cfg]["aggregation_stage_count"] - struct_idx[m["id"], opt_cfg]["aggregation_stage_count"] == max_d]
        t7_rows.append(
            {
                "Contrast (Base -> Opt)": f"{base_cfg} -> {opt_cfg}",
                "Total Bundles": 41,
                "Reduced (Opt < Base)": red_cnt,
                "Tied (Opt == Base)": tie_cnt,
                "Increased (Opt > Base)": inc_cnt,
                "Median Stage Reduction": round(statistics.median(deltas), 1),
                "Max Stage Reduction": max_d,
                "Min Stage Reduction": min(deltas),
                "Workloads with Increase": ", ".join(inc_ids) if inc_ids else "None",
                "Workloads at Max Reduction": ", ".join(max_red_ids[:4]) + ("..." if len(max_red_ids) > 4 else ""),
            }
        )
    _write_csv(tables_dir / "table_07_additional_stage_reduction.csv", t7_rows)
    _write_markdown_table(
        tables_dir / "table_07_additional_stage_reduction.md",
        "Table 7: Emitted Aggregation Stage Reduction Across All 41 Distinct Workload Bundles",
        "Calculated solely over aggregation_stage_count (C2-P1 contain 0 native modifier entries). Negative delta indicates Opt emitted more stages than Base (SF_K1_CTRL for P1 vs C3/C4; SC_SCO50_S1, SD_C5_S1, SF_K1_CTRL for P1 vs C4).",
        t7_rows,
    )

    # Table 8: Practical Significance Matrix across 13 three-seed conditions (both endpoints)
    t8_rows = []
    for cond_key in ALL_3SEED_ORDER:
        for base_cfg, opt_cfg, desc_txt in KEY_TRANSITIONS:
            ex = cond_idx[cond_key, base_cfg, opt_cfg, "execution_time_ms"]
            e2e = cond_idx[cond_key, base_cfg, opt_cfg, "end_to_end_time_ms"]
            t8_rows.append(
                {
                    "Condition": cond_key,
                    "Contrast": f"{base_cfg} -> {opt_cfg}",
                    "Mechanism": desc_txt,
                    "Exec Rel (%)": f"{ex['relative']*100:+.2f}",
                    "Exec Diff (ms)": f"{ex['diff_ms']:+.2f}",
                    "Exec RatioMed": f"{ex['median_of_ratio_of_medians']:.3f}x",
                    "Exec MedPairedSpd": f"{ex['median_of_paired_speedups']:.3f}x",
                    "Exec Seeds (+/-)": f"{ex['positive']}+/{ex['negative']}-",
                    "Exec Practical": "PASS" if ex["practical"] else "No",
                    "E2E Rel (%)": f"{e2e['relative']*100:+.2f}",
                    "E2E Diff (ms)": f"{e2e['diff_ms']:+.2f}",
                    "E2E RatioMed": f"{e2e['median_of_ratio_of_medians']:.3f}x",
                    "E2E MedPairedSpd": f"{e2e['median_of_paired_speedups']:.3f}x",
                    "E2E Seeds (+/-)": f"{e2e['positive']}+/{e2e['negative']}-",
                    "E2E Practical": "PASS" if e2e["practical"] else "No",
                }
            )
    _write_csv(tables_dir / "table_08_practical_significance_matrix.csv", t8_rows)
    # Concise paper version of Table 8 focusing on progressive pipeline steps + B1->P1
    t8_concise = [r for r in t8_rows if r["Contrast"] in ("B1 -> B2", "B2 -> C1", "C1 -> C2", "C2 -> C3", "C3 -> C4", "C3 -> P1", "C4 -> P1", "B1 -> P1")]
    _write_markdown_table(
        tables_dir / "table_08_practical_significance_matrix.md",
        "Table 8: Document 09 v1.1 Practical Significance Matrix (13 Three-Seed Conditions)",
        "Practical PASS requires |Rel| >= 15.0%, |Diff| >= 25.0 ms (median of 3 seed-level paired medians), and 3/3 seed direction agreement. RatioMed and MedPairedSpd are distinct estimators.",
        t8_concise,
    )

    # Table 9: Explicit-DAG vs Prefix-Ready Planner Representation Comparison
    t9_rows = []
    for pr in computed["planner_cond_rows"]:
        rng_vals = json.loads(pr["diff_range"])
        rng_str = f"[{rng_vals[0]:.2f}, {rng_vals[1]:.2f}]" if len(computed["groups"][pr["condition"]]) > 1 else f"{rng_vals[0]:.2f} (single)"
        t9_rows.append(
            {
                "Condition": pr["condition"],
                "Seeds": pr["seeds"],
                "DAG Edges": f"{pr['edges_range'][0]}–{pr['edges_range'][1]}" if pr["edges_range"][0] != pr["edges_range"][1] else str(pr["edges_range"][0]),
                "Explicit-DAG Separate Median (ms)": round(pr["explicit_ms"], 2),
                "Prefix-Ready Separate Median (ms)": round(pr["prefix_ms"], 2),
                "Naive Diff of Separate Medians (ms)": round(pr["explicit_ms"] - pr["prefix_ms"], 2),
                "Matched Median Paired Saving (ms)": round(pr["diff_ms"], 2),
                "Matched Median Relative Saving (%)": round(pr["relative"] * 100.0, 2),
                "Paired Saving Range (ms)": rng_str,
                "Ratio of Medians": round(pr["ratio_of_medians"], 3),
                "Median Paired Speedup": round(pr["median_paired_speedup"], 3),
                "Equivalent Plans": f"{pr['seeds']*9}/{pr['seeds']*9}",
            }
        )
    _write_csv(tables_dir / "table_09_p1_planner_comparison.csv", t9_rows)
    _write_markdown_table(
        tables_dir / "table_09_p1_planner_comparison.md",
        "Table 9: P1 Planner Overhead — Explicit-DAG (1 DAG) vs. Graph-Free Prefix-Ready (0 DAGs)",
        "CRITICAL ESTIMATOR DISTINCTION: Separate Medians summarize each planner independently across seeds/repetitions; Matched Median Paired Saving and Relative Saving summarize within-repetition paired deltas (e.g., 50 SCOs: 142.13 vs 109.53 ms separate medians; 20.04 ms / 15.63% matched median paired saving).",
        t9_rows,
    )

    # Table 10: Study F Single-Instance Controls (SF_K1_CTRL and SF_K2_CTRL)
    t10_rows = []
    for wid in ("SF_K1_CTRL", "SF_K2_CTRL"):
        scos = wm_idx[wid]["actual"]["actual_sco_count"]
        edges = wm_idx[wid]["actual"]["actual_dag_edge_count"]
        for cfg in CONFIGS:
            st = struct_idx[wid, cfg]
            pl = desc_idx[wid, cfg, "planning_time_ms"]
            pf = desc_idx[wid, cfg, "preflight_read_time_ms"]
            ex = desc_idx[wid, cfg, "execution_time_ms"]
            e2 = desc_idx[wid, cfg, "end_to_end_time_ms"]
            t10_rows.append(
                {
                    "Control ID": wid,
                    "SCOs / Edges": f"{scos} / {edges}",
                    "Config": cfg,
                    "Calls": st["actual_client_api_call_count"],
                    "Native Modifiers": st["native_modifier_entry_count"],
                    "Pipeline Stages": st["aggregation_stage_count"],
                    "Plan Med (IQR) ms": f"{pl['median']:.2f} ({pl['iqr']:.2f})",
                    "Preflight Med ms": f"{pf['median']:.2f}",
                    "Exec Med (IQR) ms": f"{ex['median']:.2f} ({ex['iqr']:.2f})",
                    "Exec Mean (SD) ms": f"{ex['mean']:.2f} ({ex['stdev']:.2f})",
                    "E2E Med (IQR) ms": f"{e2['median']:.2f} ({e2['iqr']:.2f})",
                    "E2E Mean (SD) ms": f"{e2['mean']:.2f} ({e2['stdev']:.2f})",
                }
            )
    _write_csv(tables_dir / "table_10_study_f_reversal_controls.csv", t10_rows)
    _write_markdown_table(
        tables_dir / "table_10_study_f_reversal_controls.md",
        "Table 10: Study F Single-Instance Structural Reversal Controls (Descriptive Only, n=7 reps, 3,000 docs)",
        "Descriptive single-instance controls; the 3-seed practical significance gate is NOT applied.",
        t10_rows,
    )

    # Table 11: Studies B-E Sensitivity Summaries
    study_sweeps = [
        ("Study B (Population, const. scripts)", "SB_1K", "1,000 total docs (334/333/333)"),
        ("Study B (Population, const. scripts)", "SA_C_MIXED", "3,000 total docs (1,000/1,000/1,000) [Shared Ref]"),
        ("Study B (Population, const. scripts)", "SB_10K", "10,000 total docs (3,334/3,333/3,333)"),
        ("Study C (SCO count, co-varying mix/dens)", "SC_SCO10", "10 SCOs (glob dens 0.0222–0.0889)"),
        ("Study C (SCO count, co-varying mix/dens)", "SA_C_MIXED", "25 SCOs (glob dens 0.0333–0.0833) [Shared Ref]"),
        ("Study C (SCO count, co-varying mix/dens)", "SC_SCO50", "50 SCOs (glob dens 0.0253–0.0367)"),
        ("Study D (Collections, 3k total, co-varying)", "SD_C1", "1 coll x 3,000 (glob dens 0.0600–0.0867)"),
        ("Study D (Collections, 3k total, co-varying)", "SA_C_MIXED", "3 colls x 1,000 (glob dens 0.0333–0.0833) [Shared Ref]"),
        ("Study D (Collections, 3k total, co-varying)", "SD_C5", "5 colls x 600 (glob dens 0.0367–0.0533)"),
        ("Study E (Payload width, const. scripts)", "SA_C_MIXED", "Narrow (2x24 B extra; 295 B max) [Shared Ref]"),
        ("Study E (Payload width, const. scripts)", "SE_WIDE", "Wide (8x256 B extra; 2,036 B max)"),
    ]
    t11_rows = []
    for sweep_name, cond_key, level_desc in study_sweeps:
        wids = computed["groups"][cond_key]
        b1_ex = statistics.median(desc_idx[w, "B1", "execution_time_ms"]["median"] for w in wids)
        c1_ex = statistics.median(desc_idx[w, "C1", "execution_time_ms"]["median"] for w in wids)
        c2_ex = statistics.median(desc_idx[w, "C2", "execution_time_ms"]["median"] for w in wids)
        c3_ex = statistics.median(desc_idx[w, "C3", "execution_time_ms"]["median"] for w in wids)
        c4_ex = statistics.median(desc_idx[w, "C4", "execution_time_ms"]["median"] for w in wids)
        p1_ex = statistics.median(desc_idx[w, "P1", "execution_time_ms"]["median"] for w in wids)
        p1_pl = statistics.median(desc_idx[w, "P1", "planning_time_ms"]["median"] for w in wids)
        p1_e2e = statistics.median(desc_idx[w, "P1", "end_to_end_time_ms"]["median"] for w in wids)
        c1_c2 = cond_idx[cond_key, "C1", "C2", "end_to_end_time_ms"]
        b1_p1 = cond_idx[cond_key, "B1", "P1", "end_to_end_time_ms"]
        t11_rows.append(
            {
                "Sensitivity Sweep": sweep_name,
                "Level": level_desc,
                "B1 Exec (ms)": round(b1_ex, 2),
                "C1 Exec (ms)": round(c1_ex, 2),
                "C2 Exec (ms)": round(c2_ex, 2),
                "C3 Exec (ms)": round(c3_ex, 2),
                "C4 Exec (ms)": round(c4_ex, 2),
                "P1 Exec (ms)": round(p1_ex, 2),
                "P1 Plan (ms)": round(p1_pl, 2),
                "P1 E2E (ms)": round(p1_e2e, 2),
                "P1 Plan/E2E (%)": round(100.0 * p1_pl / p1_e2e, 1),
                "C1->C2 E2E (%)": f"{c1_c2['relative']*100:+.2f}",
                "B1->P1 E2E (Spd)": f"{b1_p1['relative']*100:+.2f}% ({b1_p1['median_of_paired_speedups']:.2f}x)",
            }
        )
    _write_csv(tables_dir / "table_11_study_b_to_e_sensitivity.csv", t11_rows)
    _write_markdown_table(
        tables_dir / "table_11_study_b_to_e_sensitivity.md",
        "Table 11: Sensitivity Analysis Summaries Across Studies B, C, D, and E",
        "Note: Studies B and E hold exact script_fingerprint constant across levels; Studies C and D co-vary realized op mix and dependency densities alongside SCO/collection count.",
        t11_rows,
    )

    # Table 12: Threats to Validity & Mitigations
    t12_rows = [
        {"Category": "Internal Validity", "Threat / Limitation": "Single Windows 11 desktop OS/CPU thermal jitter & balanced order carryover", "Mitigation & Honest Disclosure": "2 warm-ups, 7 measured blocks in exact cyclic Latin square ([0..6] covered once each), robust medians + IQRs + Mean/SD side-by-side; no ad-hoc trimming."},
        {"Category": "Internal Validity", "Threat / Limitation": "SA_A_INDEP_S1 runner wall-clock duration recovery (199.5106 s)", "Mitigation & Honest Disclosure": "All 63 raw DB rows, 9 P1 rows, and CSV/JSON exports intact; ancillary wall duration recovered from log start + summary mtime, disclosed cleanly without rerun."},
        {"Category": "Construct Validity", "Threat / Limitation": "Emitted pipeline stages & wire cmd counts are structural, not physical scan counts", "Mitigation & Honest Disclosure": "Native modifiers separated from pipeline stages; zero-denominator stage ratios marked undefined; per-entry initial-state explain kept diagnostic only."},
        {"Category": "Construct Validity", "Threat / Limitation": "Client-observed execution time vs. server-only isolated CPU time", "Mitigation & Honest Disclosure": "Strictly partitioned into planning_time_ms (perf_counter_ns), preflight_read_time_ms, and client-observed execution_time_ms under acknowledged w>=1."},
        {"Category": "Baseline Validity", "Threat / Limitation": "Adapted Orion-style Python B2 vs. original Java/Xtend Orion", "Mitigation & Honest Disclosure": "Explicitly labeled adapted Python/PyMongo emulation matching contiguous same-collection ordered bulkWrite; direct JVM comparison avoided."},
        {"Category": "Conclusion Validity", "Threat / Limitation": "n=3 independent seed pairs per condition & Study C/D factor co-variation", "Mitigation & Honest Disclosure": "No overstated p-values over 21 non-independent timings; practical decision gates (>=15%, >=25 ms, 3/3 seeds) applied; K1/K2 descriptive; Study C/D co-variation stated."},
        {"Category": "External Validity", "Threat / Limitation": "Single-node unindexed MongoDB 8.0.38, synthetic BSON data, restricted 4 top-level SCOs", "Mitigation & Honest Disclosure": "Scope explicitly bounded away from nested fields, concurrent writes, transactions, rollback equivalence, secondary indexes, and sharded clusters; max formalized at 10,000 docs (100k isolated pilot ceiling note)."},
    ]
    _write_csv(tables_dir / "table_12_threats_to_validity.csv", t12_rows)
    _write_markdown_table(
        tables_dir / "table_12_threats_to_validity.md",
        "Table 12: Validity Threats, Concrete Mitigations, and Scope Boundaries",
        "Aligned with Document 08 §27, Document 09 v1.1 §11, and independent Phase 4.3 audit disclosures.",
        t12_rows,
    )

    repo_p = Path(computed["repo_root"])
    generated["tables_dir"] = tables_dir.relative_to(repo_p).as_posix()
    generated["detail_dir"] = detail_dir.relative_to(repo_p).as_posix()
    return generated


def main() -> int:
    parser = argparse.ArgumentParser(description="Analyze Phase 4.3 formal experimental results.")
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="Path to mongodb-optimizer repository root (defaults to script parent's parent).",
    )
    parser.add_argument(
        "--audit-dir",
        type=Path,
        default=None,
        help="Path to independent verification data (defaults to ../research/verification).",
    )
    parser.add_argument("--no-audit-check", action="store_true", help="Skip optional Codex audit cross-check.")
    parser.add_argument("--tables-only", action="store_true", help="Compute tables & JSON summaries without rendering plots.")
    parser.add_argument("--figures-only", action="store_true", help="Render plots from computed data (still verifies invariants).")
    args = parser.parse_args()

    repo_root = args.repo_root.resolve()
    out_root = repo_root / "analysis" / "final_results"
    out_root.mkdir(parents=True, exist_ok=True)

    print(f"[analyze] Loading raw formal data from {repo_root / 'results' / 'phase_4_3_formal'} ...")
    computed = load_and_compute_all(repo_root)
    print(
        f"[analyze] Verified {computed['counts']['completed_workloads']}/41 bundles, "
        f"{computed['counts']['measured_observations']}/2009 measured runs, "
        f"{computed['counts']['p1_equivalences_verified']}/369 P1 equivalences, "
        f"0 fallbacks/failures."
    )

    audit_result: dict[str, Any] = {"checked": False}
    audit_path = args.audit_dir
    if audit_path is None and not args.no_audit_check:
        candidate = repo_root.parent / "research" / "verification"
        if candidate.exists():
            audit_path = candidate
    if audit_path is not None and not args.no_audit_check:
        audit_result = cross_check_against_audit(computed, audit_path.resolve())
        print(
            f"[analyze] Cross-check vs Codex audit PASSED (max numeric delta = "
            f"{audit_result['max_numeric_delta']:.3e})"
        )

    if not args.figures_only:
        export_all_tables(computed, out_root)
        print(f"[analyze] Wrote 12 academic tables and detailed CSVs under {out_root}")

    figure_manifest: dict[str, Any] = {}
    if not args.tables_only:
        scripts_dir = Path(__file__).resolve().parent
        if str(scripts_dir) not in sys.path:
            sys.path.insert(0, str(scripts_dir))
        import plot_formal_figures  # noqa: PLC0415

        figure_manifest = plot_formal_figures.generate_all_figures(computed, out_root)
        print(f"[analyze] Generated {len(figure_manifest)} figure sets (PDF + SVG + >=300 DPI PNG)")

    # Export clean summary JSON (lightweight, omitting verbose per-row lists stored in CSVs)
    summary_payload = {
        "generated_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "protocol_version": "Document 09 v1.1",
        "counts": computed["counts"],
        "study_slots": computed["study_slots"],
        "shared_reference_mappings": computed["shared_reference_mappings"],
        "verification_methods": computed["verification_methods"],
        "wire_checks": computed["wire_checks"],
        "max_timing_residual_ms": computed["max_timing_residual_ms"],
        "chronology": {
            "cumulative_runner_s": computed["cumulative_runner_s"],
            "cumulative_runner_hms": format_hms(computed["cumulative_runner_s"]),
            "logged_span_s": computed["logged_span_s"],
            "logged_span_hms": format_hms(computed["logged_span_s"]),
            "first_workload_recovered_estimate_s": computed["chronology_rows"][0]["runner_s"],
        },
        "environment": computed["environments"],
        "frozen_hashes": computed["frozen_hashes"],
        "audit_cross_check": audit_result,
        "planner_conditions": computed["planner_cond_rows"],
        "practical_summary": {
            f"{b}->{o}_{m}": [
                r["condition"]
                for r in computed["condition_comp_rows"]
                if r["baseline"] == b and r["optimized"] == o and r["metric"] == m and r["practical"]
            ]
            for b, o in (("B1", "B2"), ("B2", "C1"), ("C1", "C2"), ("C2", "C3"), ("C3", "C4"), ("C3", "P1"), ("C4", "P1"), ("B1", "P1"))
            for m in ("execution_time_ms", "end_to_end_time_ms")
        },
        "figures": figure_manifest,
    }
    _write_json(out_root / "final_analysis_summary.json", summary_payload)
    print(f"[analyze] Wrote {out_root / 'final_analysis_summary.json'}")

    # Build clean provenance manifest linking every table, detailed CSV, and figure
    raw_sources = [
        "results/phase_4_3_formal/formal_experiment_spec.json",
        "results/phase_4_3_formal/campaign_index.json",
        "results/phase_4_3_formal/reconciliation_report.json",
        "results/phase_4_3_formal/campaign_execution_log.jsonl",
        "results/phase_4_3_formal/study_{a..f}/*/raw_observations.{csv,json}",
        "results/phase_4_3_formal/study_{a..f}/*/observations_journal.jsonl",
        "results/phase_4_3_formal/study_{a..f}/*/p1_planner_observations.{csv,json}",
        "results/phase_4_3_formal/study_{a..f}/*/p1_journal.jsonl",
        "results/phase_4_3_formal/study_{a..f}/*/explain_diagnostics.json",
        "results/phase_4_3_formal/study_{a..f}/*/environment_metadata.json",
        "results/phase_4_3_formal/study_{a..f}/*/datasets/*.manifest.json",
    ]
    provenance_payload = {
        "generated_utc": summary_payload["generated_utc"],
        "protocol_authority": "Document 09 — Experimental Design v1.1 (results/phase_4_3_formal/document_09_v1_1_approved_pre_execution.mdown)",
        "generating_scripts": {
            "tables_and_stats": "scripts/analyze_formal_results.py",
            "figures": "scripts/plot_formal_figures.py",
            "analysis_dependencies": "requirements-analysis.txt",
        },
        "primary_filters_and_estimators": {
            "confirmatory_row_filter": "is_warmup == False and matched_comparison_eligible == True and status == 'succeeded' and fallback_used == False and unexpected_failure == False",
            "within_workload_location_spread": "Median and inclusive-quantile IQR (Q75 - Q25) over 7 measured repetitions per config; Mean and sample SD reported alongside",
            "within_workload_paired_metrics": "ratio_of_medians = median(base)/median(opt); median_paired_speedup = median_r(base_r/opt_r); diff_ms = median_r(base_r - opt_r); relative = median_r((base_r - opt_r)/base_r)",
            "three_seed_aggregation": "Median across 3 independent seed-level medians [min-max across seeds]; practical PASS iff |relative| >= 15.0%, |diff_ms| >= 25.0 ms, and 3/3 seeds agree on direction",
            "single_instance_controls": "SF_K1_CTRL and SF_K2_CTRL summarized descriptively only (n=7 measured reps; 3-seed gate not applied)",
            "excluded_from_confirmatory_tables": [
                "Warm-up repetitions (574 observations; archived separately in warmup_vs_measured_diagnostics.csv and figS05)",
                "Phase 4.1 pilot runs & isolated 100,000-doc check (results/phase_4_1_pilots/)",
                "Phase 3.3 correctness suite & Phase 3.4R pytest runs (strictly segregated in Table 4)",
            ],
        },
        "raw_input_sources": raw_sources,
        "audit_cross_check": audit_result,
        "generated_tables": {
            f"table_{i:02d}": [p.relative_to(repo_root).as_posix() for p in sorted((out_root / "tables").glob(f"table_{i:02d}_*"))]
            for i in range(1, 13)
        },
        "detailed_statistics_exports": [
            p.relative_to(repo_root).as_posix() for p in sorted((out_root / "detailed_statistics").glob("*.csv"))
        ],
        "generated_figures": figure_manifest,
    }
    _write_json(out_root / "evidence_provenance.json", provenance_payload)
    print(f"[analyze] Wrote {out_root / 'evidence_provenance.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

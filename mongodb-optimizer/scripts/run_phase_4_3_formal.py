"""Phase 4.3 formal controlled research experiments orchestrator & reconciliation suite.

Executes the exact 41-workload experimental matrix specified in Document 09 v1.1
using unmodified approved Phase 3 production (`src/*.py`) and benchmark
(`benchmarks/*.py`) modules. Supports safe per-study sequential execution,
resume-safe skipping of verified completed runs, preflight RAM/DB/hash gating,
JSONL/CSV/JSON reconciliation, and Document 09 v1.1 descriptive analysis.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
import csv
from datetime import datetime, timezone
import gc
import json
import math
from pathlib import Path
import shutil
import statistics
import sys
import time
import zipfile
from typing import Any, Sequence

from pymongo import MongoClient

ROOT = Path(__file__).resolve().parents[1]
DBMS_ROOT = ROOT.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmarks.runner import (  # noqa: E402
    ACTIVE_SEVEN_CONFIGS,
    BenchmarkRunConfig,
    BenchmarkRunner,
    _memory_info_bytes,
)
from benchmarks.workload_generator import (  # noqa: E402
    WorkloadFamily,
    WorkloadSpec,
    build_k1_control_spec,
    build_k2_control_spec,
    generate_benchmark_workload,
    load_workload_bson_bundle,
    verify_workload_bundle_consistency,
)
from scripts.run_phase_4_1_pilots import (  # noqa: E402
    _collect_resource_snapshot,
    _dir_size_bytes,
    verify_phase3_freeze_hashes,
)
from src.execution_plans import MigrationConfig, P1Representation  # noqa: E402

FORMAL_ROOT = ROOT / "results" / "phase_4_3_formal"
SPEC_PATH = FORMAL_ROOT / "formal_experiment_spec.json"
EXEC_LOG_PATH = FORMAL_ROOT / "campaign_execution_log.jsonl"
CAMPAIGN_INDEX_PATH = FORMAL_ROOT / "campaign_index.json"
RECONCILE_PATH = FORMAL_ROOT / "reconciliation_report.json"
ANALYSIS_PATH = FORMAL_ROOT / "formal_preliminary_analysis.json"
DOC09_SOURCE = DBMS_ROOT / "research" / "Document 09 — Experimental Design.mdown"
DOC09_SNAPSHOT = FORMAL_ROOT / "document_09_v1_1_approved_pre_execution.mdown"
PHASE42_CHECKPOINT_ZIP = DBMS_ROOT / "checkpoints" / "phase_4_2_approved_design_checkpoint.zip"

DEFAULT_MONGO_URI = "mongodb://127.0.0.1:27017"
DEFAULT_DATABASE = "sco_research_dev"
MIN_FREE_RAM_BYTES = 1 * 1024**3  # Strict 1.0 GiB requirement per Document 09 §12
MIN_FREE_DISK_BYTES = 2 * 1024**3

PRIMARY_SEEDS: tuple[tuple[int, int], ...] = ((5101, 5201), (5102, 5202), (5103, 5203))
STUDY_ORDER: tuple[str, ...] = ("A", "B", "C", "D", "E", "F")


def _build_41_spec_entries() -> list[dict[str, Any]]:
    """Construct the exact 41 unique Document 09 v1.1 formal specifications in study order."""
    items: list[dict[str, Any]] = []
    ord_seed_counter = 4301

    def add_item(
        *,
        study: str,
        study_slug: str,
        spec: WorkloadSpec,
        shared_with_studies: Sequence[str] = (),
        role: str = "",
    ) -> None:
        nonlocal ord_seed_counter
        items.append(
            {
                "execution_index": len(items) + 1,
                "study": study,
                "study_slug": study_slug,
                "workload_id": spec.workload_id,
                "shared_with_studies": list(shared_with_studies),
                "ordering_seed": ord_seed_counter,
                "role": role,
                "spec": spec,
            }
        )
        ord_seed_counter += 1

    # Study A: 6 families x 3 predetermined seed pairs = 18 unique bundles
    fam_defs = [
        ("SA_A_INDEP", WorkloadFamily.INDEPENDENT, None, "Max reordering freedom"),
        ("SA_B_CHAIN", WorkloadFamily.DEPENDENCY_CHAINS, None, "Neutral reordering/consol control"),
        ("SA_C_MIXED", WorkloadFamily.MIXED_DEPENDENCIES, 0.45, "Shared 3k/25-SCO/3-coll/narrow reference"),
        ("SA_D_MULTI", WorkloadFamily.MULTI_COLLECTION_INTERLEAVED, None, "Interleaved C1 split vs C2..P1"),
        ("SA_E_ADJ", WorkloadFamily.ADJACENT_FRIENDLY, None, "Neutral reordering control beyond C3"),
        ("SA_F_LIMIT", WorkloadFamily.LIMITED_CONSOLIDATION, None, "Neutral RENAME-barrier control beyond C2"),
    ]
    for prefix, fam, dep, role in fam_defs:
        for s_idx, (ds, ws) in enumerate(PRIMARY_SEEDS, start=1):
            shared = ("B", "C", "D", "E") if prefix == "SA_C_MIXED" else ()
            add_item(
                study="A",
                study_slug="study_a",
                spec=WorkloadSpec.create(
                    workload_id=f"{prefix}_S{s_idx}",
                    family=fam,
                    dataset_seed=ds,
                    workload_seed=ws,
                    doc_count_mode="total",
                    requested_doc_count=3_000,
                    requested_collection_count=3,
                    requested_sco_count=25,
                    requested_dependency_density=dep,
                    requested_multi_attr_width=2,
                    requested_initial_field_count=8,
                    requested_extra_payload_fields=2,
                    requested_payload_string_bytes=24,
                    missing_field_proportion=0.10,
                    null_field_proportion=0.10,
                    database_name=DEFAULT_DATABASE,
                    description=f"Formal Study A ({prefix}, seed pair {s_idx}).",
                ),
                shared_with_studies=shared,
                role=role,
            )

    # Study B: Document scalability (1k, 10k) reusing Study A SA_C_MIXED_S1..S3 at 3k -> 6 new
    for tag, n_docs in (("1K", 1_000), ("10K", 10_000)):
        for s_idx, (ds, ws) in enumerate(PRIMARY_SEEDS, start=1):
            add_item(
                study="B",
                study_slug="study_b",
                spec=WorkloadSpec.create(
                    workload_id=f"SB_{tag}_S{s_idx}",
                    family=WorkloadFamily.MIXED_DEPENDENCIES,
                    dataset_seed=ds,
                    workload_seed=ws,
                    doc_count_mode="total",
                    requested_doc_count=n_docs,
                    requested_collection_count=3,
                    requested_sco_count=25,
                    requested_dependency_density=0.45,
                    requested_multi_attr_width=2,
                    requested_initial_field_count=8,
                    requested_extra_payload_fields=2,
                    requested_payload_string_bytes=24,
                    missing_field_proportion=0.10,
                    null_field_proportion=0.10,
                    database_name=DEFAULT_DATABASE,
                    description=f"Formal Study B ({n_docs} total docs, seed pair {s_idx}).",
                ),
                role=f"Doc scale {n_docs} sharing exact script with SA_C_MIXED_S{s_idx}",
            )

    # Study C: SCO count sensitivity (10, 50) reusing Study A SA_C_MIXED_S1..S3 at 25 -> 6 new
    for sco_cnt in (10, 50):
        for s_idx, (ds, ws) in enumerate(PRIMARY_SEEDS, start=1):
            add_item(
                study="C",
                study_slug="study_c",
                spec=WorkloadSpec.create(
                    workload_id=f"SC_SCO{sco_cnt}_S{s_idx}",
                    family=WorkloadFamily.MIXED_DEPENDENCIES,
                    dataset_seed=ds,
                    workload_seed=ws,
                    doc_count_mode="total",
                    requested_doc_count=3_000,
                    requested_collection_count=3,
                    requested_sco_count=sco_cnt,
                    requested_dependency_density=0.45,
                    requested_multi_attr_width=2,
                    requested_initial_field_count=8,
                    requested_extra_payload_fields=2,
                    requested_payload_string_bytes=24,
                    missing_field_proportion=0.10,
                    null_field_proportion=0.10,
                    database_name=DEFAULT_DATABASE,
                    description=f"Formal Study C ({sco_cnt} SCOs, seed pair {s_idx}).",
                ),
                role=f"SCO sensitivity {sco_cnt} vs 25 vs 50",
            )

    # Study D: Collection count sensitivity (1, 5) reusing Study A SA_C_MIXED_S1..S3 at 3 -> 6 new
    for colls in (1, 5):
        for s_idx, (ds, ws) in enumerate(PRIMARY_SEEDS, start=1):
            add_item(
                study="D",
                study_slug="study_d",
                spec=WorkloadSpec.create(
                    workload_id=f"SD_C{colls}_S{s_idx}",
                    family=WorkloadFamily.MIXED_DEPENDENCIES,
                    dataset_seed=ds,
                    workload_seed=ws,
                    doc_count_mode="total",
                    requested_doc_count=3_000,
                    requested_collection_count=colls,
                    requested_sco_count=25,
                    requested_dependency_density=0.45,
                    requested_multi_attr_width=2,
                    requested_initial_field_count=8,
                    requested_extra_payload_fields=2,
                    requested_payload_string_bytes=24,
                    missing_field_proportion=0.10,
                    null_field_proportion=0.10,
                    database_name=DEFAULT_DATABASE,
                    description=f"Formal Study D ({colls} colls, 3000 total docs, seed pair {s_idx}).",
                ),
                role=f"Collection sensitivity {colls} colls @ 3,000 total docs",
            )

    # Study E: Payload-width sensitivity (wide) reusing Study A SA_C_MIXED_S1..S3 as narrow -> 3 new
    for s_idx, (ds, ws) in enumerate(PRIMARY_SEEDS, start=1):
        add_item(
            study="E",
            study_slug="study_e",
            spec=WorkloadSpec.create(
                workload_id=f"SE_WIDE_S{s_idx}",
                family=WorkloadFamily.MIXED_DEPENDENCIES,
                dataset_seed=ds,
                workload_seed=ws,
                doc_count_mode="total",
                requested_doc_count=3_000,
                requested_collection_count=3,
                requested_sco_count=25,
                requested_dependency_density=0.45,
                requested_multi_attr_width=2,
                requested_initial_field_count=8,
                requested_extra_payload_fields=8,
                requested_payload_string_bytes=256,
                missing_field_proportion=0.10,
                null_field_proportion=0.10,
                database_name=DEFAULT_DATABASE,
                description=f"Formal Study E (wide 8x256B payload, seed pair {s_idx}).",
            ),
            role=f"Wide payload sharing exact script with SA_C_MIXED_S{s_idx}",
        )

    # Study F: Structural reversal controls K1 & K2 -> 2 new
    add_item(
        study="F",
        study_slug="study_f",
        spec=build_k1_control_spec(
            workload_id="SF_K1_CTRL",
            dataset_seed=5104,
            doc_count=3_000,
        ),
        role="Single-instance K1 structural control (C4=4 vs P1=5 stages)",
    )
    add_item(
        study="F",
        study_slug="study_f",
        spec=build_k2_control_spec(
            workload_id="SF_K2_CTRL",
            dataset_seed=5105,
            doc_count=3_000,
        ),
        role="Single-instance K2 structural control (P1=5 vs C4=6 stages)",
    )

    return items


def init_formal_spec_and_archive() -> dict[str, Any]:
    """Archive pre-execution Document 09 v1.1 and build deterministic formal_experiment_spec.json."""
    verify_phase3_freeze_hashes()
    FORMAL_ROOT.mkdir(parents=True, exist_ok=True)

    # Archive approved pre-execution Document 09 v1.1 snapshot & checkpoint
    if DOC09_SOURCE.is_file():
        if not DOC09_SNAPSHOT.exists():
            DOC09_SNAPSHOT.write_text(DOC09_SOURCE.read_text(encoding="utf-8"), encoding="utf-8")
        if not PHASE42_CHECKPOINT_ZIP.exists():
            PHASE42_CHECKPOINT_ZIP.parent.mkdir(parents=True, exist_ok=True)
            with zipfile.ZipFile(PHASE42_CHECKPOINT_ZIP, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                zf.write(DOC09_SOURCE, f"research/{DOC09_SOURCE.name}")
                zf.write(
                    ROOT / "results" / "phase_4_1_pilots" / "phase3_freeze_provenance.json",
                    "mongodb-optimizer/results/phase_4_1_pilots/phase3_freeze_provenance.json",
                )

    entries = _build_41_spec_entries()
    assert len(entries) == 41

    serialized_entries: list[dict[str, Any]] = []
    ref_scripts: dict[int, str] = {}
    for entry in entries:
        spec: WorkloadSpec = entry["spec"]
        w = generate_benchmark_workload(spec)
        if w.actual_metrics.feasibility_status != "feasible":
            raise RuntimeError(
                f"Workload {spec.workload_id} failed offline feasibility screen: "
                f"{w.actual_metrics.feasibility_status} ({w.actual_metrics.feasibility_notes})"
            )
        if spec.workload_id.startswith("SA_C_MIXED_S"):
            ref_scripts[int(spec.workload_id[-1])] = w.script_fingerprint
        out_rel = Path(entry["study_slug"]) / spec.workload_id.lower()
        serialized_entries.append(
            {
                "execution_index": entry["execution_index"],
                "study": entry["study"],
                "study_slug": entry["study_slug"],
                "workload_id": spec.workload_id,
                "shared_with_studies": entry["shared_with_studies"],
                "ordering_seed": entry["ordering_seed"],
                "role": entry["role"],
                "relative_output_dir": str(out_rel).replace("\\", "/"),
                "spec": spec.to_dict(),
                "expected_script_fingerprint": w.script_fingerprint,
                "expected_dataset_fingerprint": w.dataset_fingerprint,
                "expected_workload_fingerprint": w.workload_fingerprint,
                "expected_actual_metrics": w.actual_metrics.to_dict(),
            }
        )
        del w
        gc.collect()

    # Verify exact script fingerprints for Study B & Study E against Study A Mixed
    for item in serialized_entries:
        wid = item["workload_id"]
        if wid.startswith(("SB_", "SE_WIDE_")):
            s_idx = int(wid[-1])
            if item["expected_script_fingerprint"] != ref_scripts[s_idx]:
                raise RuntimeError(f"Script fingerprint mismatch for {wid} vs SA_C_MIXED_S{s_idx}")

    spec_doc = {
        "schema_version": "phase_4_3_formal_spec_v1_1",
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "document_09_version": "1.1",
        "document_09_snapshot": str(DOC09_SNAPSHOT),
        "phase_4_2_checkpoint_zip": str(PHASE42_CHECKPOINT_ZIP),
        "runner_settings": {
            "mongo_uri": DEFAULT_MONGO_URI,
            "database_name": DEFAULT_DATABASE,
            "configs": [c.value for c in ACTIVE_SEVEN_CONFIGS],
            "p1_execution_representation": P1Representation.PREFIX_READY.value,
            "measure_both_p1_representations": True,
            "warmup_repetitions": 2,
            "measured_repetitions": 7,
            "ordering_mode": "balanced_seeded",
            "collect_explain_diagnostics": True,
            "include_fault_injected_fallback_control": False,
            "save_workload_bson_bundles": True,
            "collection_prefix": "p43",
        },
        "shared_reference_mappings": {
            "B": ["SA_C_MIXED_S1", "SA_C_MIXED_S2", "SA_C_MIXED_S3"],
            "C": ["SA_C_MIXED_S1", "SA_C_MIXED_S2", "SA_C_MIXED_S3"],
            "D": ["SA_C_MIXED_S1", "SA_C_MIXED_S2", "SA_C_MIXED_S3"],
            "E": ["SA_C_MIXED_S1", "SA_C_MIXED_S2", "SA_C_MIXED_S3"],
        },
        "planned_counts": {
            "distinct_workload_bundles": len(serialized_entries),
            "warmup_observations": len(serialized_entries) * 2 * 7,
            "measured_observations": len(serialized_entries) * 7 * 7,
            "total_database_observations": len(serialized_entries) * 9 * 7,
            "p1_planner_comparisons": len(serialized_entries) * 9,
            "p1_warmup_comparisons": len(serialized_entries) * 2,
            "p1_measured_comparisons": len(serialized_entries) * 7,
            "p1_planner_builds": len(serialized_entries) * 9 * 2,
            "explain_reports": len(serialized_entries) * 7,
        },
        "workloads": serialized_entries,
    }
    SPEC_PATH.write_text(json.dumps(spec_doc, indent=2), encoding="utf-8")
    print(f"Wrote formal spec: {SPEC_PATH} ({len(serialized_entries)} workloads)")
    return spec_doc


def _append_log(event: dict[str, Any]) -> None:
    FORMAL_ROOT.mkdir(parents=True, exist_ok=True)
    with EXEC_LOG_PATH.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(event) + "\n")


def _verify_bundle_pair_bool(
    bson_path: Path, man_path: Path, expected_workload_fp: str | None = None
) -> tuple[bool, str | None, str | None]:
    """Verify `.bson` + `.manifest.json` pair via verify_workload_bundle_consistency."""
    try:
        gw = verify_workload_bundle_consistency(bson_path, man_path)
        s_fp = gw.script_fingerprint
        w_fp = gw.workload_fingerprint
        del gw
        gc.collect()
        if expected_workload_fp is not None and w_fp != expected_workload_fp:
            return False, s_fp, f"workload_fingerprint {w_fp} != expected {expected_workload_fp}"
        return True, s_fp, None
    except Exception as exc:
        return False, None, f"{type(exc).__name__}: {exc}"


def _check_already_completed_dir(out_dir: Path, entry: dict[str, Any]) -> bool:
    """Return True strictly if output directory holds a completely verified passed bundle."""
    if not out_dir.exists() or not any(out_dir.iterdir()):
        return False
    sum_path = out_dir / "summary_report.json"
    meta_path = out_dir / "formal_run_meta.json"
    wid = entry["workload_id"]
    bson_path = out_dir / "datasets" / f"{wid}.bson"
    man_path = out_dir / "datasets" / f"{wid}.manifest.json"
    if not (sum_path.is_file() and meta_path.is_file() and bson_path.is_file() and man_path.is_file()):
        raise RuntimeError(
            f"Refusing to overwrite incomplete/unexpected non-empty directory: {out_dir}"
        )
    summary = json.loads(sum_path.read_text(encoding="utf-8"))
    if summary.get("experiment_status") != "completed" or not summary.get("verdict", {}).get("passed"):
        raise RuntimeError(
            f"Refusing to overwrite directory with non-completed status ({summary.get('experiment_status')}): {out_dir}"
        )
    ok, _, err = _verify_bundle_pair_bool(
        bson_path, man_path, expected_workload_fp=entry["expected_workload_fingerprint"]
    )
    if not ok:
        raise RuntimeError(f"Saved BSON/manifest failed verification in {out_dir}: {err}")
    return True


def _preflight_workload_gate(mongo_uri: str, db_name: str, wid: str) -> dict[str, Any]:
    """Enforce frozen hashes, clean DB state, disk space, and >= 1.0 GiB free RAM."""
    hash_info = verify_phase3_freeze_hashes()
    disk = shutil.disk_usage(ROOT)
    if disk.free < MIN_FREE_DISK_BYTES:
        raise RuntimeError(f"Insufficient free disk before {wid}: {disk.free / (1024**3):.2f} GiB < 2.0 GiB")

    # Check RAM with brief GC pause retry if host hovers slightly below 1.0 GiB
    avail_ram = 0
    for attempt in range(4):
        gc.collect()
        _, avail_now = _memory_info_bytes()
        avail_ram = avail_now or 0
        if avail_ram >= MIN_FREE_RAM_BYTES:
            break
        if attempt < 3:
            time.sleep(5.0)
    if avail_ram < MIN_FREE_RAM_BYTES:
        raise RuntimeError(
            f"Free host RAM below mandatory 1.0 GiB threshold before {wid}: "
            f"{avail_ram / (1024**3):.4f} GiB available."
        )

    client: MongoClient[dict[str, Any]] = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    try:
        client.admin.command("ping")
        db = client[db_name]
        colls = sorted(db.list_collection_names())
        if colls != ["env_check"]:
            raise RuntimeError(
                f"Dirty sco_research_dev state before {wid}: expected ['env_check'], found {colls}"
            )
        snap = _collect_resource_snapshot(db)
    finally:
        client.close()

    return {
        "hashes_verified": hash_info["verified"],
        "disk_free_bytes": disk.free,
        "resource_snapshot": snap,
    }


def _spec_from_dict(d: dict[str, Any]) -> WorkloadSpec:
    return WorkloadSpec.create(
        workload_id=d["workload_id"],
        family=WorkloadFamily(d["family"]),
        dataset_seed=int(d["dataset_seed"]),
        workload_seed=int(d["workload_seed"]),
        doc_count_mode=d["doc_count_mode"],
        requested_doc_count=int(d["requested_doc_count"]),
        requested_collection_count=int(d["requested_collection_count"]),
        requested_sco_count=int(d["requested_sco_count"]),
        requested_op_mix=d["requested_op_mix"],
        requested_dependency_density=d["requested_dependency_density"],
        requested_multi_attr_width=int(d["requested_multi_attr_width"]),
        requested_initial_field_count=int(d["requested_initial_field_count"]),
        requested_extra_payload_fields=int(d["requested_extra_payload_fields"]),
        requested_payload_string_bytes=int(d["requested_payload_string_bytes"]),
        missing_field_proportion=float(d["missing_field_proportion"]),
        null_field_proportion=float(d["null_field_proportion"]),
        include_untouched_collection=bool(d["include_untouched_collection"]),
        database_name=d["database_name"],
        boundary_mode=d["boundary_mode"],
        description=d["description"],
    )


def execute_study_batch(studies: Sequence[str]) -> None:
    if not SPEC_PATH.is_file():
        raise FileNotFoundError(f"Run --stage init_spec before executing studies: {SPEC_PATH}")
    spec_doc = json.loads(SPEC_PATH.read_text(encoding="utf-8"))
    settings = spec_doc["runner_settings"]
    study_set = set(studies)

    target_entries = [e for e in spec_doc["workloads"] if e["study"] in study_set]
    target_entries.sort(key=lambda x: x["execution_index"])

    print(f"Starting Formal Batch for studies {sorted(study_set)}: {len(target_entries)} workloads")
    for pos, entry in enumerate(target_entries, start=1):
        wid = entry["workload_id"]
        out_dir = FORMAL_ROOT / entry["relative_output_dir"]

        if _check_already_completed_dir(out_dir, entry):
            print(f"[{pos}/{len(target_entries)}] {wid} already verified completed -> skipping safely")
            _append_log(
                {
                    "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                    "event": "skipped_already_completed",
                    "study": entry["study"],
                    "workload_id": wid,
                    "output_dir": str(out_dir),
                }
            )
            continue

        pre = _preflight_workload_gate(settings["mongo_uri"], settings["database_name"], wid)
        spec_obj = _spec_from_dict(entry["spec"])

        t_gen0 = time.perf_counter()
        workload = generate_benchmark_workload(spec_obj)
        t_gen1 = time.perf_counter()

        if workload.script_fingerprint != entry["expected_script_fingerprint"]:
            raise RuntimeError(f"Generated script_fingerprint mismatch for {wid}")
        if workload.dataset_fingerprint != entry["expected_dataset_fingerprint"]:
            raise RuntimeError(f"Generated dataset_fingerprint mismatch for {wid}")
        if workload.workload_fingerprint != entry["expected_workload_fingerprint"]:
            raise RuntimeError(f"Generated workload_fingerprint mismatch for {wid}")

        exp_id = f"p43_{wid.lower()}"
        cfg = BenchmarkRunConfig(
            experiment_id=exp_id,
            mongo_uri=settings["mongo_uri"],
            database_name=settings["database_name"],
            configs=ACTIVE_SEVEN_CONFIGS,
            p1_execution_representation=P1Representation(settings["p1_execution_representation"]),
            measure_both_p1_representations=bool(settings["measure_both_p1_representations"]),
            warmup_repetitions=int(settings["warmup_repetitions"]),
            measured_repetitions=int(settings["measured_repetitions"]),
            ordering_mode=settings["ordering_mode"],
            ordering_seed=int(entry["ordering_seed"]),
            collect_explain_diagnostics=bool(settings["collect_explain_diagnostics"]),
            include_fault_injected_fallback_control=bool(settings["include_fault_injected_fallback_control"]),
            save_workload_bson_bundles=bool(settings["save_workload_bson_bundles"]),
            collection_prefix=settings["collection_prefix"],
            output_dir=str(out_dir),
        )

        started_utc = datetime.now(timezone.utc).isoformat()
        _append_log(
            {
                "timestamp_utc": started_utc,
                "event": "workload_started",
                "execution_index": entry["execution_index"],
                "study": entry["study"],
                "workload_id": wid,
                "ordering_seed": entry["ordering_seed"],
                "resource_before": pre["resource_snapshot"],
            }
        )

        t_run0 = time.perf_counter()
        result = BenchmarkRunner(cfg).run([workload], boundary_specs=())
        t_run1 = time.perf_counter()
        finished_utc = datetime.now(timezone.utc).isoformat()

        client_post: MongoClient[dict[str, Any]] = MongoClient(
            settings["mongo_uri"], serverSelectionTimeoutMS=5000
        )
        try:
            res_after = _collect_resource_snapshot(client_post[settings["database_name"]])
        finally:
            client_post.close()

        bson_path = out_dir / "datasets" / f"{wid}.bson"
        manifest_path = out_dir / "datasets" / f"{wid}.manifest.json"
        bundle_ok, _, bundle_err = _verify_bundle_pair_bool(
            bson_path, manifest_path, expected_workload_fp=entry["expected_workload_fingerprint"]
        )

        run_meta = {
            "execution_index": entry["execution_index"],
            "study": entry["study"],
            "workload_id": wid,
            "experiment_id": exp_id,
            "started_utc": started_utc,
            "finished_utc": finished_utc,
            "workload_generation_s": round(t_gen1 - t_gen0, 4),
            "runner_wall_s": round(t_run1 - t_run0, 4),
            "experiment_status": result.experiment_status,
            "pre_existing_collections_preserved": result.pre_existing_collections_preserved,
            "stray_runner_collections": list(result.stray_runner_collections),
            "post_database_collections": list(result.post_database_collections),
            "dataset_bson_bytes": bson_path.stat().st_size if bson_path.is_file() else 0,
            "output_dir_total_bytes": _dir_size_bytes(out_dir),
            "bundle_consistency_valid": bundle_ok,
            "bundle_consistency_error": bundle_err,
            "ordering_seed": entry["ordering_seed"],
            "resource_before": pre["resource_snapshot"],
            "resource_after": res_after,
        }
        (out_dir / "formal_run_meta.json").write_text(json.dumps(run_meta, indent=2), encoding="utf-8")
        _append_log(
            {
                "timestamp_utc": finished_utc,
                "event": "workload_finished",
                **{k: run_meta[k] for k in (
                    "execution_index", "study", "workload_id", "experiment_status",
                    "runner_wall_s", "dataset_bson_bytes", "bundle_consistency_valid"
                )},
            }
        )

        print(
            f"[{pos}/{len(target_entries)}] Study {entry['study']} | {wid}: "
            f"status={result.experiment_status} wall={run_meta['runner_wall_s']}s "
            f"bson_ok={run_meta['bundle_consistency_valid']} "
            f"avail_ram={res_after['host_avail_ram_gb']}GB"
        )

        if (
            result.experiment_status != "completed"
            or not result.pre_existing_collections_preserved
            or result.stray_runner_collections
            or not bundle_ok
        ):
            raise RuntimeError(
                f"Stopping campaign immediately per failure policy on {wid}: "
                f"status={result.experiment_status}, preserved={result.pre_existing_collections_preserved}, "
                f"stray={result.stray_runner_collections}, bundle_ok={bundle_ok}, bundle_err={bundle_err}"
            )

        del workload, result
        gc.collect()


def _quantile(sorted_vals: Sequence[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    pos = (len(sorted_vals) - 1) * q
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return float(sorted_vals[lo])
    return float(sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (pos - lo))


def _dist(vals: Sequence[float]) -> dict[str, Any]:
    clean = [float(v) for v in vals if v is not None]
    if not clean:
        return {"n": 0}
    s = sorted(clean)
    med = statistics.median(s)
    mean = statistics.mean(s)
    sd = statistics.stdev(s) if len(s) >= 2 else 0.0
    q25 = _quantile(s, 0.25)
    q75 = _quantile(s, 0.75)
    return {
        "n": len(s),
        "median": round(med, 4),
        "mean": round(mean, 4),
        "stdev": round(sd, 4),
        "iqr": round(q75 - q25, 4),
        "q25": round(q25, 4),
        "q75": round(q75, 4),
        "min": round(s[0], 4),
        "max": round(s[-1], 4),
        "cv_pct": round(100.0 * sd / mean, 2) if mean > 0 else None,
        "iqr_pct_of_median": round(100.0 * (q75 - q25) / med, 2) if med > 0 else None,
    }


def _norm_csv_cell(v: str) -> str:
    return v


def reconcile_and_analyze() -> dict[str, Any]:
    """Reconcile all raw/journal/CSV/JSON/BSON records and produce Document 09 v1.1 analysis."""
    spec_doc = json.loads(SPEC_PATH.read_text(encoding="utf-8"))
    hash_check = verify_phase3_freeze_hashes()

    client: MongoClient[dict[str, Any]] = MongoClient(DEFAULT_MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        db_colls = sorted(client[DEFAULT_DATABASE].list_collection_names())
    finally:
        client.close()

    completed_workloads = 0
    total_raw = 0
    total_warmups = 0
    total_measured = 0
    total_measured_correct = 0
    total_measured_matched = 0
    total_fallbacks = 0
    total_unexpected_failures = 0
    total_p1_pairs = 0
    total_p1_warmup = 0
    total_p1_measured = 0
    total_p1_eq = 0
    total_explain_reports = 0
    total_wall_s = 0.0
    total_bson_bytes = 0
    total_dir_bytes = 0

    unique_run_ids: set[str] = set()
    verification_methods: dict[str, int] = defaultdict(int)
    reconciliation_errors: list[str] = []
    index_entries: list[dict[str, Any]] = []
    workload_summaries: dict[str, Any] = {}

    for entry in spec_doc["workloads"]:
        wid = entry["workload_id"]
        out_dir = FORMAL_ROOT / entry["relative_output_dir"]
        if not (out_dir / "summary_report.json").is_file():
            reconciliation_errors.append(f"Missing summary_report.json for {wid}")
            continue

        completed_workloads += 1
        summary = json.loads((out_dir / "summary_report.json").read_text(encoding="utf-8"))
        run_meta = json.loads((out_dir / "formal_run_meta.json").read_text(encoding="utf-8"))
        raw_rows = json.loads((out_dir / "raw_observations.json").read_text(encoding="utf-8"))
        p1_rows = json.loads((out_dir / "p1_planner_observations.json").read_text(encoding="utf-8"))
        bnd_rows = json.loads((out_dir / "boundary_observations.json").read_text(encoding="utf-8"))
        explains = json.loads((out_dir / "explain_diagnostics.json").read_text(encoding="utf-8"))
        manifests = json.loads((out_dir / "workload_manifests.json").read_text(encoding="utf-8"))

        # Verify saved .bson & .manifest.json bundle integrity
        bson_path = out_dir / "datasets" / f"{wid}.bson"
        man_path = out_dir / "datasets" / f"{wid}.manifest.json"
        b_ok, s_fp, b_err = _verify_bundle_pair_bool(
            bson_path, man_path, expected_workload_fp=entry["expected_workload_fingerprint"]
        )
        if not b_ok:
            reconciliation_errors.append(f"{wid}: BSON/manifest check failed: {b_err}")
        elif s_fp != entry["expected_script_fingerprint"]:
            reconciliation_errors.append(f"{wid}: script_fingerprint mismatch")

        # Verify CSV vs JSON row count & run_id identity
        with (out_dir / "raw_observations.csv").open("r", encoding="utf-8", newline="") as fh:
            csv_rows = list(csv.DictReader(fh))
        if len(csv_rows) != len(raw_rows):
            reconciliation_errors.append(f"{wid}: CSV row count {len(csv_rows)} != JSON {len(raw_rows)}")
        for cr, jr in zip(csv_rows, raw_rows):
            if cr["run_id"] != jr["run_id"]:
                reconciliation_errors.append(f"{wid}: CSV vs JSON run_id mismatch {cr['run_id']} != {jr['run_id']}")

        # Verify JSONL finalized journal parity with raw_observations.json
        j_final: dict[str, dict[str, Any]] = {}
        for line in (out_dir / "observations_journal.jsonl").read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            ev = json.loads(line)
            if ev.get("event") in ("observation_recorded", "observation_finalized"):
                rec = ev["record"]
                j_final[rec["run_id"]] = rec
        if len(j_final) != len(raw_rows):
            reconciliation_errors.append(f"{wid}: journal run count {len(j_final)} != JSON {len(raw_rows)}")
        for jr in raw_rows:
            jrec = j_final.get(jr["run_id"])
            if jrec != jr:
                reconciliation_errors.append(f"{wid}: journal vs JSON mismatch on {jr['run_id']}")

        # Row-level checks & order-position Latin-square checks
        m_rows = [r for r in raw_rows if not r["is_warmup"]]
        w_rows = [r for r in raw_rows if r["is_warmup"]]
        total_raw += len(raw_rows)
        total_warmups += len(w_rows)
        total_measured += len(m_rows)
        total_explain_reports += len(explains)
        total_p1_pairs += len(p1_rows)
        total_p1_warmup += sum(1 for r in p1_rows if r["is_warmup"])
        total_p1_measured += sum(1 for r in p1_rows if not r["is_warmup"])
        total_p1_eq += sum(1 for r in p1_rows if r["representations_equivalent"])
        total_wall_s += float(run_meta["runner_wall_s"])
        total_bson_bytes += int(run_meta["dataset_bson_bytes"])
        total_dir_bytes += int(run_meta["output_dir_total_bytes"])

        if bnd_rows:
            reconciliation_errors.append(f"{wid}: unexpected {len(bnd_rows)} boundary rows")
        if summary.get("experiment_status") != "completed":
            reconciliation_errors.append(f"{wid}: status={summary.get('experiment_status')}")

        for r in raw_rows:
            if r["run_id"] in unique_run_ids:
                reconciliation_errors.append(f"Duplicate run_id: {r['run_id']}")
            unique_run_ids.add(r["run_id"])
            if r["requested_config"] != r["actual_config"]:
                reconciliation_errors.append(f"{wid} {r['run_id']}: requested != actual")
            if r["fallback_used"]:
                total_fallbacks += 1
            if r["unexpected_failure"]:
                total_unexpected_failures += 1
            if r["status"] == "applied":
                t_sum = (r["planning_time_ms"] or 0.0) + (r["preflight_read_time_ms"] or 0.0) + (r["execution_time_ms"] or 0.0)
                if abs((r["end_to_end_time_ms"] or 0.0) - t_sum) > 1e-3:
                    reconciliation_errors.append(f"{wid} {r['run_id']}: e2e arithmetic mismatch")

        for r in m_rows:
            verification_methods[r["verification_method"]] += 1
            if r["correctness_verified"]:
                total_measured_correct += 1
            if r["matched_comparison_eligible"]:
                total_measured_matched += 1

        # Verify 7-position Latin square per config
        by_cfg_m: dict[str, list[dict[str, Any]]] = defaultdict(list)
        by_cfg_w: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in m_rows:
            by_cfg_m[r["requested_config"]].append(r)
        for r in w_rows:
            by_cfg_w[r["requested_config"]].append(r)

        cfg_stats: dict[str, Any] = {}
        for mcfg in ACTIVE_SEVEN_CONFIGS:
            cname = mcfg.value
            c_m = sorted(by_cfg_m.get(cname, []), key=lambda x: x["repetition_index"])
            c_w = sorted(by_cfg_w.get(cname, []), key=lambda x: x["repetition_index"])
            positions = sorted(r["execution_order_position"] for r in c_m)
            if positions != [0, 1, 2, 3, 4, 5, 6]:
                reconciliation_errors.append(f"{wid} {cname}: order positions {positions} != [0..6]")
            r0 = c_m[0]
            cfg_stats[cname] = {
                "n_measured": len(c_m),
                "n_matched": sum(1 for r in c_m if r["matched_comparison_eligible"]),
                "n_correct": sum(1 for r in c_m if r["correctness_verified"]),
                "structural": {
                    "planned_client_call_count": r0["planned_client_call_count"],
                    "actual_client_api_call_count": r0["actual_client_api_call_count"],
                    "wire_update_command_attempts": r0["wire_update_command_attempts"],
                    "actual_wire_update_entry_count": r0["actual_wire_update_entry_count"],
                    "native_modifier_entry_count": r0["native_modifier_entry_count"],
                    "pipeline_update_entry_count": r0["pipeline_update_entry_count"],
                    "aggregation_stages_before_consolidation": r0["aggregation_stages_before_consolidation"],
                    "aggregation_stage_count": r0["aggregation_stage_count"],
                    "aggregation_stages_eliminated": r0["aggregation_stages_eliminated"],
                    "displaced_occurrence_count": r0["displaced_occurrence_count"],
                    "wire_reply_docs_matched": r0["wire_reply_docs_matched"],
                    "wire_reply_docs_modified": r0["wire_reply_docs_modified"],
                    "explain_total_docs_examined": r0["explain_total_docs_examined"],
                    "explain_n_would_modify": r0["explain_n_would_modify"],
                },
                "planning_time_ms": _dist([r["planning_time_ms"] for r in c_m]),
                "preflight_read_time_ms": _dist([r["preflight_read_time_ms"] for r in c_m]),
                "execution_time_ms": _dist([r["execution_time_ms"] for r in c_m]),
                "end_to_end_time_ms": _dist([r["end_to_end_time_ms"] for r in c_m]),
                "warmup_exec_ms": [round(r["execution_time_ms"], 4) for r in c_w],
                "per_rep_exec_ms": {r["repetition_index"]: r["execution_time_ms"] for r in c_m if r["matched_comparison_eligible"]},
                "per_rep_e2e_ms": {r["repetition_index"]: r["end_to_end_time_ms"] for r in c_m if r["matched_comparison_eligible"]},
            }

        p1_m = [r for r in p1_rows if not r["is_warmup"]]
        p1_dag_ms = [r["explicit_dag_planning_time_ms"] for r in p1_m]
        p1_pref_ms = [r["prefix_ready_planning_time_ms"] for r in p1_m]
        p1_pairs = {
            "n_measured_pairs": len(p1_m),
            "all_equivalent": all(r["representations_equivalent"] for r in p1_rows),
            "dag_nodes": p1_m[0]["explicit_dag_node_count"] if p1_m else None,
            "dag_edges": p1_m[0]["explicit_dag_edge_count"] if p1_m else None,
            "explicit_dag_ms": _dist(p1_dag_ms),
            "prefix_ready_ms": _dist(p1_pref_ms),
            "paired_diff_ms_med": round(
                statistics.median(d - p for d, p in zip(p1_dag_ms, p1_pref_ms)), 4
            ) if p1_dag_ms else None,
            "paired_rel_reduction_med": round(
                statistics.median((d - p) / d for d, p in zip(p1_dag_ms, p1_pref_ms) if d > 0), 4
            ) if p1_dag_ms else None,
        }

        workload_summaries[wid] = {
            "study": entry["study"],
            "shared_with_studies": entry["shared_with_studies"],
            "role": entry["role"],
            "spec": entry["spec"],
            "actual_metrics": manifests[0]["actual_metrics"] if manifests else {},
            "fingerprints": manifests[0]["fingerprints"] if manifests else {},
            "runner_wall_s": run_meta["runner_wall_s"],
            "dataset_bson_bytes": run_meta["dataset_bson_bytes"],
            "output_dir_total_bytes": run_meta["output_dir_total_bytes"],
            "configs": cfg_stats,
            "p1_representation": p1_pairs,
        }
        index_entries.append(
            {
                "execution_index": entry["execution_index"],
                "study": entry["study"],
                "workload_id": wid,
                "shared_with_studies": entry["shared_with_studies"],
                "output_dir": str(out_dir),
                "bson_path": str(bson_path),
                "manifest_path": str(man_path),
                "experiment_status": summary["experiment_status"],
                "measured_matched": sum(1 for r in m_rows if r["matched_comparison_eligible"]),
                "p1_equivalent": p1_pairs["all_equivalent"],
                "runner_wall_s": run_meta["runner_wall_s"],
                "dataset_bson_bytes": run_meta["dataset_bson_bytes"],
            }
        )

    # Pairwise study analysis (Document 09 v1.1 practical decision rules)
    def analyze_3seed_cell(cell_name: str, wids: Sequence[str], pairs_to_check: Sequence[tuple[str, str]]) -> dict[str, Any]:
        assert len(wids) == 3, cell_name
        ws_list = [workload_summaries[wid] for wid in wids]
        cfg_table = {}
        for c in [mc.value for mc in ACTIVE_SEVEN_CONFIGS]:
            cfg_table[c] = {
                "exec_med_across_seeds": round(statistics.median(w["configs"][c]["execution_time_ms"]["median"] for w in ws_list), 4),
                "exec_med_range": [round(min(w["configs"][c]["execution_time_ms"]["median"] for w in ws_list), 4), round(max(w["configs"][c]["execution_time_ms"]["median"] for w in ws_list), 4)],
                "e2e_med_across_seeds": round(statistics.median(w["configs"][c]["end_to_end_time_ms"]["median"] for w in ws_list), 4),
                "plan_med_across_seeds": round(statistics.median(w["configs"][c]["planning_time_ms"]["median"] for w in ws_list), 4),
                "calls_range": [min(w["configs"][c]["structural"]["planned_client_call_count"] for w in ws_list), max(w["configs"][c]["structural"]["planned_client_call_count"] for w in ws_list)],
                "wire_cmds_range": [min(w["configs"][c]["structural"]["wire_update_command_attempts"] for w in ws_list), max(w["configs"][c]["structural"]["wire_update_command_attempts"] for w in ws_list)],
                "stages_range": [min(w["configs"][c]["structural"]["aggregation_stage_count"] for w in ws_list), max(w["configs"][c]["structural"]["aggregation_stage_count"] for w in ws_list)],
            }

        pair_res = {}
        for base_c, opt_c in pairs_to_check:
            for metric_key, per_rep_field in (("exec", "per_rep_exec_ms"), ("e2e", "per_rep_e2e_ms")):
                seed_rels: list[float] = []
                seed_diffs: list[float] = []
                seed_med_pair_spd: list[float] = []
                seed_ratio_meds: list[float] = []
                for w in ws_list:
                    b_reps = w["configs"][base_c][per_rep_field]
                    o_reps = w["configs"][opt_c][per_rep_field]
                    common_r = sorted(set(b_reps) & set(o_reps))
                    rels = [(b_reps[r] - o_reps[r]) / b_reps[r] for r in common_r if b_reps[r] > 0]
                    diffs = [b_reps[r] - o_reps[r] for r in common_r]
                    spds = [b_reps[r] / o_reps[r] for r in common_r if o_reps[r] > 0]
                    med_b = statistics.median(b_reps[r] for r in common_r)
                    med_o = statistics.median(o_reps[r] for r in common_r)
                    seed_rels.append(statistics.median(rels))
                    seed_diffs.append(statistics.median(diffs))
                    seed_med_pair_spd.append(statistics.median(spds))
                    seed_ratio_meds.append(med_b / med_o if med_o > 0 else 0.0)

                agg_rel = statistics.median(seed_rels)
                agg_diff = statistics.median(seed_diffs)
                pos_cnt = sum(1 for x in seed_rels if x > 0)
                neg_cnt = sum(1 for x in seed_rels if x < 0)
                dir_consistent = (pos_cnt == 3) or (neg_cnt == 3)
                practically_meaningful = bool(
                    abs(agg_rel) >= 0.15 and abs(agg_diff) >= 25.0 and dir_consistent
                )
                direction = (
                    "improvement" if agg_rel > 0 and practically_meaningful
                    else ("degradation" if agg_rel < 0 and practically_meaningful else "below_practical_threshold")
                )

                # Structural percentages per seed
                call_reds = []
                stage_reds = []
                for w in ws_list:
                    bc = w["configs"][base_c]["structural"]["planned_client_call_count"]
                    oc = w["configs"][opt_c]["structural"]["planned_client_call_count"]
                    call_reds.append(((bc - oc) / bc) * 100.0 if bc > 0 else None)
                    bs = w["configs"][base_c]["structural"]["aggregation_stage_count"]
                    os_cnt = w["configs"][opt_c]["structural"]["aggregation_stage_count"]
                    if base_c in ("B1", "B2") or opt_c in ("B1", "B2"):
                        stage_reds.append(None)  # Do not mix native modifier base into pipeline stage %
                    else:
                        stage_reds.append(((bs - os_cnt) / bs) * 100.0 if bs > 0 else None)

                pair_res[f"{opt_c}_vs_{base_c}_{metric_key}"] = {
                    "seed_median_rel_improvements": [round(x, 4) for x in seed_rels],
                    "aggregate_relative_improvement": round(agg_rel, 4),
                    "aggregate_relative_improvement_pct": round(agg_rel * 100.0, 2),
                    "seed_median_paired_diff_ms": [round(x, 4) for x in seed_diffs],
                    "aggregate_paired_diff_ms": round(agg_diff, 4),
                    "median_of_paired_speedups": round(statistics.median(seed_med_pair_spd), 4),
                    "median_of_ratio_of_medians": round(statistics.median(seed_ratio_meds), 4),
                    "seed_directional_counts": {"pos": pos_cnt, "neg": neg_cnt},
                    "directional_3_of_3": dir_consistent,
                    "practically_meaningful": practically_meaningful,
                    "classification": direction,
                    "call_reduction_pct_across_seeds": [round(x, 2) if x is not None else None for x in call_reds],
                    "stage_reduction_pct_across_seeds": [round(x, 2) if x is not None else None for x in stage_reds],
                }
        return {"cell": cell_name, "workload_ids": list(wids), "configs": cfg_table, "comparisons": pair_res}

    key_pairs = [
        ("B1", "B2"), ("B1", "C1"), ("B1", "C2"), ("B1", "P1"),
        ("B2", "C2"), ("B2", "P1"),
        ("C1", "C2"), ("C2", "C3"), ("C3", "C4"), ("C3", "P1"), ("C4", "P1"),
    ]
    cell_defs = [
        ("Study_A_Independent", "Study A — Independent", ["SA_A_INDEP_S1", "SA_A_INDEP_S2", "SA_A_INDEP_S3"]),
        ("Study_A_DepChains", "Study A — Dependency Chains", ["SA_B_CHAIN_S1", "SA_B_CHAIN_S2", "SA_B_CHAIN_S3"]),
        ("Study_A_Mixed_Ref", "Study A — Mixed (Shared Reference)", ["SA_C_MIXED_S1", "SA_C_MIXED_S2", "SA_C_MIXED_S3"]),
        ("Study_A_MultiColl", "Study A — Multi-Collection Interleaved", ["SA_D_MULTI_S1", "SA_D_MULTI_S2", "SA_D_MULTI_S3"]),
        ("Study_A_AdjFriendly", "Study A — Adjacent-Friendly", ["SA_E_ADJ_S1", "SA_E_ADJ_S2", "SA_E_ADJ_S3"]),
        ("Study_A_LimitedConsol", "Study A — Limited Consolidation", ["SA_F_LIMIT_S1", "SA_F_LIMIT_S2", "SA_F_LIMIT_S3"]),
        ("Study_B_1K", "Study B — 1,000 Docs", ["SB_1K_S1", "SB_1K_S2", "SB_1K_S3"]),
        ("Study_B_10K", "Study B — 10,000 Docs", ["SB_10K_S1", "SB_10K_S2", "SB_10K_S3"]),
        ("Study_C_SCO10", "Study C — 10 SCOs", ["SC_SCO10_S1", "SC_SCO10_S2", "SC_SCO10_S3"]),
        ("Study_C_SCO50", "Study C — 50 SCOs", ["SC_SCO50_S1", "SC_SCO50_S2", "SC_SCO50_S3"]),
        ("Study_D_Coll1", "Study D — 1 Collection", ["SD_C1_S1", "SD_C1_S2", "SD_C1_S3"]),
        ("Study_D_Coll5", "Study D — 5 Collections", ["SD_C5_S1", "SD_C5_S2", "SD_C5_S3"]),
        ("Study_E_Wide", "Study E — Wide Payload (~2 KB)", ["SE_WIDE_S1", "SE_WIDE_S2", "SE_WIDE_S3"]),
    ]
    study_cells = {
        key: analyze_3seed_cell(title, wids, key_pairs)
        for key, title, wids in cell_defs
        if all(w in workload_summaries for w in wids)
    }

    study_f_controls = {}
    for wid in ("SF_K1_CTRL", "SF_K2_CTRL"):
        if wid not in workload_summaries:
            continue
        ws = workload_summaries[wid]
        study_f_controls[wid] = {
            "note": "Single-instance structural control; 3-seed practical significance gate NOT applied.",
            "configs": {
                c: {
                    "calls": ws["configs"][c]["structural"]["planned_client_call_count"],
                    "stages": ws["configs"][c]["structural"]["aggregation_stage_count"],
                    "plan_ms_med": ws["configs"][c]["planning_time_ms"]["median"],
                    "exec_ms_med": ws["configs"][c]["execution_time_ms"]["median"],
                    "exec_ms_iqr": ws["configs"][c]["execution_time_ms"]["iqr"],
                    "e2e_ms_med": ws["configs"][c]["end_to_end_time_ms"]["median"],
                }
                for c in [mc.value for mc in ACTIVE_SEVEN_CONFIGS]
            },
        }

    reconciliation = {
        "reconciled_utc": datetime.now(timezone.utc).isoformat(),
        "phase3_freeze_hash_check": hash_check,
        "post_campaign_db_collections": db_colls,
        "database_clean": db_colls == ["env_check"],
        "counts": {
            "expected_workloads": 41,
            "completed_workloads": completed_workloads,
            "total_raw_observations": total_raw,
            "unique_run_ids": len(unique_run_ids),
            "warmup_observations": total_warmups,
            "measured_observations": total_measured,
            "measured_correctness_verified": total_measured_correct,
            "measured_matched_eligible": total_measured_matched,
            "fallbacks": total_fallbacks,
            "unexpected_failures": total_unexpected_failures,
            "p1_comparisons_total": total_p1_pairs,
            "p1_warmup_comparisons": total_p1_warmup,
            "p1_measured_comparisons": total_p1_measured,
            "p1_equivalences_verified": total_p1_eq,
            "explain_reports": total_explain_reports,
            "verification_methods": dict(verification_methods),
        },
        "resources": {
            "total_runner_wall_s": round(total_wall_s, 2),
            "total_runner_wall_min": round(total_wall_s / 60.0, 2),
            "total_dataset_bson_bytes": total_bson_bytes,
            "total_dataset_bson_mb": round(total_bson_bytes / (1024**2), 2),
            "total_output_dir_bytes": total_dir_bytes,
            "total_output_dir_mb": round(total_dir_bytes / (1024**2), 2),
        },
        "reconciliation_errors": reconciliation_errors,
        "all_reconciled_cleanly": (
            len(reconciliation_errors) == 0
            and completed_workloads == 41
            and total_raw == 2583
            and total_warmups == 574
            and total_measured == 2009
            and total_measured_correct == 2009
            and total_measured_matched == 2009
            and total_fallbacks == 0
            and total_unexpected_failures == 0
            and total_p1_eq == 369
            and hash_check["verified"]
            and db_colls == ["env_check"]
        ),
    }

    CAMPAIGN_INDEX_PATH.write_text(json.dumps(index_entries, indent=2), encoding="utf-8")
    RECONCILE_PATH.write_text(json.dumps(reconciliation, indent=2), encoding="utf-8")
    ANALYSIS_PATH.write_text(
        json.dumps(
            {
                "reconciliation_summary": reconciliation,
                "study_cells": study_cells,
                "study_f_single_instance_controls": study_f_controls,
                "workloads": workload_summaries,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    print("Reconciliation clean:", reconciliation["all_reconciled_cleanly"])
    print("Reconciliation errors:", reconciliation_errors)
    print("Counts:", json.dumps(reconciliation["counts"], indent=2))
    print("Resources:", json.dumps(reconciliation["resources"], indent=2))
    return reconciliation


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Execute Phase 4.3 formal controlled experiments.")
    p.add_argument(
        "--stage",
        required=True,
        choices=("init_spec", "run", "reconcile"),
    )
    p.add_argument(
        "--study",
        nargs="+",
        choices=("A", "B", "C", "D", "E", "F", "ALL"),
        default=["A"],
        help="Study batch(es) to execute when --stage run.",
    )
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if args.stage == "init_spec":
        init_formal_spec_and_archive()
        return 0
    if args.stage == "run":
        target = list(STUDY_ORDER) if "ALL" in args.study else args.study
        execute_study_batch(target)
        return 0
    if args.stage == "reconcile":
        rep = reconcile_and_analyze()
        return 0 if rep["all_reconciled_cleanly"] else 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

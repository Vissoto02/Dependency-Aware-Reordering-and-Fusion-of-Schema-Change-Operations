"""Phase 4.1 pilot calibration and experimental diagnostics orchestrator.

Reuses only approved Phase 3 production interfaces (`src/*.py` and `benchmarks/*.py`)
without modifying them. Supports staged incremental execution so host RAM, disk,
MongoDB stability, and scaling slopes are inspected before stepping up population
sizes or executing Pilot B / Pilot C sweeps.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
import ctypes
from ctypes import wintypes
from datetime import datetime, timezone
import gc
import hashlib
import json
import math
from pathlib import Path
import statistics
import sys
import time
import tracemalloc
from typing import Any, Iterable, Sequence

from pymongo import MongoClient
from pymongo.database import Database

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmarks.runner import (  # noqa: E402
    ACTIVE_SEVEN_CONFIGS,
    BenchmarkRunConfig,
    BenchmarkRunner,
    _memory_info_bytes,
    restore_and_verify_collections,
)
from benchmarks.telemetry import (  # noqa: E402
    ScopedMigrationTelemetryListener,
)
from benchmarks.workload_generator import (  # noqa: E402
    GeneratedWorkload,
    WorkloadFamily,
    WorkloadSpec,
    build_k1_control_spec,
    build_k2_control_spec,
    generate_benchmark_workload,
    retarget_generated_workload,
    save_workload_bson_bundle,
)
from src.bson_equivalence import (  # noqa: E402
    compare_complete_migration_states,
    read_collection_documents,
)
from src.execution_plans import (  # noqa: E402
    MigrationConfig,
    P1Representation,
    execute_accepted_plan_measured,
    measure_plan_build,
)
from tests.phase3_3_correctness_suite import (  # noqa: E402
    compute_independent_expected_state,
)

PILOT_ROOT = ROOT / "results" / "phase_4_1_pilots"
PROVENANCE_PATH = PILOT_ROOT / "phase3_freeze_provenance.json"
DEFAULT_MONGO_URI = "mongodb://127.0.0.1:27017"
DEFAULT_DATABASE = "sco_research_dev"


class _PROCESS_MEMORY_COUNTERS_EX(ctypes.Structure):
    _fields_ = [
        ("cb", wintypes.DWORD),
        ("PageFaultCount", wintypes.DWORD),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
        ("PrivateUsage", ctypes.c_size_t),
    ]


def _python_process_memory_bytes() -> dict[str, int | None]:
    if sys.platform != "win32":
        return {"rss_bytes": None, "peak_rss_bytes": None, "private_bytes": None}
    try:
        k32 = ctypes.windll.kernel32
        k32.GetCurrentProcess.restype = wintypes.HANDLE
        k32.K32GetProcessMemoryInfo.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(_PROCESS_MEMORY_COUNTERS_EX),
            wintypes.DWORD,
        ]
        k32.K32GetProcessMemoryInfo.restype = wintypes.BOOL
        counters = _PROCESS_MEMORY_COUNTERS_EX()
        counters.cb = ctypes.sizeof(counters)
        proc = k32.GetCurrentProcess()
        ok = k32.K32GetProcessMemoryInfo(proc, ctypes.byref(counters), counters.cb)
        if ok:
            return {
                "rss_bytes": int(counters.WorkingSetSize),
                "peak_rss_bytes": int(counters.PeakWorkingSetSize),
                "private_bytes": int(counters.PrivateUsage),
            }
    except Exception:
        pass
    return {"rss_bytes": None, "peak_rss_bytes": None, "private_bytes": None}


def _collect_resource_snapshot(db: Database[Any] | None = None) -> dict[str, Any]:
    tot_ram, avail_ram = _memory_info_bytes()
    proc_mem = _python_process_memory_bytes()
    mongo_mem: dict[str, Any] | None = None
    if db is not None:
        try:
            srv = db.command("serverStatus")
            m = srv.get("mem", {})
            mongo_mem = {
                "resident_mb": m.get("resident"),
                "virtual_mb": m.get("virtual"),
                "bits": m.get("bits"),
            }
        except Exception as exc:
            mongo_mem = {"error": f"{type(exc).__name__}: {exc}"}
    return {
        "captured_utc": datetime.now(timezone.utc).isoformat(),
        "host_total_ram_bytes": tot_ram,
        "host_avail_ram_bytes": avail_ram,
        "host_avail_ram_gb": round(avail_ram / (1024**3), 4) if avail_ram else None,
        "python_process": proc_mem,
        "mongodb_mem": mongo_mem,
    }


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_phase3_freeze_hashes() -> dict[str, Any]:
    """Assert that every src/*.py and benchmarks/*.py file matches Phase 3 freeze SHA256."""
    if not PROVENANCE_PATH.is_file():
        raise FileNotFoundError(f"Missing Phase 3 freeze provenance file: {PROVENANCE_PATH}")
    prov = json.loads(PROVENANCE_PATH.read_text(encoding="utf-8"))
    expected_src: dict[str, str] = prov["src_py_sha256"]
    expected_bench: dict[str, str] = prov["benchmarks_py_sha256"]

    current_src = {
        str(p.relative_to(ROOT)).replace("\\", "/"): _sha256_file(p)
        for p in sorted((ROOT / "src").glob("*.py"))
    }
    current_bench = {
        str(p.relative_to(ROOT)).replace("\\", "/"): _sha256_file(p)
        for p in sorted((ROOT / "benchmarks").glob("*.py"))
    }
    src_mismatches = {
        k: {"expected": expected_src.get(k), "actual": current_src.get(k)}
        for k in sorted(set(expected_src) | set(current_src))
        if expected_src.get(k) != current_src.get(k)
    }
    bench_mismatches = {
        k: {"expected": expected_bench.get(k), "actual": current_bench.get(k)}
        for k in sorted(set(expected_bench) | set(current_bench))
        if expected_bench.get(k) != current_bench.get(k)
    }
    ok = not src_mismatches and not bench_mismatches
    report = {
        "verified": ok,
        "src_module_count": len(current_src),
        "benchmarks_module_count": len(current_bench),
        "src_mismatches": src_mismatches,
        "benchmarks_mismatches": bench_mismatches,
    }
    if not ok:
        raise RuntimeError(f"Frozen Phase 3 source/benchmark hash mismatch: {report}")
    return report


def _check_clean_db(mongo_uri: str, db_name: str) -> list[str]:
    client: MongoClient[dict[str, Any]] = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    try:
        client.admin.command("ping")
        return sorted(client[db_name].list_collection_names())
    finally:
        client.close()


def _dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def make_pilot_a_spec(doc_count: int) -> WorkloadSpec:
    """Representative MIXED_DEPENDENCIES spec keeping exact SCO sequence across scales."""
    return WorkloadSpec.create(
        workload_id=f"PA_MIXED_{doc_count}",
        family=WorkloadFamily.MIXED_DEPENDENCIES,
        dataset_seed=4101,
        workload_seed=4101,
        doc_count_mode="total",
        requested_doc_count=doc_count,
        requested_collection_count=1,
        requested_sco_count=25,
        requested_dependency_density=0.45,
        requested_multi_attr_width=2,
        requested_initial_field_count=10,
        requested_extra_payload_fields=2,
        requested_payload_string_bytes=24,
        missing_field_proportion=0.10,
        null_field_proportion=0.10,
        database_name=DEFAULT_DATABASE,
        description=f"Phase 4.1 Pilot A progressive scale calibration ({doc_count} docs, 25 SCOs, 1 coll).",
    )


def make_pilot_b_specs(calibrated_doc_count: int) -> list[WorkloadSpec]:
    """Representative contrasting workload families + neutral/negative/structural controls."""
    common = {
        "dataset_seed": 4110,
        "workload_seed": 4110,
        "doc_count_mode": "total",
        "requested_doc_count": calibrated_doc_count,
        "requested_collection_count": 3,
        "requested_sco_count": 24,
        "requested_multi_attr_width": 2,
        "requested_initial_field_count": 8,
        "missing_field_proportion": 0.10,
        "null_field_proportion": 0.10,
        "database_name": DEFAULT_DATABASE,
    }
    return [
        WorkloadSpec.create(
            workload_id="PB_A_INDEPENDENT",
            family=WorkloadFamily.INDEPENDENT,
            requested_extra_payload_fields=2,
            requested_payload_string_bytes=24,
            description="Pilot B Family A: near-zero DAG edges, maximum reordering freedom.",
            **common,
        ),
        WorkloadSpec.create(
            workload_id="PB_B_DEP_CHAINS",
            family=WorkloadFamily.DEPENDENCY_CHAINS,
            requested_extra_payload_fields=2,
            requested_payload_string_bytes=24,
            description="Pilot B Family B: dependency chains (no expected reordering advantage).",
            **common,
        ),
        WorkloadSpec.create(
            workload_id="PB_C_MIXED",
            family=WorkloadFamily.MIXED_DEPENDENCIES,
            requested_dependency_density=0.45,
            requested_extra_payload_fields=2,
            requested_payload_string_bytes=24,
            description="Pilot B Family C: mixed dependencies + reordering/consolidation headroom.",
            **common,
        ),
        WorkloadSpec.create(
            workload_id="PB_D_MULTI_COLL",
            family=WorkloadFamily.MULTI_COLLECTION_INTERLEAVED,
            requested_extra_payload_fields=2,
            requested_payload_string_bytes=24,
            description="Pilot B Family D: cross-collection interleaved SCOs (C1 split vs C2..P1 grouped).",
            **common,
        ),
        WorkloadSpec.create(
            workload_id="PB_E_ADJ_FRIENDLY",
            family=WorkloadFamily.ADJACENT_FRIENDLY,
            requested_extra_payload_fields=2,
            requested_payload_string_bytes=24,
            description="Pilot B Family E: already stage-clustered per collection (no advantage expected beyond C3).",
            **common,
        ),
        WorkloadSpec.create(
            workload_id="PB_F_LIMITED_CONSOL",
            family=WorkloadFamily.LIMITED_CONSOLIDATION,
            requested_extra_payload_fields=2,
            requested_payload_string_bytes=24,
            description="Pilot B Family F: frequent RENAME barriers limiting fusion/reordering advantage.",
            **common,
        ),
        WorkloadSpec.create(
            workload_id="PB_C_MIXED_WIDE",
            family=WorkloadFamily.MIXED_DEPENDENCIES,
            requested_dependency_density=0.45,
            requested_extra_payload_fields=8,
            requested_payload_string_bytes=256,
            description="Pilot B Family C payload-width contrast: wider BSON documents (~2.5 KB).",
            **common,
        ),
        build_k1_control_spec(
            workload_id="PB_K1_CTRL",
            dataset_seed=4111,
            doc_count=calibrated_doc_count,
        ),
        build_k2_control_spec(
            workload_id="PB_K2_CTRL",
            dataset_seed=4112,
            doc_count=calibrated_doc_count,
        ),
    ]


def make_pilot_c_specs(calibrated_doc_count: int) -> list[WorkloadSpec]:
    """Single-factor sweeps: SCO count (10, 25, 50) & collection count (1, 3, 5 total docs)."""
    specs: list[WorkloadSpec] = []
    for sco_cnt in (10, 25, 50):
        specs.append(
            WorkloadSpec.create(
                workload_id=f"PC_SCO_{sco_cnt}",
                family=WorkloadFamily.MIXED_DEPENDENCIES,
                dataset_seed=4120,
                workload_seed=4120,
                doc_count_mode="total",
                requested_doc_count=calibrated_doc_count,
                requested_collection_count=3,
                requested_sco_count=sco_cnt,
                requested_dependency_density=0.45,
                requested_multi_attr_width=2,
                requested_initial_field_count=10,
                requested_extra_payload_fields=2,
                requested_payload_string_bytes=24,
                missing_field_proportion=0.10,
                null_field_proportion=0.10,
                database_name=DEFAULT_DATABASE,
                description=f"Pilot C SCO sweep: {sco_cnt} SCOs, 3 colls, {calibrated_doc_count} total docs.",
            )
        )
    for coll_cnt in (1, 3, 5):
        specs.append(
            WorkloadSpec.create(
                workload_id=f"PC_COLL_{coll_cnt}",
                family=WorkloadFamily.MIXED_DEPENDENCIES,
                dataset_seed=4130,
                workload_seed=4130,
                doc_count_mode="total",
                requested_doc_count=calibrated_doc_count,
                requested_collection_count=coll_cnt,
                requested_sco_count=30,
                requested_dependency_density=0.45,
                requested_multi_attr_width=2,
                requested_initial_field_count=10,
                requested_extra_payload_fields=2,
                requested_payload_string_bytes=24,
                missing_field_proportion=0.10,
                null_field_proportion=0.10,
                database_name=DEFAULT_DATABASE,
                description=f"Pilot C collection sweep: {coll_cnt} colls, 30 SCOs, {calibrated_doc_count} total docs.",
            )
        )
    return specs


def _run_single_workload_pilot(
    spec: WorkloadSpec,
    *,
    out_dir: Path,
    warmup_repetitions: int,
    measured_repetitions: int,
    ordering_seed: int,
    collect_explain: bool = True,
    mongo_uri: str = DEFAULT_MONGO_URI,
    database_name: str = DEFAULT_DATABASE,
) -> dict[str, Any]:
    """Execute one single-workload 7-config BenchmarkRunner run to keep RAM minimal."""
    if out_dir.exists() and any(out_dir.iterdir()):
        raise FileExistsError(f"Refusing to overwrite non-empty pilot dir: {out_dir}")

    client: MongoClient[dict[str, Any]] = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    try:
        res_before = _collect_resource_snapshot(client[database_name])
    finally:
        client.close()

    t_gen0 = time.perf_counter()
    workload = generate_benchmark_workload(spec)
    t_gen1 = time.perf_counter()

    exp_id = f"p41_{spec.workload_id.lower()}"
    cfg = BenchmarkRunConfig(
        experiment_id=exp_id,
        mongo_uri=mongo_uri,
        database_name=database_name,
        configs=ACTIVE_SEVEN_CONFIGS,
        p1_execution_representation=P1Representation.PREFIX_READY,
        measure_both_p1_representations=True,
        warmup_repetitions=warmup_repetitions,
        measured_repetitions=measured_repetitions,
        ordering_mode="balanced_seeded",
        ordering_seed=ordering_seed,
        collect_explain_diagnostics=collect_explain,
        include_fault_injected_fallback_control=False,
        save_workload_bson_bundles=True,
        collection_prefix="p41",
        output_dir=str(out_dir),
    )

    t_run0 = time.perf_counter()
    result = BenchmarkRunner(cfg).run([workload], boundary_specs=())
    t_run1 = time.perf_counter()

    bson_file = out_dir / "datasets" / f"{spec.workload_id}.bson"
    bson_size = bson_file.stat().st_size if bson_file.is_file() else 0
    total_out_bytes = _dir_size_bytes(out_dir)

    client2: MongoClient[dict[str, Any]] = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    try:
        res_after = _collect_resource_snapshot(client2[database_name])
    finally:
        client2.close()

    run_meta = {
        "workload_id": spec.workload_id,
        "output_dir": str(out_dir),
        "experiment_id": exp_id,
        "experiment_status": result.experiment_status,
        "pre_existing_collections_preserved": result.pre_existing_collections_preserved,
        "stray_runner_collections": list(result.stray_runner_collections),
        "post_database_collections": list(result.post_database_collections),
        "workload_generation_s": round(t_gen1 - t_gen0, 4),
        "runner_wall_s": round(t_run1 - t_run0, 4),
        "dataset_bson_bytes": bson_size,
        "output_dir_total_bytes": total_out_bytes,
        "warmup_repetitions": warmup_repetitions,
        "measured_repetitions": measured_repetitions,
        "ordering_seed": ordering_seed,
        "collect_explain": collect_explain,
        "resource_before": res_before,
        "resource_after": res_after,
    }
    (out_dir / "pilot_run_meta.json").write_text(
        json.dumps(run_meta, indent=2), encoding="utf-8"
    )
    del workload, result
    gc.collect()
    return run_meta


def run_pilot_a_precheck_100k(
    *,
    mongo_uri: str = DEFAULT_MONGO_URI,
    database_name: str = DEFAULT_DATABASE,
) -> dict[str, Any]:
    """Measure isolated 100k doc footprint, RAM delta, and single-run cycle before full 100k run."""
    diag_dir = PILOT_ROOT / "diagnostics"
    diag_dir.mkdir(parents=True, exist_ok=True)
    tmp_bundle_dir = diag_dir / "_tmp_100k_precheck"
    tmp_bundle_dir.mkdir(parents=True, exist_ok=True)

    client: MongoClient[dict[str, Any]] = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    db = client[database_name]
    snap_start = _collect_resource_snapshot(db)
    spec = make_pilot_a_spec(100_000)

    t0 = time.perf_counter()
    w = generate_benchmark_workload(spec)
    t_gen = time.perf_counter() - t0
    snap_after_gen = _collect_resource_snapshot(db)

    t1 = time.perf_counter()
    bson_path, manifest_path = save_workload_bson_bundle(w, tmp_bundle_dir)
    t_bson = time.perf_counter() - t1
    bson_bytes = bson_path.stat().st_size
    snap_after_bson = _collect_resource_snapshot(db)

    # Clean temp bundle immediately after recording size
    bson_path.unlink(missing_ok=True)
    manifest_path.unlink(missing_ok=True)
    try:
        tmp_bundle_dir.rmdir()
    except OSError:
        pass

    coll_map = {c: f"p41_precheck100k_{c}" for c in w.copy_collection_names()}
    r_schema, r_ops, r_docs = retarget_generated_workload(w, db.name, coll_map)
    snap_after_retarget = _collect_resource_snapshot(db)

    t2 = time.perf_counter()
    indep = compute_independent_expected_state(db.name, r_ops, r_schema, r_docs)
    t_indep = time.perf_counter() - t2
    snap_after_indep = _collect_resource_snapshot(db)

    single_cycles: dict[str, Any] = {}
    try:
        for mcfg in (MigrationConfig.B1, MigrationConfig.P1):
            t_rst0 = time.perf_counter()
            restore_and_verify_collections(db, r_docs, r_schema)
            t_rst = time.perf_counter() - t_rst0

            prep = P1Representation.PREFIX_READY if mcfg == MigrationConfig.P1 else None
            built = measure_plan_build(mcfg, r_ops, r_schema, p1_representation=prep)
            res = execute_accepted_plan_measured(
                db,
                built,
                expected_initial_schema=r_schema,
                expected_operations=r_ops,
                expected_config=mcfg,
                expected_p1_representation=prep,
                raise_on_error=True,
            )
            t_read0 = time.perf_counter()
            actual_docs = {
                cname: read_collection_documents(db, cname)
                for cname in coll_map.values()
            }
            comp = compare_complete_migration_states(
                left_docs_by_coll=actual_docs,
                right_docs_by_coll=indep.final_docs_by_coll,
                left_schema=built.plan.final_schema,
                right_schema=indep.final_schema,
                initial_docs_by_coll=r_docs,
                touched_fields_by_coll=indep.touched_fields_by_coll,
                target_collections=tuple(sorted(coll_map.values())),
            )
            t_verify = time.perf_counter() - t_read0
            single_cycles[mcfg.value] = {
                "restore_verify_s": round(t_rst, 4),
                "planning_time_ms": round(built.planning_time_ms, 4),
                "preflight_read_time_ms": round(res.preflight_read_time_ms or 0.0, 4),
                "execution_time_ms": round(res.execution_time_ms or 0.0, 4),
                "end_to_end_time_ms": round(res.end_to_end_time_ms or 0.0, 4),
                "read_and_oracle_verify_s": round(t_verify, 4),
                "equivalent": bool(comp.equivalent and comp.complete_migration_verified),
            }
            del actual_docs, built, res, comp
            gc.collect()
    finally:
        for pname in coll_map.values():
            db.drop_collection(pname)
        client.close()

    snap_end = _collect_resource_snapshot(None)

    avg_cycle_s = (
        sum(
            v["restore_verify_s"] + v["end_to_end_time_ms"] / 1000.0 + v["read_and_oracle_verify_s"]
            for v in single_cycles.values()
        )
        / max(1, len(single_cycles))
    )
    est_49_runs_s = avg_cycle_s * 49.0 + t_gen + t_bson + t_indep

    peak_rss = snap_after_indep["python_process"]["peak_rss_bytes"]
    min_avail = min(
        s["host_avail_ram_bytes"]
        for s in (snap_start, snap_after_gen, snap_after_bson, snap_after_retarget, snap_after_indep)
        if s["host_avail_ram_bytes"] is not None
    )
    report = {
        "workload_id": spec.workload_id,
        "doc_count": 100_000,
        "generate_s": round(t_gen, 4),
        "save_bson_s": round(t_bson, 4),
        "bson_bytes": bson_bytes,
        "indep_oracle_s": round(t_indep, 4),
        "single_cycles": single_cycles,
        "estimated_full_7cfg_7rep_wall_s": round(est_49_runs_s, 2),
        "peak_python_rss_mb": round(peak_rss / (1024**2), 2) if peak_rss else None,
        "min_host_avail_ram_mb": round(min_avail / (1024**2), 2),
        "safe_for_full_2w_5m_runner": bool(min_avail > 300 * 1024**2 and est_49_runs_s < 1200),
        "snapshots": {
            "start": snap_start,
            "after_gen": snap_after_gen,
            "after_bson": snap_after_bson,
            "after_retarget": snap_after_retarget,
            "after_indep": snap_after_indep,
            "end": snap_end,
        },
    }
    (diag_dir / "pilot_a_100k_precheck.json").write_text(
        json.dumps(report, indent=2), encoding="utf-8"
    )
    del w, r_docs, indep
    gc.collect()
    return report


def run_telemetry_overhead_diagnostic(
    *,
    warmup_pairs: int = 2,
    measured_pairs: int = 10,
    mongo_uri: str = DEFAULT_MONGO_URI,
    database_name: str = DEFAULT_DATABASE,
) -> dict[str, Any]:
    """Measure CommandListener execution_time_ms delta via standalone execute_accepted_plan_measured."""
    diag_dir = PILOT_ROOT / "diagnostics"
    diag_dir.mkdir(parents=True, exist_ok=True)

    spec = make_pilot_a_spec(1_000)
    workload = generate_benchmark_workload(spec)
    listener = ScopedMigrationTelemetryListener()

    client_unmon: MongoClient[dict[str, Any]] = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    client_mon: MongoClient[dict[str, Any]] = MongoClient(
        mongo_uri, serverSelectionTimeoutMS=5000, event_listeners=[listener]
    )
    client_unmon.admin.command("ping")
    client_mon.admin.command("ping")

    coll_map = {c: f"p41_diag_tel_{c}" for c in workload.copy_collection_names()}
    r_schema, r_ops, r_docs = retarget_generated_workload(workload, database_name, coll_map)
    scoped_colls = tuple(sorted(coll_map.values()))
    db_unmon = client_unmon[database_name]
    db_mon = client_mon[database_name]

    results_by_cfg: dict[str, Any] = {}
    try:
        for mcfg in (MigrationConfig.B1, MigrationConfig.P1):
            prep = P1Representation.PREFIX_READY if mcfg == MigrationConfig.P1 else None
            pair_records: list[dict[str, Any]] = []
            for p_idx in range(warmup_pairs + measured_pairs):
                is_warmup = p_idx < warmup_pairs
                order = ("unmonitored", "monitored") if p_idx % 2 == 0 else ("monitored", "unmonitored")
                pair_entry: dict[str, Any] = {
                    "pair_index": p_idx - warmup_pairs if not is_warmup else p_idx,
                    "is_warmup": is_warmup,
                    "order": list(order),
                }
                for mode in order:
                    restore_and_verify_collections(db_unmon, r_docs, r_schema)
                    built = measure_plan_build(mcfg, r_ops, r_schema, p1_representation=prep)
                    if mode == "monitored":
                        with listener.capture_window(
                            target_db=database_name, scoped_collections=scoped_colls
                        ) as slot:
                            measured = execute_accepted_plan_measured(
                                db_mon,
                                built,
                                expected_initial_schema=r_schema,
                                expected_operations=r_ops,
                                expected_config=mcfg,
                                expected_p1_representation=prep,
                                raise_on_error=True,
                            )
                        wire_cmds = slot[0].wire_update_command_attempts
                    else:
                        measured = execute_accepted_plan_measured(
                            db_unmon,
                            built,
                            expected_initial_schema=r_schema,
                            expected_operations=r_ops,
                            expected_config=mcfg,
                            expected_p1_representation=prep,
                            raise_on_error=True,
                        )
                        wire_cmds = None

                    pair_entry[mode] = {
                        "execution_time_ms": round(measured.execution_time_ms or 0.0, 6),
                        "preflight_read_time_ms": round(measured.preflight_read_time_ms or 0.0, 6),
                        "planning_time_ms": round(measured.planning_time_ms or 0.0, 6),
                        "wire_update_command_attempts": wire_cmds,
                    }
                if not is_warmup:
                    delta_ms = (
                        pair_entry["monitored"]["execution_time_ms"]
                        - pair_entry["unmonitored"]["execution_time_ms"]
                    )
                    unm = pair_entry["unmonitored"]["execution_time_ms"]
                    pair_entry["delta_ms"] = round(delta_ms, 6)
                    pair_entry["delta_pct"] = round(100.0 * delta_ms / unm, 4) if unm > 0 else None
                pair_records.append(pair_entry)

            measured_only = [p for p in pair_records if not p["is_warmup"]]
            unm_vals = [p["unmonitored"]["execution_time_ms"] for p in measured_only]
            mon_vals = [p["monitored"]["execution_time_ms"] for p in measured_only]
            deltas = [p["delta_ms"] for p in measured_only]
            med_unm = statistics.median(unm_vals)
            med_mon = statistics.median(mon_vals)
            med_delta = statistics.median(deltas)
            results_by_cfg[mcfg.value] = {
                "warmup_pairs": warmup_pairs,
                "measured_pairs": measured_pairs,
                "unmonitored_median_exec_ms": round(med_unm, 4),
                "unmonitored_iqr_exec_ms": round(_iqr(unm_vals), 4),
                "monitored_median_exec_ms": round(med_mon, 4),
                "monitored_iqr_exec_ms": round(_iqr(mon_vals), 4),
                "paired_delta_median_ms": round(med_delta, 4),
                "paired_delta_mean_ms": round(statistics.mean(deltas), 4),
                "median_overhead_pct_vs_unmonitored": round(
                    100.0 * (med_mon - med_unm) / med_unm, 4
                )
                if med_unm > 0
                else None,
                "wire_commands_per_run": measured_only[0]["monitored"]["wire_update_command_attempts"],
                "pairs": pair_records,
            }
    finally:
        for pname in scoped_colls:
            db_unmon.drop_collection(pname)
        client_unmon.close()
        client_mon.close()

    report = {
        "captured_utc": datetime.now(timezone.utc).isoformat(),
        "workload_id": spec.workload_id,
        "doc_count": 1000,
        "sco_count": 25,
        "architectural_note": (
            "BenchmarkRunner.run() always attaches ScopedMigrationTelemetryListener without an "
            "unmonitored toggle flag; this standalone paired micro-benchmark uses unmodified "
            "execute_accepted_plan_measured directly on identical fresh plans across separate "
            "unmonitored vs CommandListener-monitored MongoClient instances."
        ),
        "configs": results_by_cfg,
    }
    (diag_dir / "telemetry_overhead.json").write_text(
        json.dumps(report, indent=2), encoding="utf-8"
    )
    return report


def run_memory_diagnostic(
    doc_scales: Sequence[int] = (1_000, 10_000),
) -> dict[str, Any]:
    """Isolated non-timed tracemalloc + RSS profile for workload gen, oracle, and plan build."""
    diag_dir = PILOT_ROOT / "diagnostics"
    diag_dir.mkdir(parents=True, exist_ok=True)
    entries: list[dict[str, Any]] = []

    for n_docs in doc_scales:
        gc.collect()
        rss_before = _python_process_memory_bytes()["rss_bytes"]
        tracemalloc.start()
        try:
            spec = make_pilot_a_spec(n_docs)
            w = generate_benchmark_workload(spec)
            cur1, peak1 = tracemalloc.get_traced_memory()
            r_schema, r_ops, r_docs = retarget_generated_workload(
                w, DEFAULT_DATABASE, {"coll_0": "p41_diag_mem_coll_0"}
            )
            indep = compute_independent_expected_state(DEFAULT_DATABASE, r_ops, r_schema, r_docs)
            cur2, peak2 = tracemalloc.get_traced_memory()
            p_dag = measure_plan_build(
                MigrationConfig.P1, r_ops, r_schema, p1_representation=P1Representation.EXPLICIT_DAG
            )
            p_pref = measure_plan_build(
                MigrationConfig.P1, r_ops, r_schema, p1_representation=P1Representation.PREFIX_READY
            )
            cur3, peak3 = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        rss_after = _python_process_memory_bytes()["rss_bytes"]
        del w, r_docs, indep, p_dag, p_pref
        gc.collect()
        entries.append(
            {
                "doc_count": n_docs,
                "rss_before_mb": round(rss_before / (1024**2), 2) if rss_before else None,
                "rss_after_mb": round(rss_after / (1024**2), 2) if rss_after else None,
                "tracemalloc_after_gen_current_mb": round(cur1 / (1024**2), 2),
                "tracemalloc_after_gen_peak_mb": round(peak1 / (1024**2), 2),
                "tracemalloc_after_oracle_current_mb": round(cur2 / (1024**2), 2),
                "tracemalloc_after_oracle_peak_mb": round(peak2 / (1024**2), 2),
                "tracemalloc_after_plans_peak_mb": round(peak3 / (1024**2), 2),
            }
        )

    out = {
        "captured_utc": datetime.now(timezone.utc).isoformat(),
        "note": "Measured strictly in an isolated diagnostic pass; tracemalloc was OFF in all BenchmarkRunner timing runs.",
        "scales": entries,
    }
    (diag_dir / "memory_resource_profile.json").write_text(
        json.dumps(out, indent=2), encoding="utf-8"
    )
    return out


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


def _iqr(vals: Sequence[float]) -> float:
    s = sorted(float(v) for v in vals)
    return _quantile(s, 0.75) - _quantile(s, 0.25)


def _dist_stats(vals: Sequence[float]) -> dict[str, Any]:
    clean = [float(v) for v in vals if v is not None]
    if not clean:
        return {"n": 0}
    s = sorted(clean)
    med = statistics.median(s)
    mean = statistics.mean(s)
    sd = statistics.stdev(s) if len(s) >= 2 else 0.0
    q25 = _quantile(s, 0.25)
    q75 = _quantile(s, 0.75)
    iqr = q75 - q25
    return {
        "n": len(s),
        "median": round(med, 4),
        "mean": round(mean, 4),
        "stdev": round(sd, 4),
        "iqr": round(iqr, 4),
        "q25": round(q25, 4),
        "q75": round(q75, 4),
        "min": round(s[0], 4),
        "max": round(s[-1], 4),
        "cv_pct": round(100.0 * sd / mean, 2) if mean > 0 else None,
        "iqr_pct_of_median": round(100.0 * iqr / med, 2) if med > 0 else None,
    }


def _summarize_experiment_dir(exp_dir: Path) -> dict[str, Any]:
    raw_rows = json.loads((exp_dir / "raw_observations.json").read_text(encoding="utf-8"))
    p1_rows = json.loads((exp_dir / "p1_planner_observations.json").read_text(encoding="utf-8"))
    manifests = json.loads((exp_dir / "workload_manifests.json").read_text(encoding="utf-8"))
    summary = json.loads((exp_dir / "summary_report.json").read_text(encoding="utf-8"))
    meta_path = exp_dir / "pilot_run_meta.json"
    run_meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.is_file() else {}

    manifest = manifests[0] if manifests else {}
    measured = [r for r in raw_rows if not r["is_warmup"]]
    warmups = [r for r in raw_rows if r["is_warmup"]]

    by_cfg_m: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_cfg_w: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in measured:
        by_cfg_m[r["requested_config"]].append(r)
    for r in warmups:
        by_cfg_w[r["requested_config"]].append(r)

    cfg_summaries: dict[str, Any] = {}
    for mcfg in ACTIVE_SEVEN_CONFIGS:
        cname = mcfg.value
        rows = by_cfg_m.get(cname, [])
        wrows = sorted(by_cfg_w.get(cname, []), key=lambda x: x["repetition_index"])
        if not rows:
            continue
        r0 = rows[0]
        med_plan = statistics.median(r["planning_time_ms"] for r in rows if r["planning_time_ms"] is not None)
        med_pre = statistics.median(r["preflight_read_time_ms"] for r in rows if r["preflight_read_time_ms"] is not None)
        med_exec = statistics.median(r["execution_time_ms"] for r in rows if r["execution_time_ms"] is not None)
        med_e2e = statistics.median(r["end_to_end_time_ms"] for r in rows if r["end_to_end_time_ms"] is not None)

        order_residuals = [
            {
                "rep": r["repetition_index"],
                "pos": r["execution_order_position"],
                "exec_ms": round(r["execution_time_ms"], 4),
                "ratio_to_cfg_median": round(r["execution_time_ms"] / med_exec, 4) if med_exec > 0 else None,
            }
            for r in rows
        ]
        cfg_summaries[cname] = {
            "n_measured": len(rows),
            "n_matched_eligible": sum(1 for r in rows if r["matched_comparison_eligible"]),
            "n_correct": sum(1 for r in rows if r["correctness_verified"]),
            "n_fallback": sum(1 for r in rows if r["fallback_used"]),
            "structural_and_wire": {
                "planned_client_call_count": r0["planned_client_call_count"],
                "actual_client_api_call_count": r0["actual_client_api_call_count"],
                "actual_wire_update_entry_count": r0["actual_wire_update_entry_count"],
                "wire_update_command_attempts": r0["wire_update_command_attempts"],
                "wire_update_command_clean_write_success": r0["wire_update_command_clean_write_success"],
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
                "explain_execution_stages": r0["explain_execution_stages"],
            },
            "planning_time_ms": _dist_stats([r["planning_time_ms"] for r in rows]),
            "preflight_read_time_ms": _dist_stats([r["preflight_read_time_ms"] for r in rows]),
            "execution_time_ms": _dist_stats([r["execution_time_ms"] for r in rows]),
            "end_to_end_time_ms": _dist_stats([r["end_to_end_time_ms"] for r in rows]),
            "phase_share_pct_at_median": {
                "planning_pct": round(100.0 * med_plan / med_e2e, 2) if med_e2e > 0 else None,
                "preflight_pct": round(100.0 * med_pre / med_e2e, 2) if med_e2e > 0 else None,
                "execution_pct": round(100.0 * med_exec / med_e2e, 2) if med_e2e > 0 else None,
            },
            "warmup_exec_ms": [round(r["execution_time_ms"], 4) for r in wrows if r["execution_time_ms"] is not None],
            "raw_measured_exec_ms": [round(r["execution_time_ms"], 4) for r in rows if r["execution_time_ms"] is not None],
            "raw_measured_plan_ms": [round(r["planning_time_ms"], 4) for r in rows if r["planning_time_ms"] is not None],
            "raw_measured_e2e_ms": [round(r["end_to_end_time_ms"], 4) for r in rows if r["end_to_end_time_ms"] is not None],
            "order_positions": order_residuals,
        }

    p1_m = [r for r in p1_rows if not r["is_warmup"]]
    dag_times = [r["explicit_dag_planning_time_ms"] for r in p1_m]
    pref_times = [r["prefix_ready_planning_time_ms"] for r in p1_m]
    p1_summary = {
        "n_measured_pairs": len(p1_m),
        "all_equivalent": all(r["representations_equivalent"] for r in p1_rows),
        "explicit_dag_nodes": p1_m[0]["explicit_dag_node_count"] if p1_m else None,
        "explicit_dag_edges": p1_m[0]["explicit_dag_edge_count"] if p1_m else None,
        "explicit_dag_planning_ms": _dist_stats(dag_times),
        "prefix_ready_planning_ms": _dist_stats(pref_times),
        "median_dag_minus_prefix_ms": (
            round(statistics.median(dag_times) - statistics.median(pref_times), 4)
            if dag_times and pref_times
            else None
        ),
        "median_dag_to_prefix_ratio": (
            round(statistics.median(dag_times) / statistics.median(pref_times), 4)
            if dag_times and pref_times and statistics.median(pref_times) > 0
            else None
        ),
    }

    return {
        "workload_id": manifest.get("spec", {}).get("workload_id", exp_dir.name),
        "experiment_status": summary.get("experiment_status"),
        "verdict_passed": summary.get("verdict", {}).get("passed"),
        "counts": summary.get("counts"),
        "spec": manifest.get("spec"),
        "actual_metrics": manifest.get("actual_metrics"),
        "static_feasibility": manifest.get("static_feasibility"),
        "observed_feasibility": manifest.get("observed_feasibility"),
        "fingerprints": manifest.get("fingerprints"),
        "run_meta": run_meta,
        "configs": cfg_summaries,
        "p1_representation_comparison": p1_summary,
    }


def aggregate_pilot_results() -> dict[str, Any]:
    """Aggregate all completed Phase 4.1 pilot subdirectories and verify invariants."""
    hash_check = verify_phase3_freeze_hashes()
    post_colls = _check_clean_db(DEFAULT_MONGO_URI, DEFAULT_DATABASE)

    groups: dict[str, Any] = {}
    for group_name in ("pilot_a", "pilot_b", "pilot_c"):
        gdir = PILOT_ROOT / group_name
        if not gdir.is_dir():
            continue
        w_summaries: list[dict[str, Any]] = []
        for sub in sorted(gdir.iterdir()):
            if sub.is_dir() and (sub / "summary_report.json").is_file():
                w_summaries.append(_summarize_experiment_dir(sub))
        groups[group_name] = w_summaries

    diag_data: dict[str, Any] = {}
    diag_dir = PILOT_ROOT / "diagnostics"
    if diag_dir.is_dir():
        for jf in sorted(diag_dir.glob("*.json")):
            diag_data[jf.stem] = json.loads(jf.read_text(encoding="utf-8"))

    # Global order-position effect summary across all measured observations
    pos_ratios: dict[int, list[float]] = defaultdict(list)
    for g_list in groups.values():
        for w in g_list:
            for cdata in w["configs"].values():
                for op in cdata["order_positions"]:
                    if op["ratio_to_cfg_median"] is not None:
                        pos_ratios[int(op["pos"])].append(float(op["ratio_to_cfg_median"]))

    order_effect = {
        str(pos): _dist_stats(vals)
        for pos, vals in sorted(pos_ratios.items())
    }

    report = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "phase3_freeze_hash_check": hash_check,
        "post_pilot_database_collections": post_colls,
        "database_clean": post_colls == ["env_check"],
        "pilots": groups,
        "diagnostics": diag_data,
        "order_position_effect_ratios": order_effect,
    }
    out_file = PILOT_ROOT / "pilot_calibration_report.json"
    out_file.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"Wrote aggregated report: {out_file}")
    return report


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Execute staged Phase 4.1 pilot calibration.")
    p.add_argument(
        "--stage",
        required=True,
        choices=(
            "freeze_check",
            "pilot_a_1k",
            "pilot_a_10k",
            "pilot_a_precheck_100k",
            "pilot_a_100k",
            "pilot_b",
            "pilot_c",
            "diagnostics",
            "aggregate",
        ),
    )
    p.add_argument("--warmups", type=int, default=2)
    p.add_argument("--repetitions", type=int, default=7)
    p.add_argument("--calibrated-docs", type=int, default=10_000)
    p.add_argument("--skip-explain", action="store_true")
    p.add_argument("--force-100k", action="store_true")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    verify_phase3_freeze_hashes()

    if args.stage == "freeze_check":
        colls = _check_clean_db(DEFAULT_MONGO_URI, DEFAULT_DATABASE)
        print(json.dumps({"hashes_ok": True, "db_collections": colls}, indent=2))
        return 0

    if args.stage == "pilot_a_1k":
        meta = _run_single_workload_pilot(
            make_pilot_a_spec(1_000),
            out_dir=PILOT_ROOT / "pilot_a" / "pa_mixed_1000",
            warmup_repetitions=args.warmups,
            measured_repetitions=args.repetitions,
            ordering_seed=4101,
            collect_explain=not args.skip_explain,
        )
        print(json.dumps(meta, indent=2))
        return 0

    if args.stage == "pilot_a_10k":
        meta = _run_single_workload_pilot(
            make_pilot_a_spec(10_000),
            out_dir=PILOT_ROOT / "pilot_a" / "pa_mixed_10000",
            warmup_repetitions=args.warmups,
            measured_repetitions=args.repetitions,
            ordering_seed=4102,
            collect_explain=not args.skip_explain,
        )
        print(json.dumps(meta, indent=2))
        return 0

    if args.stage == "pilot_a_precheck_100k":
        rep = run_pilot_a_precheck_100k()
        print(json.dumps(rep, indent=2))
        return 0

    if args.stage == "pilot_a_100k":
        pre = json.loads((PILOT_ROOT / "diagnostics" / "pilot_a_100k_precheck.json").read_text(encoding="utf-8"))
        if not pre.get("safe_for_full_2w_5m_runner") and not args.force_100k:
            print("Aborting 100k full runner: precheck flagged insufficient RAM/time headroom.")
            return 2
        meta = _run_single_workload_pilot(
            make_pilot_a_spec(100_000),
            out_dir=PILOT_ROOT / "pilot_a" / "pa_mixed_100000",
            warmup_repetitions=args.warmups,
            measured_repetitions=args.repetitions,
            ordering_seed=4103,
            collect_explain=not args.skip_explain,
        )
        print(json.dumps(meta, indent=2))
        return 0

    if args.stage == "pilot_b":
        specs = make_pilot_b_specs(args.calibrated_docs)
        for idx, spec in enumerate(specs):
            meta = _run_single_workload_pilot(
                spec,
                out_dir=PILOT_ROOT / "pilot_b" / spec.workload_id.lower(),
                warmup_repetitions=args.warmups,
                measured_repetitions=args.repetitions,
                ordering_seed=4110 + idx,
                collect_explain=not args.skip_explain,
            )
            print(
                f"[Pilot B {idx+1}/{len(specs)}] {spec.workload_id}: "
                f"status={meta['experiment_status']} wall={meta['runner_wall_s']}s "
                f"avail_ram_after={meta['resource_after']['host_avail_ram_gb']}GB"
            )
        return 0

    if args.stage == "pilot_c":
        specs = make_pilot_c_specs(args.calibrated_docs)
        for idx, spec in enumerate(specs):
            meta = _run_single_workload_pilot(
                spec,
                out_dir=PILOT_ROOT / "pilot_c" / spec.workload_id.lower(),
                warmup_repetitions=args.warmups,
                measured_repetitions=args.repetitions,
                ordering_seed=4120 + idx,
                collect_explain=not args.skip_explain,
            )
            print(
                f"[Pilot C {idx+1}/{len(specs)}] {spec.workload_id}: "
                f"status={meta['experiment_status']} wall={meta['runner_wall_s']}s "
                f"avail_ram_after={meta['resource_after']['host_avail_ram_gb']}GB"
            )
        return 0

    if args.stage == "diagnostics":
        tel = run_telemetry_overhead_diagnostic(warmup_pairs=2, measured_pairs=10)
        mem = run_memory_diagnostic((1_000, 10_000))
        print("Telemetry overhead summary:", json.dumps(tel["configs"], indent=2))
        print("Memory profile summary:", json.dumps(mem["scales"], indent=2))
        return 0

    if args.stage == "aggregate":
        rep = aggregate_pilot_results()
        print("Database clean:", rep["database_clean"], rep["post_pilot_database_collections"])
        print("Frozen hashes ok:", rep["phase3_freeze_hash_check"]["verified"])
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())

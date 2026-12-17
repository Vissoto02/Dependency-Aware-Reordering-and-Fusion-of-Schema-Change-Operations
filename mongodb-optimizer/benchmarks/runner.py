"""Automated seven-configuration benchmark runner with strict timing and BSON isolation (Phase 3.4B).

Orchestrates reproducible experiments over generated workloads across
`B1, B2, C1, C2, C3, C4, P1`:
- Single fresh accepted plan build per repetition via `measure_plan_build`.
- Isolated single preflight read and non-replanning direct dispatch via
  `execute_accepted_plan_measured`.
- Concurrent lightweight `ScopedMigrationTelemetryListener` 13-metric capture.
- Separate non-timed `P1` (`explicit_dag` vs `prefix_ready`) planner-only
  representation measurements and single DB execution per repetition.
- Complete post-run recursive BSON & schema oracle verification outside timers.
- Separate boundary/negative/fallback control capture and clean CSV/JSON archiving.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import csv
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import sys
import time
from typing import Any, Literal
import uuid

from bson import BSON
import pymongo
from pymongo import MongoClient
from pymongo.database import Database

from src.bson_equivalence import (
    EquivalenceReport,
    compare_complete_migration_states,
    read_collection_documents,
)
from src.types import thaw_bson_value
from src.execution_plans import (
    FALLBACK_REASON_PREFIX,
    MeasuredMigrationResult,
    MigrationConfig,
    P1Representation,
    ReusableExecutionPlan,
    compare_measured_p1_plans,
    execute_accepted_plan_measured,
    measure_plan_build,
)
from src.operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
)
from src.schema import LogicalSchema, LogicalSchemaValidator, SchemaValidationError
from src.types import DataType
from tests.phase3_3_correctness_suite import (
    IndependentExpectedState,
    IndependentOracleUnsupportedError,
    compute_independent_expected_state,
)

from .telemetry import (
    DiagnosticExplainReport,
    MigrationThirteenMetrics,
    ScopedMigrationTelemetryListener,
    WireTelemetrySnapshot,
    collect_plan_explain_diagnostics,
    combine_migration_metrics,
)
from .workload_generator import (
    GeneratedWorkload,
    WorkloadSpec,
    generate_benchmark_workload,
    retarget_generated_workload,
    save_workload_bson_bundle,
)

ACTIVE_SEVEN_CONFIGS: tuple[MigrationConfig, ...] = (
    MigrationConfig.B1,
    MigrationConfig.B2,
    MigrationConfig.C1,
    MigrationConfig.C2,
    MigrationConfig.C3,
    MigrationConfig.C4,
    MigrationConfig.P1,
)


def _memory_info_bytes() -> tuple[int | None, int | None]:
    if sys.platform == "win32":
        try:
            import ctypes

            class _MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            stat = _MEMORYSTATUSEX()
            stat.dwLength = ctypes.sizeof(_MEMORYSTATUSEX)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)):
                return int(stat.ullTotalPhys), int(stat.ullAvailPhys)
        except Exception:
            return None, None
    return None, None


def _hash_directory_py(directory: Path) -> dict[str, str]:
    if not directory.exists():
        return {}
    return {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest().upper()
        for p in sorted(directory.glob("*.py"))
    }


@dataclass(frozen=True)
class BenchmarkRunConfig:
    """Reproducible configuration controlling warm-ups, repetitions, ordering, and outputs."""

    experiment_id: str = ""
    mongo_uri: str = "mongodb://127.0.0.1:27017"
    database_name: str = "sco_research_dev"
    configs: tuple[MigrationConfig, ...] = ACTIVE_SEVEN_CONFIGS
    p1_execution_representation: P1Representation = P1Representation.PREFIX_READY
    measure_both_p1_representations: bool = True
    warmup_repetitions: int = 1
    measured_repetitions: int = 2
    ordering_mode: Literal["balanced_seeded", "fixed"] = "balanced_seeded"
    ordering_seed: int = 3400
    collect_explain_diagnostics: bool = True
    include_fault_injected_fallback_control: bool = True
    save_workload_bson_bundles: bool = True
    collection_prefix: str = "p34b"
    output_dir: str | None = None

    def __post_init__(self) -> None:
        if not self.experiment_id:
            ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            object.__setattr__(self, "experiment_id", f"{ts}_{uuid.uuid4().hex[:6]}")
        if not self.configs:
            raise ValueError("configs must be non-empty.")
        if type(self.warmup_repetitions) is not int or self.warmup_repetitions < 0:
            raise ValueError("warmup_repetitions must be >= 0.")
        if type(self.measured_repetitions) is not int or self.measured_repetitions < 1:
            raise ValueError("measured_repetitions must be >= 1.")
        if self.ordering_mode not in ("balanced_seeded", "fixed"):
            raise ValueError(f"Unsupported ordering_mode: {self.ordering_mode!r}")

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["configs"] = [c.value for c in self.configs]
        d["p1_execution_representation"] = self.p1_execution_representation.value
        return d


@dataclass(frozen=True)
class BenchmarkEnvironmentMetadata:
    """Captured software, hardware, MongoDB limit, and source provenance snapshot."""

    experiment_id: str
    captured_utc: str
    python_version: str
    pymongo_version: str
    mongodb_version: str
    mongodb_git_version: str
    os_platform: str
    cpu_processor: str
    cpu_logical_cores: int | None
    total_ram_bytes: int | None
    available_ram_bytes: int | None
    mongo_uri: str
    database_name: str
    write_concern_acknowledged: bool
    write_concern_document: dict[str, Any]
    read_preference_name: str
    server_limits: dict[str, Any]
    src_sha256: dict[str, str]
    benchmarks_sha256: dict[str, str]
    runner_config: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def collect_environment_metadata(
    db: Database[Any],
    run_config: BenchmarkRunConfig,
    *,
    repo_root: Path | None = None,
) -> BenchmarkEnvironmentMetadata:
    root = repo_root or Path(__file__).resolve().parents[1]
    build_info = db.command("buildInfo")
    hello_info = db.command("hello")
    wc = db.write_concern
    rp = db.read_preference
    total_ram, avail_ram = _memory_info_bytes()
    return BenchmarkEnvironmentMetadata(
        experiment_id=run_config.experiment_id,
        captured_utc=datetime.now(timezone.utc).isoformat(),
        python_version=platform.python_version(),
        pymongo_version=pymongo.__version__,
        mongodb_version=str(build_info.get("version", "unknown")),
        mongodb_git_version=str(build_info.get("gitVersion", "unknown")),
        os_platform=f"{platform.system()} {platform.release()} ({platform.version()})",
        cpu_processor=platform.processor() or "unknown",
        cpu_logical_cores=os.cpu_count(),
        total_ram_bytes=total_ram,
        available_ram_bytes=avail_ram,
        mongo_uri=run_config.mongo_uri,
        database_name=db.name,
        write_concern_acknowledged=bool(getattr(wc, "acknowledged", False)),
        write_concern_document=dict(getattr(wc, "document", {}) or {}),
        read_preference_name=str(getattr(rp, "name", "unknown")),
        server_limits={
            "maxBsonObjectSize": hello_info.get("maxBsonObjectSize"),
            "maxMessageSizeBytes": hello_info.get("maxMessageSizeBytes"),
            "maxWriteBatchSize": hello_info.get("maxWriteBatchSize"),
            "documented_local_pipeline_stage_limit": 1000,
        },
        src_sha256=_hash_directory_py(root / "src"),
        benchmarks_sha256=_hash_directory_py(root / "benchmarks"),
        runner_config=run_config.to_dict(),
    )


@dataclass(frozen=True)
class RawObservationRecord:
    """Single execution observation row (CSV/JSON consistent schema across all fields)."""

    experiment_id: str
    run_id: str
    workload_id: str
    workload_family: str
    workload_fingerprint: str
    dataset_fingerprint: str
    script_fingerprint: str
    dataset_seed: int
    workload_seed: int
    doc_count_mode: str
    requested_doc_count: int
    actual_doc_count_total: int
    actual_collection_count: int
    requested_sco_count: int
    actual_sco_count: int
    actual_dependency_density: float
    intra_collection_dependency_density: float
    feasibility_status: str
    matched_comparison_eligible: bool
    is_warmup: bool
    repetition_index: int
    execution_order_position: int
    requested_config: str
    actual_config: str | None
    requested_scheduler_representation: str | None
    actual_scheduler_representation: str | None
    p1_alt_representation: str | None
    p1_alt_planning_time_ms: float | None
    p1_equivalence_verified: bool | None
    status: str
    failure_phase: str | None
    error_type: str | None
    error_message: str | None
    failed_phase_elapsed_ms: float | None
    planning_time_ms: float | None
    preflight_read_time_ms: float | None
    execution_time_ms: float | None
    end_to_end_time_ms: float | None
    logical_sco_count: int | None
    planned_client_call_count: int | None
    actual_client_api_call_count: int | None
    native_modifier_entry_count: int | None
    pipeline_update_entry_count: int | None
    aggregation_stage_count: int | None
    aggregation_stages_before_consolidation: int | None
    aggregation_stages_eliminated: int | None
    displaced_occurrence_count: int | None
    fused_operation_count: int | None
    planned_update_entry_count: int | None
    actual_wire_update_entry_count: int
    wire_update_command_attempts: int
    wire_update_command_succeeded: int
    wire_update_command_failed: int
    wire_update_command_incomplete: int
    wire_update_command_clean_write_success: int
    wire_update_command_with_errors: int
    wire_update_write_error_commands: int
    wire_update_write_concern_error_commands: int
    wire_update_write_error_count: int
    wire_update_write_concern_error_count: int
    wire_entries_clean_succeeded: int
    wire_entries_attempted_without_write_error_in_err_batch: int
    wire_entries_with_write_concern_error: int
    wire_entries_attempted_before_write_error: int
    wire_entries_write_error: int
    wire_entries_ordered_unattempted: int
    wire_entries_command_failed: int
    wire_entries_unknown_outcome: int
    wire_reply_docs_matched: int | None
    wire_reply_docs_modified: int | None
    wire_reply_docs_upserted: int | None
    fallback_used: bool
    fallback_reason: str | None
    actual_emitted_occurrence_indices: str
    docs_matched: int | None
    docs_modified: int | None
    partial_docs_matched: int | None
    partial_docs_modified: int | None
    initial_reset_verified: bool
    correctness_verified: bool
    independent_oracle_verified: bool | None
    b1_differential_verified: bool | None
    verification_method: str
    mismatch_details: str
    write_concern_acknowledged: bool | None
    explain_total_docs_examined: int | None
    explain_n_would_modify: int | None
    explain_execution_stages: str
    config_feasibility: str = "feasible"
    outcome_classification: str = "pending_verification"
    unexpected_failure: bool = False
    static_matched_comparison_eligible: bool = True

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class P1PlannerObservationRecord:
    """Separated planner-only comparison row between explicit-DAG and prefix-ready P1."""

    experiment_id: str
    observation_id: str
    workload_id: str
    workload_family: str
    workload_fingerprint: str
    is_warmup: bool
    repetition_index: int
    actual_sco_count: int
    actual_dag_edge_count: int
    actual_dependency_density: float
    explicit_dag_planning_time_ms: float
    explicit_dag_node_count: int
    explicit_dag_edge_count: int
    prefix_ready_planning_time_ms: float
    prefix_ready_dag_node_count: int
    prefix_ready_dag_edge_count: int
    representations_equivalent: bool
    equivalence_mismatch_summary: str | None
    executed_representation: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class BoundaryObservationRecord:
    """Separated negative, feasibility-limit, or fault-injected fallback observation."""

    experiment_id: str
    control_id: str
    workload_id: str
    boundary_category: str
    feasibility_status: str
    requested_config: str
    actual_config: str | None
    fault_injected: bool
    status: str
    failure_phase: str | None
    error_type: str | None
    error_message: str | None
    planning_time_ms: float | None
    preflight_read_time_ms: float | None
    execution_time_ms: float | None
    end_to_end_time_ms: float | None
    failed_phase_elapsed_ms: float | None
    actual_client_api_call_count: int | None
    wire_update_command_attempts: int
    wire_update_command_succeeded: int
    wire_update_command_failed: int
    wire_update_command_clean_write_success: int
    wire_update_command_with_errors: int
    wire_update_write_error_count: int
    wire_entries_ordered_unattempted: int
    actual_wire_update_entry_count: int
    fallback_used: bool
    fallback_reason: str | None
    docs_matched: int | None
    docs_modified: int | None
    partial_docs_matched: int | None
    partial_docs_modified: int | None
    notes: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def restore_and_verify_collections(
    db: Database[Any],
    initial_docs_by_coll: Mapping[str, Sequence[Mapping[str, Any]]],
    initial_schema: LogicalSchema,
) -> dict[str, list[dict[str, Any]]]:
    """Restore exact typed initial datasets and assert clean state parity outside timers."""
    expected_copy: dict[str, list[dict[str, Any]]] = {}
    for pname, docs in initial_docs_by_coll.items():
        db.drop_collection(pname)
        detached = [{k: thaw_bson_value(v) for k, v in d.items()} for d in docs]
        if detached:
            db[pname].insert_many([{k: thaw_bson_value(v) for k, v in d.items()} for d in detached])
        else:
            db.create_collection(pname)
        expected_copy[pname] = detached

    target_tuple = tuple(sorted(expected_copy.keys()))
    restored = {pname: read_collection_documents(db, pname) for pname in target_tuple}
    report: EquivalenceReport = compare_complete_migration_states(
        left_docs_by_coll=restored,
        right_docs_by_coll=expected_copy,
        left_schema=initial_schema,
        right_schema=initial_schema.copy(),
        initial_docs_by_coll=expected_copy,
        touched_fields_by_coll={pname: set() for pname in target_tuple},
        target_collections=target_tuple,
    )
    if not report.equivalent or not report.complete_migration_verified:
        raise AssertionError(
            f"Initial dataset restoration failed verification: {report.format_summary()}"
        )
    return expected_copy


def _configuration_schedule_order(
    configs: Sequence[MigrationConfig],
    *,
    ordering_mode: str,
    ordering_seed: int,
    workload_index: int,
    is_warmup: bool,
    rep_index: int,
) -> tuple[MigrationConfig, ...]:
    if ordering_mode == "fixed":
        return tuple(configs)
    rng = random.Random(f"{ordering_seed}:{workload_index}:{0 if is_warmup else 1}")
    base = list(configs)
    rng.shuffle(base)
    shift = rep_index % len(base)
    rotated = base[shift:] + base[:shift]
    return tuple(rotated)


def _write_csv(path: Path, rows: Sequence[dict[str, Any]], fieldnames: Sequence[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(fieldnames))
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def _build_raw_record(
    *,
    run_config: BenchmarkRunConfig,
    run_id: str,
    workload: GeneratedWorkload,
    is_warmup: bool,
    rep_idx: int,
    order_pos: int,
    cfg: MigrationConfig,
    measured: MeasuredMigrationResult,
    metrics: MigrationThirteenMetrics,
    p1_alt_rep: str | None,
    p1_alt_ms: float | None,
    p1_eq_ok: bool | None,
    reset_verified: bool,
    corr_ok: bool,
    indep_ok: bool | None,
    b1_ok: bool | None,
    ver_method: str,
    mismatches: Sequence[str],
    explain_report: DiagnosticExplainReport | None,
) -> RawObservationRecord:
    spec = workload.spec
    act = workload.actual_metrics
    rec = RawObservationRecord(
        experiment_id=run_config.experiment_id,
        run_id=run_id,
        workload_id=spec.workload_id,
        workload_family=spec.family.value,
        workload_fingerprint=workload.workload_fingerprint,
        dataset_fingerprint=workload.dataset_fingerprint,
        script_fingerprint=workload.script_fingerprint,
        dataset_seed=spec.dataset_seed,
        workload_seed=spec.workload_seed,
        doc_count_mode=spec.doc_count_mode,
        requested_doc_count=spec.requested_doc_count,
        actual_doc_count_total=act.actual_doc_count_total,
        actual_collection_count=act.actual_collection_count,
        requested_sco_count=spec.requested_sco_count,
        actual_sco_count=act.actual_sco_count,
        actual_dependency_density=act.actual_dependency_density,
        intra_collection_dependency_density=act.intra_collection_dependency_density,
        feasibility_status=act.feasibility_status,
        matched_comparison_eligible=act.matched_comparison_eligible,
        static_matched_comparison_eligible=act.matched_comparison_eligible,
        is_warmup=is_warmup,
        repetition_index=rep_idx,
        execution_order_position=order_pos,
        requested_config=cfg.value,
        actual_config=metrics.actual_config,
        requested_scheduler_representation=metrics.requested_scheduler_representation,
        actual_scheduler_representation=metrics.actual_scheduler_representation,
        p1_alt_representation=p1_alt_rep,
        p1_alt_planning_time_ms=round(p1_alt_ms, 6) if p1_alt_ms is not None else None,
        p1_equivalence_verified=p1_eq_ok,
        status=measured.status,
        failure_phase=measured.failure_phase,
        error_type=measured.error_type,
        error_message=measured.error_message,
        failed_phase_elapsed_ms=(
            round(measured.failed_phase_elapsed_ms, 6)
            if measured.failed_phase_elapsed_ms is not None
            else None
        ),
        planning_time_ms=(
            round(measured.planning_time_ms, 6)
            if measured.planning_time_ms is not None
            else None
        ),
        preflight_read_time_ms=(
            round(measured.preflight_read_time_ms, 6)
            if measured.preflight_read_time_ms is not None
            else None
        ),
        execution_time_ms=(
            round(measured.execution_time_ms, 6)
            if measured.execution_time_ms is not None
            else None
        ),
        end_to_end_time_ms=(
            round(measured.end_to_end_time_ms, 6)
            if measured.end_to_end_time_ms is not None
            else None
        ),
        logical_sco_count=metrics.logical_sco_count,
        planned_client_call_count=metrics.planned_client_call_count,
        actual_client_api_call_count=metrics.actual_client_api_call_count,
        native_modifier_entry_count=metrics.native_modifier_entry_count,
        pipeline_update_entry_count=metrics.pipeline_update_entry_count,
        aggregation_stage_count=metrics.aggregation_stage_count,
        aggregation_stages_before_consolidation=metrics.aggregation_stages_before_consolidation,
        aggregation_stages_eliminated=metrics.aggregation_stages_eliminated,
        displaced_occurrence_count=metrics.displaced_occurrence_count,
        fused_operation_count=metrics.fused_operation_count,
        planned_update_entry_count=metrics.planned_update_entry_count,
        actual_wire_update_entry_count=metrics.actual_wire_update_entry_count,
        wire_update_command_attempts=metrics.wire_update_command_attempts,
        wire_update_command_succeeded=metrics.wire_update_command_succeeded,
        wire_update_command_failed=metrics.wire_update_command_failed,
        wire_update_command_incomplete=metrics.wire_update_command_incomplete,
        wire_update_command_clean_write_success=metrics.wire_update_command_clean_write_success,
        wire_update_command_with_errors=metrics.wire_update_command_with_errors,
        wire_update_write_error_commands=metrics.wire_update_write_error_commands,
        wire_update_write_concern_error_commands=metrics.wire_update_write_concern_error_commands,
        wire_update_write_error_count=metrics.wire_update_write_error_count,
        wire_update_write_concern_error_count=metrics.wire_update_write_concern_error_count,
        wire_entries_clean_succeeded=metrics.wire_entries_clean_succeeded,
        wire_entries_attempted_without_write_error_in_err_batch=(
            metrics.wire_entries_attempted_without_write_error_in_err_batch
        ),
        wire_entries_with_write_concern_error=metrics.wire_entries_with_write_concern_error,
        wire_entries_attempted_before_write_error=metrics.wire_entries_attempted_before_write_error,
        wire_entries_write_error=metrics.wire_entries_write_error,
        wire_entries_ordered_unattempted=metrics.wire_entries_ordered_unattempted,
        wire_entries_command_failed=metrics.wire_entries_command_failed,
        wire_entries_unknown_outcome=metrics.wire_entries_unknown_outcome,
        wire_reply_docs_matched=metrics.wire_reply_docs_matched,
        wire_reply_docs_modified=metrics.wire_reply_docs_modified,
        wire_reply_docs_upserted=metrics.wire_reply_docs_upserted,
        fallback_used=metrics.fallback_used,
        fallback_reason=metrics.fallback_reason,
        actual_emitted_occurrence_indices=json.dumps(list(metrics.actual_emitted_occurrence_indices)),
        docs_matched=metrics.docs_matched,
        docs_modified=metrics.docs_modified,
        partial_docs_matched=metrics.partial_docs_matched,
        partial_docs_modified=metrics.partial_docs_modified,
        initial_reset_verified=reset_verified,
        correctness_verified=corr_ok,
        independent_oracle_verified=indep_ok,
        b1_differential_verified=b1_ok,
        verification_method=ver_method,
        mismatch_details=json.dumps(list(mismatches)),
        write_concern_acknowledged=measured.write_concern_acknowledged,
        explain_total_docs_examined=(
            explain_report.explain_total_docs_examined if explain_report else None
        ),
        explain_n_would_modify=(
            explain_report.explain_n_would_modify if explain_report else None
        ),
        explain_execution_stages=(
            json.dumps(list(explain_report.explain_execution_stages))
            if explain_report
            else "[]"
        ),
    )
    cls_res = classify_raw_observation(
        rec,
        infeasible_configs=act.infeasible_configs,
        uncertain_configs=act.uncertain_configs,
    )
    return replace(
        rec,
        config_feasibility=cls_res["config_feasibility"],
        outcome_classification=cls_res["outcome_classification"],
        unexpected_failure=cls_res["unexpected_failure"],
    )


@dataclass(frozen=True)
class BenchmarkRunResult:
    """Complete archived result bundle returned by BenchmarkRunner.run()."""

    environment_metadata: BenchmarkEnvironmentMetadata
    workload_manifests: tuple[dict[str, Any], ...]
    raw_observations: tuple[RawObservationRecord, ...]
    p1_planner_observations: tuple[P1PlannerObservationRecord, ...]
    boundary_observations: tuple[BoundaryObservationRecord, ...]
    explain_diagnostics: tuple[dict[str, Any], ...]
    output_dir: Path | None
    pre_existing_collections_preserved: bool
    stray_runner_collections: tuple[str, ...]
    post_database_collections: tuple[str, ...]
    experiment_status: str = "completed"
    abort_error_type: str | None = None
    abort_error_message: str | None = None


def _compute_touched_fields_by_coll(
    operations: Sequence[Any],
    scoped_collections: Sequence[str],
) -> dict[str, set[str]]:
    """Derive exact per-collection touched fields solely from original indexed SCO footprints."""
    touched: dict[str, set[str]] = {str(c): set() for c in scoped_collections}
    for occ in operations:
        op = occ.to_operation() if hasattr(occ, "to_operation") else occ
        cname = str(op.collection)
        bucket = touched.setdefault(cname, set())
        if isinstance(op, AddAttrOp):
            bucket.add(op.attribute)
        elif isinstance(op, DeleteFeatureOp):
            bucket.update(op.attributes)
        elif isinstance(op, RenameFeatureOp):
            bucket.update((op.source_attribute, op.target_attribute))
        elif isinstance(op, CastAttrOp):
            bucket.update(op.attributes)
    return touched


def _collection_digest(db: Database[Any], cname: str) -> tuple[int, str]:
    count = int(db[cname].count_documents({}))
    h = hashlib.sha256()
    limit = 200 if count <= 200 else 10
    for doc in db[cname].find({}, sort=[("_id", 1)]).limit(limit):
        h.update(bytes(BSON.encode(doc)))
    return count, h.hexdigest()


def _snapshot_pre_existing_collections(db: Database[Any]) -> dict[str, tuple[int, str]]:
    """Snapshot ALL collections in `db` regardless of prefix before runner execution."""
    return {
        cname: _collection_digest(db, cname)
        for cname in sorted(db.list_collection_names())
    }


def _verify_pre_existing_preserved(
    db: Database[Any],
    pre_snapshot: Mapping[str, tuple[int, str]],
) -> bool:
    current = set(db.list_collection_names())
    for cname, expected_sig in pre_snapshot.items():
        if cname not in current:
            return False
        if _collection_digest(db, cname) != expected_sig:
            return False
    return True


def _allocate_runner_collection_names(
    cfg: BenchmarkRunConfig,
    scope_tag: str,
    logical_colls: Sequence[str],
    pre_existing_names: set[str],
    created_colls: set[str],
) -> dict[str, str]:
    """Allocate runner-owned collection names guaranteed disjoint from pre-existing DB collections."""
    reserved = pre_existing_names | created_colls
    mapping: dict[str, str] = {}
    for lc in logical_colls:
        cand = f"{cfg.collection_prefix}_{cfg.experiment_id}_{scope_tag}_{lc}"
        while cand in reserved:
            cand = f"{cfg.collection_prefix}_{cfg.experiment_id}_r{uuid.uuid4().hex[:6]}_{scope_tag}_{lc}"
        reserved.add(cand)
        created_colls.add(cand)
        mapping[str(lc)] = cand
    return mapping


def _drop_runner_owned_collection(
    db: Database[Any],
    cname: str,
    *,
    pre_existing_names: set[str],
    created_colls: set[str],
) -> None:
    if cname in pre_existing_names or cname not in created_colls:
        raise RuntimeError(
            f"Refusing to drop collection {cname!r} not owned by this runner run."
        )
    db.drop_collection(cname)


def _append_jsonl(path: Path | None, payload: Mapping[str, Any]) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(payload, default=str) + "\n")
        fh.flush()


def _failed_planning_result(
    *,
    config: MigrationConfig,
    p1_rep: P1Representation | None,
    exc: Exception,
    elapsed_ms: float | None,
) -> MeasuredMigrationResult:
    return MeasuredMigrationResult(
        status="failed_planning",
        failure_phase="planning",
        error_type=type(exc).__name__,
        error_message=str(exc),
        plan=None,
        execution_result=None,
        requested_config=config,
        actual_config=None,
        requested_scheduler_representation=p1_rep.value if p1_rep else None,
        scheduler_representation=None,
        fallback_used=False,
        fallback_reason=None,
        accounting=None,
        planning_time_ms=None,
        preflight_read_time_ms=None,
        execution_time_ms=None,
        end_to_end_time_ms=None,
        failed_phase_elapsed_ms=elapsed_ms,
        actual_client_api_call_count=0,
    )


_CONFIG_ORDER_IDX: dict[str, int] = {c.value: idx for idx, c in enumerate(ACTIVE_SEVEN_CONFIGS)}


def _has_bson_size_limit_evidence(error_type: str | None, error_message: str | None) -> bool:
    """Return True only when exception/message provides documented BSON 16 MiB size-limit evidence."""
    if error_type == "DocumentTooLarge":
        return True
    if error_type not in ("PlanExecutionError", "WriteError", "BulkWriteError", "OperationFailure"):
        return False
    msg = (error_message or "").lower()
    return any(
        token in msg
        for token in (
            "bsonobjtoolarge",
            "bsonobj size",
            "size must be between 0 and",
            "resulting document",
            "would be larger than maximum size",
            "document too large",
            "exceeds maxbsonobjectsize",
            "10334",
            "17419",
            "16777216",
            "16mb",
        )
    )


def _has_stage_limit_evidence(error_type: str | None, error_message: str | None) -> bool:
    """Return True only for documented MongoDB aggregation pipeline length limit failures."""
    if error_type not in ("PlanExecutionError", "WriteError", "BulkWriteError", "OperationFailure"):
        return False
    msg = (error_message or "").lower()
    return any(
        token in msg
        for token in (
            "7749501",
            "pipeline length must be no longer than",
            "pipeline length",
            "no longer than 1000 stages",
            "maximum pipeline length",
            "max pipeline length",
        )
    )


def _has_memory_limit_evidence(error_type: str | None, error_message: str | None) -> bool:
    """Return True only for documented MongoDB execution memory-limit errors."""
    if error_type not in ("PlanExecutionError", "WriteError", "BulkWriteError", "OperationFailure"):
        return False
    msg = (error_message or "").lower()
    return any(
        token in msg
        for token in (
            "exceededmemorylimit",
            "exceeded memory limit",
            "'code': 168",
            '"code": 168',
            "code 168",
            "'code': 292",
            '"code": 292',
            "code 292",
        )
    )


def _is_runtime_server_limit_error(error_type: str | None, error_message: str | None) -> bool:
    """Return True only for documented MongoDB server-limit / BSON-size / stage-limit execution errors."""
    return (
        _has_bson_size_limit_evidence(error_type, error_message)
        or _has_stage_limit_evidence(error_type, error_message)
        or _has_memory_limit_evidence(error_type, error_message)
    )


def _matches_expected_infeasible_failure(
    expected_reason: str,
    record: RawObservationRecord | BoundaryObservationRecord,
) -> tuple[bool, str]:
    """Verify exact correspondence between predicted infeasibility category, phase, exception, and evidence."""
    if record.error_type == "PlanIntegrityError":
        return False, "PlanIntegrityError is always an unexpected failure regardless of static feasibility."
    if record.failure_phase in ("reset", "dispatch_verification", "p1_equivalence"):
        return False, f"Failure phase {record.failure_phase!r} is never an expected server-limit failure."

    if expected_reason in ("exceeds_stored_doc_16mb", "exceeds_single_update_spec_16mb"):
        if record.status != "failed_execution" or record.failure_phase != "execution":
            return (
                False,
                f"Expected execution-phase 16 MiB failure for {expected_reason!r}, "
                f"got status={record.status!r} phase={record.failure_phase!r} err={record.error_type!r}.",
            )
        if not _has_bson_size_limit_evidence(record.error_type, record.error_message):
            return (
                False,
                f"Expected BSON size-limit failure evidence for {expected_reason!r}, "
                f"got error_type={record.error_type!r} error_message={record.error_message!r}.",
            )
        return True, f"Verified execution-phase BSON size-limit failure ({expected_reason})."

    if expected_reason == "exceeds_1000_pipeline_stages":
        if record.status != "failed_execution" or record.failure_phase != "execution":
            return (
                False,
                f"Expected execution-phase stage-limit failure for {expected_reason!r}, "
                f"got status={record.status!r} phase={record.failure_phase!r} err={record.error_type!r}.",
            )
        if not _has_stage_limit_evidence(record.error_type, record.error_message):
            return (
                False,
                f"Expected MongoDB pipeline-length limit evidence for {expected_reason!r}, "
                f"got error_type={record.error_type!r} error_message={record.error_message!r}.",
            )
        return True, f"Verified execution-phase pipeline stage-limit failure ({expected_reason})."

    if expected_reason.startswith("planning_failed:"):
        expected_exc = expected_reason.split(":", 1)[1]
        if expected_exc == "PlanIntegrityError":
            return False, "PlanIntegrityError cannot be normalized as an expected feasibility failure."
        if (
            record.status == "failed_planning"
            and record.failure_phase == "planning"
            and record.error_type == expected_exc
        ):
            return True, f"Verified expected planning exception {expected_exc!r}."
        return (
            False,
            f"Expected planning failure {expected_exc!r}, got status={record.status!r} "
            f"phase={record.failure_phase!r} error_type={record.error_type!r}.",
        )

    if expected_reason == "empty_collection_preflight":
        if record.status == "failed_preflight" and record.failure_phase == "preflight":
            return True, "Verified expected empty-collection preflight failure."
        return False, f"Expected preflight failure, got status={record.status!r} phase={record.failure_phase!r}."

    if expected_reason == "expected_invalid_input":
        if (
            record.status == "failed_planning"
            and record.failure_phase == "planning"
            and record.error_type in ("SchemaValidationError", "UnsupportedOperationError", "DependencyAnalysisError", "ValueError")
        ):
            return True, f"Verified expected validation planning rejection ({record.error_type})."
        return (
            False,
            f"Expected logical validation planning rejection, got status={record.status!r} "
            f"phase={record.failure_phase!r} error_type={record.error_type!r}.",
        )

    if expected_reason == "expected_runtime_failure":
        if (
            record.status == "failed_execution"
            and record.failure_phase == "execution"
            and record.error_type in ("PlanExecutionError", "WriteError", "BulkWriteError", "OperationFailure", "DocumentTooLarge")
        ):
            return True, f"Verified expected runtime execution error ({record.error_type})."
        return (
            False,
            f"Expected execution-phase runtime write failure, got status={record.status!r} "
            f"phase={record.failure_phase!r} error_type={record.error_type!r}.",
        )

    return False, f"Unrecognized or unverified infeasible category {expected_reason!r} for failure {record.error_type!r}."


def _is_record_clean_matched_eligible(
    rec: RawObservationRecord,
    *,
    require_p1_pair_eq: bool = False,
) -> bool:
    """Return True iff an executed observation satisfied all contracts for a clean matched run."""
    if rec.status != "succeeded":
        return False
    if rec.actual_config != rec.requested_config:
        return False
    if rec.fallback_used:
        return False
    if not rec.initial_reset_verified or not rec.correctness_verified:
        return False
    if rec.verification_method in (
        "pending_b1",
        "unverified",
        "execution_failed",
        "independent_only_b1_failed",
    ):
        return False
    if rec.independent_oracle_verified is False or rec.b1_differential_verified is False:
        return False
    if rec.unexpected_failure:
        return False
    if require_p1_pair_eq and rec.requested_config == "P1" and rec.p1_equivalence_verified is not True:
        return False
    return True


def classify_raw_observation(
    record: RawObservationRecord,
    *,
    infeasible_configs: Mapping[str, str] | None = None,
    uncertain_configs: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Single source of truth classifying one execution row across all eligibility & warmup modes."""
    inf_map = dict(infeasible_configs or {})
    unc_map = dict(uncertain_configs or {})
    cfg_name = record.requested_config

    if cfg_name in inf_map:
        cfg_feasibility = "statically_infeasible"
    elif cfg_name in unc_map:
        cfg_feasibility = "statically_uncertain"
    else:
        cfg_feasibility = "feasible"

    ver_method = record.verification_method
    pending_or_unverified = (
        ver_method in ("pending_b1", "unverified") or not record.initial_reset_verified
    )
    oracle_false = (
        record.independent_oracle_verified is False
        or record.b1_differential_verified is False
    )

    if cfg_feasibility == "statically_infeasible":
        reason = inf_map.get(cfg_name, "statically_infeasible")
        if record.status == "failed_reset":
            outcome = "unexpected_reset_failure"
            unexpected_failure = True
            detail = f"Reset failed on statically infeasible config {cfg_name} ({reason})."
        elif record.status in ("failed_execution", "failed_planning", "failed_preflight"):
            matched_exp, match_detail = _matches_expected_infeasible_failure(reason, record)
            if matched_exp:
                outcome = "expected_infeasible_failure"
                unexpected_failure = False
                detail = f"Expected infeasible failure for {cfg_name} ({reason}, {match_detail})"
            else:
                outcome = f"unexpected_{record.status}"
                unexpected_failure = True
                detail = f"Unexpected failure on statically infeasible {cfg_name} ({reason}): {match_detail}"
        elif record.status == "succeeded":
            if (not record.correctness_verified) or oracle_false or pending_or_unverified:
                outcome = "unexpected_correctness_failure"
                unexpected_failure = True
                detail = (
                    f"Infeasible-marked config {cfg_name} ({reason}) succeeded with "
                    f"failed/unverified correctness ({ver_method})."
                )
            else:
                outcome = "unexpected_infeasible_success"
                unexpected_failure = True
                detail = (
                    f"Config {cfg_name} was statically classified infeasible ({reason}) "
                    "but succeeded cleanly on MongoDB; static feasibility classifier is wrong."
                )
        else:
            outcome = f"unexpected_infeasible_{record.status}"
            unexpected_failure = True
            detail = f"Unexpected status {record.status!r} for statically infeasible config {cfg_name}."
    elif cfg_feasibility == "statically_uncertain":
        unc_reason = unc_map.get(cfg_name, "statically_uncertain")
        if record.status == "succeeded":
            if pending_or_unverified:
                outcome = "pending_or_missing_verification"
                unexpected_failure = True
                detail = f"Uncertain config {cfg_name} succeeded without completed verification ({ver_method})."
            elif (not record.correctness_verified) or oracle_false:
                outcome = "unexpected_correctness_failure"
                unexpected_failure = True
                detail = f"Uncertain config {cfg_name} succeeded with corrupted/mismatched DB state."
            else:
                outcome = "uncertain_observed_feasible_pass"
                unexpected_failure = False
                detail = f"Uncertain config {cfg_name} ({unc_reason}) executed and passed complete verification."
        elif record.status == "failed_execution" and _is_runtime_server_limit_error(
            record.error_type, record.error_message
        ):
            outcome = "uncertain_observed_infeasible_server_limit"
            unexpected_failure = False
            detail = f"Uncertain config {cfg_name} ({unc_reason}) hit documented server limit cleanly."
        else:
            outcome = f"unexpected_uncertain_{record.status}"
            unexpected_failure = True
            detail = (
                f"Uncertain config {cfg_name} failed with non-limit error "
                f"(status={record.status}, error_type={record.error_type})."
            )
    else:
        if record.status != "succeeded":
            outcome = f"unexpected_{record.status}"
            unexpected_failure = True
            detail = (
                f"Feasible config {cfg_name} failed "
                f"(status={record.status}, phase={record.failure_phase}, err={record.error_type})."
            )
        elif pending_or_unverified:
            outcome = "pending_or_missing_verification"
            unexpected_failure = True
            detail = (
                f"Feasible config {cfg_name} succeeded without completed verification "
                f"(ver_method={ver_method}, reset_verified={record.initial_reset_verified})."
            )
        elif (not record.correctness_verified) or oracle_false:
            outcome = "unexpected_correctness_failure"
            unexpected_failure = True
            detail = (
                f"Feasible config {cfg_name} failed correctness verification "
                f"(indep={record.independent_oracle_verified}, b1={record.b1_differential_verified}, "
                f"method={ver_method})."
            )
        else:
            outcome = "feasible_verified_pass"
            unexpected_failure = False
            detail = f"Feasible config {cfg_name} succeeded with complete verification."

    return {
        "run_id": record.run_id,
        "workload_id": record.workload_id,
        "requested_config": cfg_name,
        "is_warmup": record.is_warmup,
        "matched_comparison_eligible": record.matched_comparison_eligible,
        "config_feasibility": cfg_feasibility,
        "outcome_classification": outcome,
        "unexpected_failure": unexpected_failure,
        "detail": detail,
    }


def classify_boundary_observation(
    record: BoundaryObservationRecord,
    *,
    infeasible_configs: Mapping[str, str] | None = None,
    uncertain_configs: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Classify one boundary/fault control row cleanly against its documented contract."""
    cat = record.boundary_category
    passed = False
    reason = ""

    if record.error_type == "PlanIntegrityError":
        passed = False
        reason = f"Boundary {record.control_id} raised PlanIntegrityError unexpectedly."
    elif cat == "empty_collection_preflight":
        passed = (
            record.status == "failed_preflight"
            and record.failure_phase == "preflight"
            and record.wire_update_command_attempts == 0
            and record.actual_wire_update_entry_count == 0
            and record.wire_entries_ordered_unattempted == 0
        )
        reason = (
            "Preflight aborted with 0 writes as expected."
            if passed
            else f"Boundary {record.control_id} violated empty_collection_preflight: status={record.status}, phase={record.failure_phase}, wire_attempts={record.wire_update_command_attempts}, entries={record.actual_wire_update_entry_count}"
        )
    elif cat == "expected_runtime_failure":
        passed = record.status == "failed_execution" and record.failure_phase == "execution"
        reason = (
            "Runtime write error captured cleanly."
            if passed
            else f"Boundary {record.control_id} violated expected_runtime_failure: status={record.status}, phase={record.failure_phase}"
        )
    elif cat == "partial_config_feasible":
        if infeasible_configs is not None:
            if record.requested_config in infeasible_configs:
                matched_exp, match_detail = _matches_expected_infeasible_failure(
                    infeasible_configs[record.requested_config], record
                )
                passed = matched_exp
                reason = (
                    f"Infeasible config {record.requested_config} failed as expected ({match_detail})"
                    if passed
                    else f"Boundary {record.control_id} {record.requested_config} mismatch: {match_detail}"
                )
            elif record.requested_config in (uncertain_configs or {}):
                passed = record.status == "succeeded" or (
                    record.status == "failed_execution"
                    and _is_runtime_server_limit_error(record.error_type, record.error_message)
                )
                reason = (
                    f"Uncertain boundary config {record.requested_config} settled cleanly."
                    if passed
                    else f"Boundary {record.control_id} uncertain config failed unexpectedly: status={record.status}"
                )
            else:
                passed = record.status == "succeeded"
                reason = (
                    f"Feasible boundary config {record.requested_config} succeeded as expected."
                    if passed
                    else f"Boundary {record.control_id} expected {record.requested_config} succeeded under partial_config_feasible, got {record.status}"
                )
        else:
            if record.requested_config in ("B1", "B2"):
                passed = record.status == "succeeded"
                reason = (
                    "Baseline boundary config succeeded."
                    if passed
                    else f"Boundary {record.control_id} expected {record.requested_config} succeeded under partial_config_feasible, got {record.status}"
                )
            else:
                passed = record.status != "succeeded"
                reason = (
                    "Consolidated boundary config failed exceeding limit as expected."
                    if passed
                    else f"Boundary {record.control_id} expected {record.requested_config} failure under partial_config_feasible, got {record.status}"
                )
    elif cat == "server_limit_exceeded":
        passed = record.status == "classified_infeasible"
        reason = (
            "Classified infeasible without unsafe execution."
            if passed
            else f"Boundary {record.control_id} expected classified_infeasible, got {record.status}"
        )
    elif cat == "expected_invalid_input":
        passed = (
            record.status == "failed_planning"
            and record.wire_update_command_attempts == 0
            and record.actual_wire_update_entry_count == 0
        )
        reason = (
            "Invalid schema op rejected at planning with 0 writes."
            if passed
            else f"Boundary {record.control_id} expected failed_planning with 0 writes, got status={record.status}"
        )
    elif cat == "fault_injected_pre_write_fallback":
        passed = (
            record.fault_injected
            and record.status == "succeeded"
            and record.fallback_used
            and record.actual_config == "C2"
        )
        reason = (
            "Fault-injected pre-write C2 fallback verified."
            if passed
            else "Fault-injected pre-write fallback control did not pass cleanly."
        )
    else:
        passed = False
        reason = f"Boundary {record.control_id} has unknown boundary_category={cat!r}."

    return {
        "control_id": record.control_id,
        "workload_id": record.workload_id,
        "boundary_category": cat,
        "requested_config": record.requested_config,
        "passed": passed,
        "unexpected_failure": not passed,
        "detail": reason,
    }


def reconcile_workload_feasibility(
    manifest: Mapping[str, Any],
    workload_observations: Sequence[RawObservationRecord],
) -> dict[str, Any]:
    """Reconcile static feasibility expectations with live execution without altering immutable bundles."""
    act = manifest.get("actual_metrics", {})
    static_status = str(act.get("feasibility_status", "feasible"))
    static_inf = dict(act.get("infeasible_configs", {}))
    static_unc = dict(act.get("uncertain_configs", {}))
    static_feas = list(act.get("feasible_configs", ()))

    obs_feasible: set[str] = set()
    obs_infeasible: dict[str, str] = dict(static_inf)
    obs_unexpected: dict[str, str] = {}
    fallback_cfgs: set[str] = set()
    seen_cfgs: set[str] = set()
    measured_by_rep: dict[int, list[RawObservationRecord]] = {}

    for rec in workload_observations:
        cfg_name = rec.requested_config
        seen_cfgs.add(cfg_name)
        if not rec.is_warmup:
            measured_by_rep.setdefault(rec.repetition_index, []).append(rec)
        cls_res = classify_raw_observation(
            rec,
            infeasible_configs=static_inf,
            uncertain_configs=static_unc,
        )
        outcome = cls_res["outcome_classification"]
        if cls_res["unexpected_failure"]:
            obs_unexpected[cfg_name] = outcome
            obs_feasible.discard(cfg_name)
        elif rec.fallback_used:
            fallback_cfgs.add(cfg_name)
            obs_feasible.discard(cfg_name)
        elif outcome in ("feasible_verified_pass", "uncertain_observed_feasible_pass"):
            if cfg_name not in obs_unexpected and cfg_name not in obs_infeasible and cfg_name not in fallback_cfgs:
                obs_feasible.add(cfg_name)
        elif outcome == "uncertain_observed_infeasible_server_limit":
            obs_feasible.discard(cfg_name)
            obs_infeasible[cfg_name] = "runtime_observed_server_limit"

    remaining_unc = {k: v for k, v in static_unc.items() if k not in seen_cfgs}
    all_target_cfgs = [c.value for c in ACTIVE_SEVEN_CONFIGS]
    if not workload_observations and static_status not in ("feasible", "partial_config_feasible", "uncertain_requires_execution"):
        return {
            "static_feasibility_status": static_status,
            "observed_feasibility_status": static_status,
            "reconciled_from_uncertain": False,
            "observed_matched_comparison_eligible": bool(act.get("matched_comparison_eligible", False)),
            "observed_feasible_configs": list(static_feas),
            "observed_infeasible_configs": dict(static_inf),
            "remaining_uncertain_configs": dict(static_unc),
            "unexpected_config_failures": {},
        }

    if obs_unexpected:
        observed_status = "observed_unexpected_failure"
    elif remaining_unc:
        observed_status = "uncertain_requires_execution"
    elif all(c in obs_feasible for c in all_target_cfgs):
        observed_status = "feasible"
    elif not obs_feasible and len(obs_infeasible) == len(all_target_cfgs):
        observed_status = "exceeds_server_limit"
    else:
        observed_status = "partial_config_feasible"

    clean_7cfg_measured = any(
        len(rep_rows) == len(ACTIVE_SEVEN_CONFIGS)
        and {r.requested_config for r in rep_rows} == set(all_target_cfgs)
        and all(_is_record_clean_matched_eligible(r) for r in rep_rows)
        for rep_rows in measured_by_rep.values()
    )

    return {
        "static_feasibility_status": static_status,
        "observed_feasibility_status": observed_status,
        "reconciled_from_uncertain": bool(
            static_status == "uncertain_requires_execution" and not remaining_unc
        ),
        "observed_matched_comparison_eligible": bool(
            observed_status == "feasible"
            and not obs_unexpected
            and not fallback_cfgs
            and clean_7cfg_measured
        ),
        "observed_feasible_configs": sorted(obs_feasible, key=lambda x: _CONFIG_ORDER_IDX.get(x, 99)),
        "observed_infeasible_configs": obs_infeasible,
        "remaining_uncertain_configs": remaining_unc,
        "unexpected_config_failures": obs_unexpected,
    }


def evaluate_experiment_verdict(
    *,
    raw_observations: Sequence[RawObservationRecord],
    boundary_observations: Sequence[BoundaryObservationRecord] = (),
    p1_planner_observations: Sequence[P1PlannerObservationRecord] = (),
    workload_manifests: Sequence[Mapping[str, Any]] = (),
    boundaries_requested: Sequence[Any] = (),
    pre_existing_collections_preserved: bool = True,
    stray_runner_collections: Sequence[str] = (),
    require_measured_observation: bool = True,
    require_p1_equivalence: bool = True,
    require_fault_injected_fallback: bool | None = None,
) -> dict[str, Any]:
    """Unified single-source-of-truth experiment verdict used identically by BenchmarkRunner and CLI."""
    inf_by_wid: dict[str, dict[str, str]] = {}
    unc_by_wid: dict[str, dict[str, str]] = {}
    for m in workload_manifests:
        spec_m = m.get("spec", {})
        act_m = m.get("actual_metrics", {})
        wid = spec_m.get("workload_id")
        if wid:
            inf_by_wid[str(wid)] = dict(act_m.get("infeasible_configs", {}))
            unc_by_wid[str(wid)] = dict(act_m.get("uncertain_configs", {}))

    raw_classifications = [
        classify_raw_observation(
            r,
            infeasible_configs=inf_by_wid.get(r.workload_id),
            uncertain_configs=unc_by_wid.get(r.workload_id),
        )
        for r in raw_observations
    ]
    cls_by_idx = list(raw_classifications)

    failures: list[str] = []
    cleanup_failures: list[str] = []
    if stray_runner_collections:
        msg = f"stray_runner_collections={list(stray_runner_collections)}"
        cleanup_failures.append(msg)
        failures.append(msg)
    if not pre_existing_collections_preserved:
        msg = "pre_existing_collections_preserved is False"
        cleanup_failures.append(msg)
        failures.append(msg)

    raw_failures: list[str] = []
    for r, cls_res in zip(raw_observations, raw_classifications):
        if cls_res["unexpected_failure"]:
            msg = f"{r.run_id} [{'warmup' if r.is_warmup else 'measured'}]: {cls_res['detail']}"
            raw_failures.append(msg)
            failures.append(msg)

    p1_failures: list[str] = []
    if require_p1_equivalence:
        p1_ok_cnt = sum(1 for p in p1_planner_observations if p.representations_equivalent)
        if p1_ok_cnt != len(p1_planner_observations):
            msg = f"P1 equivalence failed: {p1_ok_cnt}/{len(p1_planner_observations)} equivalent."
            p1_failures.append(msg)
            failures.append(msg)

    bnd_classifications = [
        classify_boundary_observation(
            b,
            infeasible_configs=inf_by_wid.get(b.workload_id),
            uncertain_configs=unc_by_wid.get(b.workload_id),
        )
        for b in boundary_observations
    ]
    bnd_failures: list[str] = []
    for b_cls in bnd_classifications:
        if b_cls["unexpected_failure"]:
            bnd_failures.append(b_cls["detail"])
            failures.append(b_cls["detail"])

    if boundaries_requested:
        for bw in boundaries_requested:
            wid = getattr(bw, "workload_id", None) or (bw.get("workload_id") if isinstance(bw, Mapping) else None)
            if wid and not any(b.workload_id == wid for b in boundary_observations):
                msg = f"Missing boundary observations for {wid!r}."
                bnd_failures.append(msg)
                failures.append(msg)
        need_fb = (
            True
            if require_fault_injected_fallback is None
            else bool(require_fault_injected_fallback)
        )
    else:
        need_fb = bool(require_fault_injected_fallback) if require_fault_injected_fallback is not None else False

    if need_fb:
        fb_rows = [b for b in boundary_observations if b.boundary_category == "fault_injected_pre_write_fallback"]
        if not fb_rows:
            msg = "Missing fault_injected_pre_write_fallback control observation."
            bnd_failures.append(msg)
            failures.append(msg)

    measured_only = [r for r in raw_observations if not r.is_warmup]
    if require_measured_observation and not measured_only:
        msg = "No measured observations recorded."
        failures.append(msg)

    warmup_only = [r for r in raw_observations if r.is_warmup]
    matched_measured = [r for r in measured_only if r.matched_comparison_eligible]
    feasible_indices = [
        idx
        for idx, c in enumerate(cls_by_idx)
        if c["config_feasibility"] == "feasible"
    ]
    counts = {
        "total_raw_observations": len(raw_observations),
        "warmup_observations": len(warmup_only),
        "measured_observations": len(measured_only),
        "warmup_unexpected_failures": sum(
            1 for r, c in zip(raw_observations, cls_by_idx) if r.is_warmup and c["unexpected_failure"]
        ),
        "measured_unexpected_failures": sum(
            1 for r, c in zip(raw_observations, cls_by_idx) if (not r.is_warmup) and c["unexpected_failure"]
        ),
        "unexpected_failures": len(raw_failures) + len(p1_failures) + len(bnd_failures) + len(cleanup_failures),
        "unexpected_raw_failures": len(raw_failures),
        "measured_succeeded": sum(1 for r in measured_only if r.status == "succeeded"),
        "measured_correctness_verified": sum(1 for r in measured_only if r.correctness_verified),
        "measured_matched_eligible": len(matched_measured),
        "measured_matched_succeeded": sum(1 for r in matched_measured if r.status == "succeeded"),
        "measured_matched_correctness_verified": sum(
            1 for r in matched_measured if r.correctness_verified
        ),
        "measured_partial_feasible": sum(
            1 for r in measured_only if r.feasibility_status == "partial_config_feasible"
        ),
        "measured_uncertain_static": sum(
            1 for r in measured_only if r.feasibility_status == "uncertain_requires_execution"
        ),
        "feasible_config_runs": len(feasible_indices),
        "feasible_config_correctness_verified": sum(
            1 for idx in feasible_indices if raw_observations[idx].correctness_verified
        ),
        "statically_infeasible_expected_failures": sum(
            1 for c in cls_by_idx if c["outcome_classification"] == "expected_infeasible_failure"
        ),
        "pending_b1_observations": sum(
            1 for r in raw_observations if r.verification_method == "pending_b1"
        ),
        "failed_observations": sum(1 for r in raw_observations if r.status != "succeeded"),
        "p1_planner_comparisons": len(p1_planner_observations),
        "p1_equivalences_verified": sum(
            1 for p in p1_planner_observations if p.representations_equivalent
        ),
        "boundary_observations": len(boundary_observations),
        "boundary_failures": len(bnd_failures),
    }
    recommended_status = (
        "completed_with_run_failures" if failures else "completed"
    )
    return {
        "passed": len(failures) == 0,
        "recommended_status": recommended_status,
        "failures": failures,
        "raw_failures": raw_failures,
        "p1_failures": p1_failures,
        "boundary_failures": bnd_failures,
        "cleanup_failures": cleanup_failures,
        "raw_classifications": raw_classifications,
        "boundary_classifications": bnd_classifications,
        "counts": counts,
    }


class BenchmarkRunner:
    """Reproducible seven-configuration benchmark runner reusing Phase 3.4A interfaces."""

    def __init__(self, run_config: BenchmarkRunConfig | None = None) -> None:
        self._config = run_config or BenchmarkRunConfig()

    def _run_boundary_workload(
        self,
        db: Database[Any],
        listener: ScopedMigrationTelemetryListener,
        workload: GeneratedWorkload,
        pre_existing_names: set[str],
        created_colls: set[str],
        *,
        journal_path: Path | None = None,
    ) -> list[BoundaryObservationRecord]:
        cfg = self._config
        records: list[BoundaryObservationRecord] = []
        act = workload.actual_metrics

        if act.feasibility_status == "exceeds_server_limit":
            rec = BoundaryObservationRecord(
                experiment_id=cfg.experiment_id,
                control_id=f"bnd_{workload.spec.workload_id}_limit",
                workload_id=workload.spec.workload_id,
                boundary_category="server_limit_exceeded",
                feasibility_status=act.feasibility_status,
                requested_config="ALL",
                actual_config=None,
                fault_injected=False,
                status="classified_infeasible",
                failure_phase="feasibility_screen",
                error_type="ServerLimitExceeded",
                error_message=act.feasibility_notes,
                planning_time_ms=None,
                preflight_read_time_ms=None,
                execution_time_ms=None,
                end_to_end_time_ms=None,
                failed_phase_elapsed_ms=None,
                actual_client_api_call_count=0,
                wire_update_command_attempts=0,
                wire_update_command_succeeded=0,
                wire_update_command_failed=0,
                wire_update_command_clean_write_success=0,
                wire_update_command_with_errors=0,
                wire_update_write_error_count=0,
                wire_entries_ordered_unattempted=0,
                actual_wire_update_entry_count=0,
                fallback_used=False,
                fallback_reason=None,
                docs_matched=None,
                docs_modified=None,
                partial_docs_matched=None,
                partial_docs_modified=None,
                notes=act.feasibility_notes,
            )
            records.append(rec)
            _append_jsonl(journal_path, {"event": "boundary_recorded", "record": rec.to_dict()})
            return records

        coll_map = _allocate_runner_collection_names(
            cfg,
            workload.spec.workload_id,
            workload.copy_collection_names(),
            pre_existing_names,
            created_colls,
        )
        r_schema, r_ops, r_docs = retarget_generated_workload(workload, db.name, coll_map)
        scoped_target_colls = tuple(sorted(coll_map.values()))

        test_configs: tuple[tuple[MigrationConfig, P1Representation | None], ...] = (
            (MigrationConfig.B2, None),
            (MigrationConfig.P1, cfg.p1_execution_representation),
        )
        for mcfg, prep in test_configs:
            try:
                restore_and_verify_collections(db, r_docs, r_schema)
            except Exception as exc:
                rec = BoundaryObservationRecord(
                    experiment_id=cfg.experiment_id,
                    control_id=f"bnd_{workload.spec.workload_id}_{mcfg.value}",
                    workload_id=workload.spec.workload_id,
                    boundary_category=act.feasibility_status,
                    feasibility_status=act.feasibility_status,
                    requested_config=mcfg.value,
                    actual_config=None,
                    fault_injected=False,
                    status="failed_reset",
                    failure_phase="reset",
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                    planning_time_ms=None,
                    preflight_read_time_ms=None,
                    execution_time_ms=None,
                    end_to_end_time_ms=None,
                    failed_phase_elapsed_ms=None,
                    actual_client_api_call_count=0,
                    wire_update_command_attempts=0,
                    wire_update_command_succeeded=0,
                    wire_update_command_failed=0,
                    wire_update_command_clean_write_success=0,
                    wire_update_command_with_errors=0,
                    wire_update_write_error_count=0,
                    wire_entries_ordered_unattempted=0,
                    actual_wire_update_entry_count=0,
                    fallback_used=False,
                    fallback_reason=None,
                    docs_matched=None,
                    docs_modified=None,
                    partial_docs_matched=None,
                    partial_docs_modified=None,
                    notes=workload.spec.description or act.feasibility_notes,
                )
                records.append(rec)
                _append_jsonl(journal_path, {"event": "boundary_recorded", "record": rec.to_dict()})
                continue

            with listener.capture_window(target_db=db.name, scoped_collections=scoped_target_colls) as slot:
                measured: MeasuredMigrationResult = self._execute_single_boundary_run(
                    db, mcfg, r_ops, r_schema, prep
                )
            wire = slot[0]
            rec = BoundaryObservationRecord(
                experiment_id=cfg.experiment_id,
                control_id=f"bnd_{workload.spec.workload_id}_{mcfg.value}",
                workload_id=workload.spec.workload_id,
                boundary_category=act.feasibility_status,
                feasibility_status=act.feasibility_status,
                requested_config=mcfg.value,
                actual_config=(
                    measured.actual_config.value if measured.actual_config is not None else None
                ),
                fault_injected=False,
                status=measured.status,
                failure_phase=measured.failure_phase,
                error_type=measured.error_type,
                error_message=measured.error_message,
                planning_time_ms=(
                    round(measured.planning_time_ms, 6)
                    if measured.planning_time_ms is not None
                    else None
                ),
                preflight_read_time_ms=(
                    round(measured.preflight_read_time_ms, 6)
                    if measured.preflight_read_time_ms is not None
                    else None
                ),
                execution_time_ms=(
                    round(measured.execution_time_ms, 6)
                    if measured.execution_time_ms is not None
                    else None
                ),
                end_to_end_time_ms=(
                    round(measured.end_to_end_time_ms, 6)
                    if measured.end_to_end_time_ms is not None
                    else None
                ),
                failed_phase_elapsed_ms=(
                    round(measured.failed_phase_elapsed_ms, 6)
                    if measured.failed_phase_elapsed_ms is not None
                    else None
                ),
                actual_client_api_call_count=measured.actual_client_api_call_count,
                wire_update_command_attempts=wire.wire_update_command_attempts,
                wire_update_command_succeeded=wire.wire_update_command_succeeded,
                wire_update_command_failed=wire.wire_update_command_failed,
                wire_update_command_clean_write_success=wire.wire_update_command_clean_write_success,
                wire_update_command_with_errors=wire.wire_update_command_with_errors,
                wire_update_write_error_count=wire.wire_update_write_error_count,
                wire_entries_ordered_unattempted=wire.wire_entries_ordered_unattempted,
                actual_wire_update_entry_count=wire.actual_wire_update_entry_count,
                fallback_used=measured.fallback_used,
                fallback_reason=measured.fallback_reason,
                docs_matched=measured.docs_matched,
                docs_modified=measured.docs_modified,
                partial_docs_matched=measured.partial_docs_matched,
                partial_docs_modified=measured.partial_docs_modified,
                notes=workload.spec.description or act.feasibility_notes,
            )
            records.append(rec)
            _append_jsonl(journal_path, {"event": "boundary_recorded", "record": rec.to_dict()})
        return records

    def _execute_single_boundary_run(
        self,
        db: Database[Any],
        config: MigrationConfig,
        operations: Sequence[Any],
        initial_schema: LogicalSchema,
        p1_rep: P1Representation | None,
    ) -> MeasuredMigrationResult:
        t0_ns = time.perf_counter_ns()
        try:
            built = measure_plan_build(config, operations, initial_schema, p1_representation=p1_rep)
        except Exception as exc:
            elapsed_ms = (time.perf_counter_ns() - t0_ns) / 1_000_000.0
            return _failed_planning_result(
                config=config,
                p1_rep=p1_rep,
                exc=exc,
                elapsed_ms=elapsed_ms,
            )
        return execute_accepted_plan_measured(
            db,
            built,
            expected_initial_schema=initial_schema,
            expected_operations=operations,
            expected_config=config,
            expected_p1_representation=p1_rep,
            raise_on_error=False,
        )

    def _run_fault_injected_fallback_control(
        self,
        db: Database[Any],
        listener: ScopedMigrationTelemetryListener,
        workload: GeneratedWorkload,
        pre_existing_names: set[str],
        created_colls: set[str],
        *,
        journal_path: Path | None = None,
    ) -> BoundaryObservationRecord | None:
        """Exercise an authentic fault-injected post-reorder C2 fallback control cleanly."""
        cfg = self._config
        coll_map = _allocate_runner_collection_names(
            cfg,
            "fbctrl",
            workload.copy_collection_names(),
            pre_existing_names,
            created_colls,
        )
        r_schema, r_ops, r_docs = retarget_generated_workload(workload, db.name, coll_map)
        scoped_colls = tuple(sorted(coll_map.values()))

        c2_ref = measure_plan_build(MigrationConfig.C2, r_ops, r_schema)
        c4_ref = measure_plan_build(MigrationConfig.C4, r_ops, r_schema)
        c2_idxs = list(c2_ref.plan.actual_emitted_occurrence_indices)
        c4_idxs = list(c4_ref.plan.actual_emitted_occurrence_indices)
        orig_idxs = list(range(len(r_ops)))
        if c4_idxs == orig_idxs or c4_idxs == c2_idxs:
            # Construct a clean minimal 3-op workload where C4 genuinely reorders differently from original and C2.
            fb_coll_map = _allocate_runner_collection_names(
                cfg,
                "fbctrl_synth",
                ("coll",),
                pre_existing_names,
                created_colls,
            )
            fb_coll = fb_coll_map["coll"]
            scoped_colls = (fb_coll,)
            r_docs = {fb_coll: [{"_id": f"fb_{i}", "drop_me": i, "stay": "ok"} for i in range(4)]}
            r_schema = LogicalSchema.from_dict(
                db.name,
                {fb_coll: {"drop_me": DataType.INT, "stay": DataType.STRING}},
            )
            r_ops = [
                AddAttrOp(fb_coll, "fb_a", DataType.INT, 1),
                DeleteFeatureOp(fb_coll, "drop_me"),
                AddAttrOp(fb_coll, "fb_b", DataType.INT, 2),
            ]
            c2_ref = measure_plan_build(MigrationConfig.C2, r_ops, r_schema)
            c4_ref = measure_plan_build(MigrationConfig.C4, r_ops, r_schema)
            c2_idxs = list(c2_ref.plan.actual_emitted_occurrence_indices)
            c4_idxs = list(c4_ref.plan.actual_emitted_occurrence_indices)
            orig_idxs = list(range(len(r_ops)))

        class _FaultValidator(LogicalSchemaValidator):
            def validate_and_apply_sequence(self, initial_schema: Any, seq_ops: Any) -> Any:
                idxs = [o.original_index for o in seq_ops if hasattr(o, "original_index")]
                if len(idxs) == len(orig_idxs) and idxs == c4_idxs:
                    raise SchemaValidationError("Fault-injected post-reorder revalidation rejection")
                return super().validate_and_apply_sequence(initial_schema, seq_ops)

        restore_and_verify_collections(db, r_docs, r_schema)
        built = measure_plan_build(
            MigrationConfig.C4,
            r_ops,
            r_schema,
            validator=_FaultValidator(),
        )
        with listener.capture_window(target_db=db.name, scoped_collections=scoped_colls) as slot:
            measured = execute_accepted_plan_measured(
                db,
                built,
                expected_initial_schema=r_schema,
                expected_operations=r_ops,
                expected_config=MigrationConfig.C4,
                raise_on_error=False,
            )
        wire = slot[0]
        rec = BoundaryObservationRecord(
            experiment_id=cfg.experiment_id,
            control_id=f"bnd_fault_fb_{workload.spec.workload_id}",
            workload_id=workload.spec.workload_id,
            boundary_category="fault_injected_pre_write_fallback",
            feasibility_status=workload.actual_metrics.feasibility_status,
            requested_config="C4",
            actual_config=(
                measured.actual_config.value if measured.actual_config is not None else None
            ),
            fault_injected=True,
            status=measured.status,
            failure_phase=measured.failure_phase,
            error_type=measured.error_type,
            error_message=measured.error_message,
            planning_time_ms=(
                round(measured.planning_time_ms, 6) if measured.planning_time_ms is not None else None
            ),
            preflight_read_time_ms=(
                round(measured.preflight_read_time_ms, 6)
                if measured.preflight_read_time_ms is not None
                else None
            ),
            execution_time_ms=(
                round(measured.execution_time_ms, 6) if measured.execution_time_ms is not None else None
            ),
            end_to_end_time_ms=(
                round(measured.end_to_end_time_ms, 6)
                if measured.end_to_end_time_ms is not None
                else None
            ),
            failed_phase_elapsed_ms=(
                round(measured.failed_phase_elapsed_ms, 6)
                if measured.failed_phase_elapsed_ms is not None
                else None
            ),
            actual_client_api_call_count=measured.actual_client_api_call_count,
            wire_update_command_attempts=wire.wire_update_command_attempts,
            wire_update_command_succeeded=wire.wire_update_command_succeeded,
            wire_update_command_failed=wire.wire_update_command_failed,
            wire_update_command_clean_write_success=wire.wire_update_command_clean_write_success,
            wire_update_command_with_errors=wire.wire_update_command_with_errors,
            wire_update_write_error_count=wire.wire_update_write_error_count,
            wire_entries_ordered_unattempted=wire.wire_entries_ordered_unattempted,
            actual_wire_update_entry_count=wire.actual_wire_update_entry_count,
            fallback_used=measured.fallback_used,
            fallback_reason=measured.fallback_reason,
            docs_matched=measured.docs_matched,
            docs_modified=measured.docs_modified,
            partial_docs_matched=measured.partial_docs_matched,
            partial_docs_modified=measured.partial_docs_modified,
            notes=f"Fault-injected fallback verification ({FALLBACK_REASON_PREFIX}); excluded from optimizer wins.",
        )
        _append_jsonl(journal_path, {"event": "boundary_recorded", "record": rec.to_dict()})
        return rec

    def run(
        self,
        workloads_or_specs: Sequence[WorkloadSpec | GeneratedWorkload],
        *,
        boundary_specs: Sequence[WorkloadSpec | GeneratedWorkload] = (),
    ) -> BenchmarkRunResult:
        """Execute all generated workloads and persist full reproducibility artifacts."""
        cfg = self._config
        out_path: Path | None = Path(cfg.output_dir).resolve() if cfg.output_dir else None
        if out_path is not None:
            if out_path.exists() and any(out_path.iterdir()):
                raise FileExistsError(
                    f"Refusing to overwrite non-empty output directory: {out_path}. "
                    "Specify a fresh output directory or unique experiment_id."
                )
            out_path.mkdir(parents=True, exist_ok=True)

        generated_list = [
            w if isinstance(w, GeneratedWorkload) else generate_benchmark_workload(w)
            for w in workloads_or_specs
        ]
        boundary_list = [
            w if isinstance(w, GeneratedWorkload) else generate_benchmark_workload(w)
            for w in boundary_specs
        ]

        obs_journal_path = out_path / "observations_journal.jsonl" if out_path else None
        p1_journal_path = out_path / "p1_journal.jsonl" if out_path else None
        bnd_journal_path = out_path / "boundary_journal.jsonl" if out_path else None

        listener = ScopedMigrationTelemetryListener()
        client: MongoClient[dict[str, Any]] = MongoClient(
            cfg.mongo_uri,
            serverSelectionTimeoutMS=5000,
            event_listeners=[listener],
        )
        created_colls: set[str] = set()
        raw_observations: list[RawObservationRecord] = []
        p1_observations: list[P1PlannerObservationRecord] = []
        boundary_observations: list[BoundaryObservationRecord] = []
        explain_reports_all: list[dict[str, Any]] = []
        manifests: list[dict[str, Any]] = []
        pre_snapshot: dict[str, tuple[int, str]] = {}
        pre_existing_names: set[str] = set()
        env_meta: BenchmarkEnvironmentMetadata | None = None
        preserved = False
        stray: tuple[str, ...] = ()
        post_colls: list[str] = []
        experiment_status = "running"
        abort_error_type: str | None = None
        abort_error_message: str | None = None
        abort_exc: BaseException | None = None

        def _flush_artifacts(status_val: str) -> None:
            if out_path is None:
                return
            out_path.mkdir(parents=True, exist_ok=True)
            for manifest_entry in manifests:
                wid_m = manifest_entry.get("spec", {}).get("workload_id")
                w_rows_m = [r for r in raw_observations if r.workload_id == wid_m]
                manifest_entry["observed_feasibility"] = reconcile_workload_feasibility(
                    manifest_entry, w_rows_m
                )

            if env_meta is not None:
                (out_path / "environment_metadata.json").write_text(
                    json.dumps(env_meta.to_dict(), indent=2), encoding="utf-8"
                )
            (out_path / "workload_manifests.json").write_text(
                json.dumps(manifests, indent=2), encoding="utf-8"
            )
            raw_dicts = [r.to_dict() for r in raw_observations]
            p1_dicts = [r.to_dict() for r in p1_observations]
            bnd_dicts = [r.to_dict() for r in boundary_observations]

            (out_path / "raw_observations.json").write_text(
                json.dumps(raw_dicts, indent=2), encoding="utf-8"
            )
            raw_fields = list(RawObservationRecord.__dataclass_fields__.keys())
            _write_csv(out_path / "raw_observations.csv", raw_dicts, raw_fields)

            (out_path / "p1_planner_observations.json").write_text(
                json.dumps(p1_dicts, indent=2), encoding="utf-8"
            )
            p1_fields = list(P1PlannerObservationRecord.__dataclass_fields__.keys())
            _write_csv(out_path / "p1_planner_observations.csv", p1_dicts, p1_fields)

            (out_path / "boundary_observations.json").write_text(
                json.dumps(bnd_dicts, indent=2), encoding="utf-8"
            )
            bnd_fields = list(BoundaryObservationRecord.__dataclass_fields__.keys())
            _write_csv(out_path / "boundary_observations.csv", bnd_dicts, bnd_fields)

            (out_path / "explain_diagnostics.json").write_text(
                json.dumps(explain_reports_all, indent=2), encoding="utf-8"
            )

            verdict_info = evaluate_experiment_verdict(
                raw_observations=raw_observations,
                boundary_observations=boundary_observations,
                p1_planner_observations=p1_observations,
                workload_manifests=manifests,
                boundaries_requested=(() if status_val == "running" else boundary_specs),
                pre_existing_collections_preserved=(True if status_val == "running" else preserved),
                stray_runner_collections=(() if status_val == "running" else stray),
                require_measured_observation=False,
                require_p1_equivalence=(cfg.measure_both_p1_representations if status_val != "running" else False),
                require_fault_injected_fallback=(
                    bool(
                        status_val != "running"
                        and boundary_specs
                        and cfg.include_fault_injected_fallback_control
                        and any(w.actual_metrics.feasibility_status == "feasible" for w in generated_list)
                    )
                ),
            )
            counts_summary = dict(verdict_info["counts"])
            counts_summary["explain_diagnostic_reports"] = len(explain_reports_all)
            summary = {
                "experiment_id": cfg.experiment_id,
                "phase": "3.4R",
                "experiment_status": status_val,
                "abort_error": (
                    {"type": abort_error_type, "message": abort_error_message}
                    if abort_error_type is not None
                    else None
                ),
                "purpose": "Benchmark infrastructure & telemetry verification (NOT formal performance evaluation or winner selection)",
                "counts": counts_summary,
                "verdict": {
                    "passed": bool(verdict_info["passed"]) and status_val == "completed",
                    "recommended_status": verdict_info["recommended_status"],
                    "failures": verdict_info["failures"],
                },
                "reconciled_feasibility": {
                    m["spec"]["workload_id"]: m["observed_feasibility"]
                    for m in manifests
                    if m.get("observed_feasibility") is not None
                },
                "cleanup": {
                    "pre_existing_collections_preserved": preserved,
                    "pre_existing_sentinel_count": len(pre_snapshot),
                    "stray_runner_collections": list(stray),
                    "post_database_collections": post_colls,
                },
            }
            (out_path / "summary_report.json").write_text(
                json.dumps(summary, indent=2), encoding="utf-8"
            )

        try:
            client.admin.command("ping")
            db = client[cfg.database_name]
            pre_snapshot = _snapshot_pre_existing_collections(db)
            pre_existing_names = set(pre_snapshot.keys())
            env_meta = collect_environment_metadata(db, cfg)

            if out_path is not None and cfg.save_workload_bson_bundles:
                ds_dir = out_path / "datasets"
                for w in generated_list + boundary_list:
                    save_workload_bson_bundle(w, ds_dir)
            _flush_artifacts("running")

            for w_idx, w in enumerate(generated_list):
                if w.actual_metrics.feasibility_status not in (
                    "feasible",
                    "partial_config_feasible",
                    "uncertain_requires_execution",
                ):
                    manifests.append(
                        {
                            "spec": w.spec.to_dict(),
                            "actual_metrics": w.actual_metrics.to_dict(),
                            "static_feasibility": {
                                "feasibility_status": w.actual_metrics.feasibility_status,
                                "matched_comparison_eligible": w.actual_metrics.matched_comparison_eligible,
                                "feasible_configs": list(w.actual_metrics.feasible_configs),
                                "infeasible_configs": dict(w.actual_metrics.infeasible_configs),
                                "uncertain_configs": dict(w.actual_metrics.uncertain_configs),
                                "feasibility_policy_version": w.actual_metrics.feasibility_policy_version,
                                "recorded_server_limits": dict(w.actual_metrics.recorded_server_limits),
                            },
                            "observed_feasibility": None,
                            "fingerprints": {
                                "script_fingerprint": w.script_fingerprint,
                                "dataset_fingerprint": w.dataset_fingerprint,
                                "workload_fingerprint": w.workload_fingerprint,
                            },
                        }
                    )
                    boundary_observations.extend(
                        self._run_boundary_workload(
                            db,
                            listener,
                            w,
                            pre_existing_names,
                            created_colls,
                            journal_path=bnd_journal_path,
                        )
                    )
                    continue

                expect_b1_ref = (
                    MigrationConfig.B1 in cfg.configs
                    and MigrationConfig.B1.value not in w.actual_metrics.infeasible_configs
                )
                coll_map = _allocate_runner_collection_names(
                    cfg,
                    w.spec.workload_id,
                    w.copy_collection_names(),
                    pre_existing_names,
                    created_colls,
                )
                manifests.append(
                    {
                        "spec": w.spec.to_dict(),
                        "actual_metrics": w.actual_metrics.to_dict(),
                        "static_feasibility": {
                            "feasibility_status": w.actual_metrics.feasibility_status,
                            "matched_comparison_eligible": w.actual_metrics.matched_comparison_eligible,
                            "feasible_configs": list(w.actual_metrics.feasible_configs),
                            "infeasible_configs": dict(w.actual_metrics.infeasible_configs),
                            "uncertain_configs": dict(w.actual_metrics.uncertain_configs),
                            "feasibility_policy_version": w.actual_metrics.feasibility_policy_version,
                            "recorded_server_limits": dict(w.actual_metrics.recorded_server_limits),
                        },
                        "observed_feasibility": None,
                        "fingerprints": {
                            "script_fingerprint": w.script_fingerprint,
                            "dataset_fingerprint": w.dataset_fingerprint,
                            "workload_fingerprint": w.workload_fingerprint,
                        },
                        "physical_collections": dict(coll_map),
                    }
                )
                r_schema, r_ops, r_docs = retarget_generated_workload(w, db.name, coll_map)
                scoped_target_colls = tuple(sorted(coll_map.values()))
                touched_by_coll = _compute_touched_fields_by_coll(r_ops, scoped_target_colls)

                # Independent reference computed ONCE per workload strictly outside timing
                indep_state: IndependentExpectedState | None = None
                if w.actual_metrics.independent_oracle_supported:
                    try:
                        indep_state = compute_independent_expected_state(
                            db.name, r_ops, r_schema, r_docs
                        )
                    except IndependentOracleUnsupportedError:
                        indep_state = None

                # Offline initial-state diagnostic explain per config (strictly outside timers)
                explain_by_cfg: dict[MigrationConfig, DiagnosticExplainReport] = {}
                if cfg.collect_explain_diagnostics:
                    restore_and_verify_collections(db, r_docs, r_schema)
                    for ecfg in cfg.configs:
                        eprep = cfg.p1_execution_representation if ecfg == MigrationConfig.P1 else None
                        try:
                            diag_plan_built = measure_plan_build(
                                ecfg, r_ops, r_schema, p1_representation=eprep
                            )
                            erep = collect_plan_explain_diagnostics(db, diag_plan_built.plan)
                        except Exception as exc:
                            erep = DiagnosticExplainReport(
                                requested_config=ecfg.value,
                                actual_config=ecfg.value,
                                scheduler_representation=eprep.value if eprep else None,
                                explain_available=False,
                                explain_scope="per_entry_initial_state_dry_run",
                                multi_entry_note=f"Explain unavailable ({type(exc).__name__}): {exc}",
                                explain_total_docs_examined=None,
                                explain_n_would_modify=None,
                                explain_execution_stages=(),
                                entry_diagnostics=(),
                            )
                        explain_by_cfg[ecfg] = erep
                        explain_reports_all.append(
                            {
                                "workload_id": w.spec.workload_id,
                                **erep.to_dict(),
                            }
                        )

                rep_schedule: list[tuple[bool, int]] = [
                    *((True, r) for r in range(cfg.warmup_repetitions)),
                    *((False, r) for r in range(cfg.measured_repetitions)),
                ]

                for is_warmup, rep_idx in rep_schedule:
                    order = _configuration_schedule_order(
                        cfg.configs,
                        ordering_mode=cfg.ordering_mode,
                        ordering_seed=cfg.ordering_seed,
                        workload_index=w_idx,
                        is_warmup=is_warmup,
                        rep_index=rep_idx,
                    )

                    rep_state: dict[str, Any] = {
                        "pending": [],
                        "b1_ref_docs": None,
                        "b1_ref_schema": None,
                        "b1_succeeded": False,
                        "b1_failed": False,
                        "b1_limit_infeasible": False,
                        "finalized": False,
                    }

                    def _finalize_rep(rs: dict[str, Any] = rep_state) -> None:
                        if rs["finalized"]:
                            return
                        rs["finalized"] = True
                        b1_ok_docs = rs["b1_ref_docs"]
                        b1_ok_schema = rs["b1_ref_schema"]
                        b1_succ = rs["b1_succeeded"]
                        b1_fail = rs["b1_failed"]
                        b1_lim_inf = rs["b1_limit_infeasible"]
                        for item in rs["pending"]:
                            if item["already_final"]:
                                continue
                            measured_i: MeasuredMigrationResult = item["measured"]
                            actual_docs_i = item["actual_docs"]
                            actual_schema_i = item["actual_schema"]
                            indep_ok_i: bool | None = item["indep_ok"]
                            mismatches_i: list[str] = list(item["base_mismatches"])
                            b1_ok_i: bool | None = None

                            if not measured_i.applied or actual_schema_i is None or actual_docs_i is None:
                                corr_ok_i = False
                                ver_method_i = "execution_failed"
                            elif expect_b1_ref:
                                if b1_succ and b1_ok_docs is not None and b1_ok_schema is not None:
                                    rep_b1 = compare_complete_migration_states(
                                        left_docs_by_coll=actual_docs_i,
                                        right_docs_by_coll=b1_ok_docs,
                                        left_schema=actual_schema_i,
                                        right_schema=b1_ok_schema,
                                        initial_docs_by_coll=r_docs,
                                        touched_fields_by_coll=touched_by_coll,
                                        target_collections=scoped_target_colls,
                                    )
                                    b1_ok_i = bool(rep_b1.equivalent and rep_b1.complete_migration_verified)
                                    if not b1_ok_i:
                                        mismatches_i.extend([f"[vs_B1] {mm}" for mm in rep_b1.mismatches])
                                    if indep_ok_i is not None:
                                        ver_method_i = "independent_and_b1_complete"
                                        corr_ok_i = bool(indep_ok_i and b1_ok_i)
                                    else:
                                        ver_method_i = "differential_b1_only"
                                        corr_ok_i = b1_ok_i
                                elif b1_fail:
                                    if b1_lim_inf:
                                        b1_ok_i = None
                                        ver_method_i = (
                                            "independent_only_b1_limit_infeasible"
                                            if indep_ok_i is not None
                                            else "unverified"
                                        )
                                        corr_ok_i = bool(indep_ok_i) if indep_ok_i is not None else False
                                    else:
                                        b1_ok_i = False
                                        mismatches_i.append(
                                            "[B1_ref_failed] Matched repetition B1 baseline failed or did not apply cleanly."
                                        )
                                        corr_ok_i = False
                                        ver_method_i = (
                                            "independent_only_b1_failed"
                                            if indep_ok_i is not None
                                            else "unverified"
                                        )
                                else:
                                    continue
                            else:
                                if indep_ok_i is not None:
                                    ver_method_i = (
                                        "independent_only_b1_infeasible"
                                        if MigrationConfig.B1.value in w.actual_metrics.infeasible_configs
                                        else "independent_only"
                                    )
                                    corr_ok_i = bool(indep_ok_i)
                                else:
                                    ver_method_i = "unverified"
                                    corr_ok_i = False

                            final_rec = _build_raw_record(
                                run_config=cfg,
                                run_id=item["run_id"],
                                workload=w,
                                is_warmup=is_warmup,
                                rep_idx=rep_idx,
                                order_pos=item["order_pos"],
                                cfg=item["cfg"],
                                measured=measured_i,
                                metrics=item["metrics"],
                                p1_alt_rep=item["p1_alt_rep"],
                                p1_alt_ms=item["p1_alt_ms"],
                                p1_eq_ok=item["p1_eq_ok"],
                                reset_verified=item["reset_verified"],
                                corr_ok=corr_ok_i,
                                indep_ok=indep_ok_i,
                                b1_ok=b1_ok_i,
                                ver_method=ver_method_i,
                                mismatches=mismatches_i,
                                explain_report=item["explain"],
                            )
                            raw_observations[item["raw_index"]] = final_rec
                            item["already_final"] = True
                            _append_jsonl(
                                obs_journal_path,
                                {"event": "observation_finalized", "record": final_rec.to_dict()},
                            )

                        rep_recs = [raw_observations[item["raw_index"]] for item in rs["pending"]]
                        rep_cfgs = {r.requested_config for r in rep_recs}
                        rep_matched_ok = (
                            len(rep_recs) == len(ACTIVE_SEVEN_CONFIGS)
                            and rep_cfgs == {c.value for c in ACTIVE_SEVEN_CONFIGS}
                            and all(
                                _is_record_clean_matched_eligible(
                                    r, require_p1_pair_eq=cfg.measure_both_p1_representations
                                )
                                for r in rep_recs
                            )
                        )
                        for item in rs["pending"]:
                            cur_rec = raw_observations[item["raw_index"]]
                            if cur_rec.matched_comparison_eligible != rep_matched_ok:
                                upd_rec = replace(cur_rec, matched_comparison_eligible=rep_matched_ok)
                                raw_observations[item["raw_index"]] = upd_rec
                                _append_jsonl(
                                    obs_journal_path,
                                    {"event": "observation_finalized", "record": upd_rec.to_dict()},
                                )

                    try:
                        for pos_idx, mcfg in enumerate(order):
                            prep = cfg.p1_execution_representation if mcfg == MigrationConfig.P1 else None
                            run_id = (
                                f"{w.spec.workload_id}_{'w' if is_warmup else 'm'}{rep_idx}_{mcfg.value}"
                            )
                            explain_rep = explain_by_cfg.get(mcfg)

                            def _record_immediate(
                                *,
                                measured_r: MeasuredMigrationResult,
                                wire_r: WireTelemetrySnapshot,
                                p1_alt_rep_s: str | None = None,
                                p1_alt_ms_v: float | None = None,
                                p1_eq_v: bool | None = None,
                                reset_ok_v: bool = True,
                                actual_docs_r: dict[str, list[dict[str, Any]]] | None = None,
                                actual_schema_r: LogicalSchema | None = None,
                                rs: dict[str, Any] = rep_state,
                            ) -> None:
                                metrics_r = combine_migration_metrics(
                                    measured_r,
                                    wire_r,
                                    explain=explain_rep,
                                )
                                base_mismatches: list[str] = []
                                indep_ok_r: bool | None = None
                                if not measured_r.applied or actual_schema_r is None or actual_docs_r is None:
                                    if measured_r.error_message:
                                        base_mismatches.append(
                                            f"[{measured_r.failure_phase}] {measured_r.error_type}: {measured_r.error_message}"
                                        )
                                    if mcfg == MigrationConfig.B1:
                                        rs["b1_failed"] = True
                                        rs["b1_limit_infeasible"] = bool(
                                            MigrationConfig.B1.value in w.actual_metrics.uncertain_configs
                                            and measured_r.status == "failed_execution"
                                            and _is_runtime_server_limit_error(
                                                measured_r.error_type, measured_r.error_message
                                            )
                                        )
                                    init_ver_method = "execution_failed"
                                    init_corr_ok = False
                                    init_b1_ok: bool | None = None
                                    already_final = True
                                else:
                                    if indep_state is not None:
                                        rep_indep = compare_complete_migration_states(
                                            left_docs_by_coll=actual_docs_r,
                                            right_docs_by_coll=indep_state.final_docs_by_coll,
                                            left_schema=actual_schema_r,
                                            right_schema=indep_state.final_schema,
                                            initial_docs_by_coll=r_docs,
                                            touched_fields_by_coll=indep_state.touched_fields_by_coll,
                                            target_collections=scoped_target_colls,
                                        )
                                        indep_ok_r = bool(
                                            rep_indep.equivalent and rep_indep.complete_migration_verified
                                        )
                                        if not indep_ok_r:
                                            base_mismatches.extend(
                                                [f"[indep] {mm}" for mm in rep_indep.mismatches]
                                            )
                                    if mcfg == MigrationConfig.B1:
                                        rs["b1_ref_docs"] = actual_docs_r
                                        rs["b1_ref_schema"] = actual_schema_r
                                        rs["b1_succeeded"] = True

                                    if expect_b1_ref:
                                        if (
                                            rs["b1_succeeded"]
                                            and rs["b1_ref_docs"] is not None
                                            and rs["b1_ref_schema"] is not None
                                        ):
                                            rep_b1_now = compare_complete_migration_states(
                                                left_docs_by_coll=actual_docs_r,
                                                right_docs_by_coll=rs["b1_ref_docs"],
                                                left_schema=actual_schema_r,
                                                right_schema=rs["b1_ref_schema"],
                                                initial_docs_by_coll=r_docs,
                                                touched_fields_by_coll=touched_by_coll,
                                                target_collections=scoped_target_colls,
                                            )
                                            init_b1_ok = bool(
                                                rep_b1_now.equivalent
                                                and rep_b1_now.complete_migration_verified
                                            )
                                            if not init_b1_ok:
                                                base_mismatches.extend(
                                                    [f"[vs_B1] {mm}" for mm in rep_b1_now.mismatches]
                                                )
                                            if indep_ok_r is not None:
                                                init_ver_method = "independent_and_b1_complete"
                                                init_corr_ok = bool(indep_ok_r and init_b1_ok)
                                            else:
                                                init_ver_method = "differential_b1_only"
                                                init_corr_ok = init_b1_ok
                                            already_final = True
                                        elif rs["b1_failed"]:
                                            if rs["b1_limit_infeasible"]:
                                                init_b1_ok = None
                                                init_ver_method = (
                                                    "independent_only_b1_limit_infeasible"
                                                    if indep_ok_r is not None
                                                    else "unverified"
                                                )
                                                init_corr_ok = (
                                                    bool(indep_ok_r) if indep_ok_r is not None else False
                                                )
                                                already_final = True
                                            else:
                                                init_b1_ok = False
                                                base_mismatches.append(
                                                    "[B1_ref_failed] Matched repetition B1 baseline failed or did not apply cleanly."
                                                )
                                                init_ver_method = (
                                                    "independent_only_b1_failed"
                                                    if indep_ok_r is not None
                                                    else "unverified"
                                                )
                                                init_corr_ok = False
                                                already_final = True
                                        else:
                                            init_b1_ok = None
                                            init_ver_method = "pending_b1"
                                            init_corr_ok = False
                                            already_final = False
                                    else:
                                        init_b1_ok = None
                                        init_ver_method = (
                                            (
                                                "independent_only_b1_infeasible"
                                                if MigrationConfig.B1.value in w.actual_metrics.infeasible_configs
                                                else "independent_only"
                                            )
                                            if indep_ok_r is not None
                                            else "unverified"
                                        )
                                        init_corr_ok = bool(indep_ok_r) if indep_ok_r is not None else False
                                        already_final = True

                                rec_obj = _build_raw_record(
                                    run_config=cfg,
                                    run_id=run_id,
                                    workload=w,
                                    is_warmup=is_warmup,
                                    rep_idx=rep_idx,
                                    order_pos=pos_idx,
                                    cfg=mcfg,
                                    measured=measured_r,
                                    metrics=metrics_r,
                                    p1_alt_rep=p1_alt_rep_s,
                                    p1_alt_ms=p1_alt_ms_v,
                                    p1_eq_ok=p1_eq_v,
                                    reset_verified=reset_ok_v,
                                    corr_ok=init_corr_ok,
                                    indep_ok=indep_ok_r,
                                    b1_ok=init_b1_ok,
                                    ver_method=init_ver_method,
                                    mismatches=base_mismatches,
                                    explain_report=explain_rep,
                                )
                                raw_index = len(raw_observations)
                                raw_observations.append(rec_obj)
                                _append_jsonl(
                                    obs_journal_path,
                                    {"event": "observation_recorded", "record": rec_obj.to_dict()},
                                )
                                rs["pending"].append(
                                    {
                                        "raw_index": raw_index,
                                        "already_final": already_final,
                                        "run_id": run_id,
                                        "order_pos": pos_idx,
                                        "cfg": mcfg,
                                        "measured": measured_r,
                                        "metrics": metrics_r,
                                        "p1_alt_rep": p1_alt_rep_s,
                                        "p1_alt_ms": p1_alt_ms_v,
                                        "p1_eq_ok": p1_eq_v,
                                        "reset_verified": reset_ok_v,
                                        "actual_docs": actual_docs_r,
                                        "actual_schema": actual_schema_r,
                                        "indep_ok": indep_ok_r,
                                        "base_mismatches": base_mismatches,
                                        "explain": explain_rep,
                                    }
                                )

                            # 0. Restore exact initial state outside timing
                            t_reset0_ns = time.perf_counter_ns()
                            try:
                                restore_and_verify_collections(db, r_docs, r_schema)
                            except Exception as exc:
                                reset_elapsed_ms = (time.perf_counter_ns() - t_reset0_ns) / 1_000_000.0
                                failed_reset = MeasuredMigrationResult(
                                    status="failed_reset",
                                    failure_phase="reset",
                                    error_type=type(exc).__name__,
                                    error_message=str(exc),
                                    plan=None,
                                    execution_result=None,
                                    requested_config=mcfg,
                                    actual_config=None,
                                    requested_scheduler_representation=prep.value if prep else None,
                                    scheduler_representation=None,
                                    fallback_used=False,
                                    fallback_reason=None,
                                    accounting=None,
                                    planning_time_ms=None,
                                    preflight_read_time_ms=None,
                                    execution_time_ms=None,
                                    end_to_end_time_ms=None,
                                    failed_phase_elapsed_ms=reset_elapsed_ms,
                                    actual_client_api_call_count=0,
                                )
                                _record_immediate(
                                    measured_r=failed_reset,
                                    wire_r=WireTelemetrySnapshot.empty(
                                        target_db=db.name,
                                        scoped_collections=scoped_target_colls,
                                    ),
                                    reset_ok_v=False,
                                )
                                continue

                            # 1. Single fresh plan build for executed config
                            t_plan0_ns = time.perf_counter_ns()
                            try:
                                built_exec = measure_plan_build(
                                    mcfg, r_ops, r_schema, p1_representation=prep
                                )
                            except Exception as exc:
                                plan_elapsed_ms = (time.perf_counter_ns() - t_plan0_ns) / 1_000_000.0
                                _record_immediate(
                                    measured_r=_failed_planning_result(
                                        config=mcfg,
                                        p1_rep=prep,
                                        exc=exc,
                                        elapsed_ms=plan_elapsed_ms,
                                    ),
                                    wire_r=WireTelemetrySnapshot.empty(
                                        target_db=db.name,
                                        scoped_collections=scoped_target_colls,
                                    ),
                                    reset_ok_v=True,
                                )
                                continue

                            # 2. Separate non-summed planner-only P1 representation measurement & exact measured pair check
                            p1_alt_rep_str: str | None = None
                            p1_alt_ms: float | None = None
                            p1_eq_ok: bool | None = None
                            if mcfg == MigrationConfig.P1 and cfg.measure_both_p1_representations:
                                alt_enum = (
                                    P1Representation.EXPLICIT_DAG
                                    if prep == P1Representation.PREFIX_READY
                                    else P1Representation.PREFIX_READY
                                )
                                t_alt0_ns = time.perf_counter_ns()
                                try:
                                    built_alt = measure_plan_build(
                                        MigrationConfig.P1,
                                        r_ops,
                                        r_schema,
                                        p1_representation=alt_enum,
                                    )
                                except Exception as exc:
                                    alt_elapsed_ms = (time.perf_counter_ns() - t_alt0_ns) / 1_000_000.0
                                    p1_alt_rep_str = alt_enum.value
                                    err_msg = f"P1 alternate build ({alt_enum.value}) failed ({type(exc).__name__}): {exc}"
                                    if prep == P1Representation.PREFIX_READY:
                                        exp_ms = round(alt_elapsed_ms, 6)
                                        exp_nodes = 0
                                        exp_edges = 0
                                        pref_ms = round(built_exec.planning_time_ms, 6)
                                        pref_nodes = built_exec.accounting.dag_node_count
                                        pref_edges = built_exec.accounting.dag_edge_count
                                    else:
                                        exp_ms = round(built_exec.planning_time_ms, 6)
                                        exp_nodes = built_exec.accounting.dag_node_count
                                        exp_edges = built_exec.accounting.dag_edge_count
                                        pref_ms = round(alt_elapsed_ms, 6)
                                        pref_nodes = 0
                                        pref_edges = 0
                                    p1_rec = P1PlannerObservationRecord(
                                        experiment_id=cfg.experiment_id,
                                        observation_id=f"{w.spec.workload_id}_{'w' if is_warmup else 'm'}{rep_idx}_p1",
                                        workload_id=w.spec.workload_id,
                                        workload_family=w.spec.family.value,
                                        workload_fingerprint=w.workload_fingerprint,
                                        is_warmup=is_warmup,
                                        repetition_index=rep_idx,
                                        actual_sco_count=w.actual_metrics.actual_sco_count,
                                        actual_dag_edge_count=w.actual_metrics.actual_dag_edge_count,
                                        actual_dependency_density=w.actual_metrics.actual_dependency_density,
                                        explicit_dag_planning_time_ms=exp_ms,
                                        explicit_dag_node_count=exp_nodes,
                                        explicit_dag_edge_count=exp_edges,
                                        prefix_ready_planning_time_ms=pref_ms,
                                        prefix_ready_dag_node_count=pref_nodes,
                                        prefix_ready_dag_edge_count=pref_edges,
                                        representations_equivalent=False,
                                        equivalence_mismatch_summary=err_msg,
                                        executed_representation=prep.value if prep else "explicit_dag",
                                    )
                                    p1_observations.append(p1_rec)
                                    _append_jsonl(
                                        p1_journal_path,
                                        {"event": "p1_recorded", "record": p1_rec.to_dict()},
                                    )
                                    failed_p1_eq = MeasuredMigrationResult(
                                        status="failed_p1_equivalence",
                                        failure_phase="p1_equivalence",
                                        error_type=type(exc).__name__,
                                        error_message=err_msg,
                                        plan=built_exec.plan,
                                        execution_result=None,
                                        requested_config=mcfg,
                                        actual_config=built_exec.plan.actual_config,
                                        requested_scheduler_representation=prep.value if prep else None,
                                        scheduler_representation=built_exec.plan.scheduler_representation,
                                        fallback_used=built_exec.plan.fallback_used,
                                        fallback_reason=built_exec.plan.fallback_reason,
                                        accounting=built_exec.plan.accounting,
                                        planning_time_ms=built_exec.planning_time_ms,
                                        preflight_read_time_ms=None,
                                        execution_time_ms=None,
                                        end_to_end_time_ms=None,
                                        failed_phase_elapsed_ms=alt_elapsed_ms,
                                        actual_client_api_call_count=0,
                                    )
                                    _record_immediate(
                                        measured_r=failed_p1_eq,
                                        wire_r=WireTelemetrySnapshot.empty(
                                            target_db=db.name,
                                            scoped_collections=scoped_target_colls,
                                        ),
                                        p1_alt_rep_s=p1_alt_rep_str,
                                        p1_alt_ms_v=None,
                                        p1_eq_v=False,
                                        reset_ok_v=True,
                                    )
                                    continue

                                p1_alt_rep_str = alt_enum.value
                                p1_alt_ms = built_alt.planning_time_ms
                                if prep == P1Representation.PREFIX_READY:
                                    dag_built = built_alt
                                    pref_built = built_exec
                                else:
                                    dag_built = built_exec
                                    pref_built = built_alt

                                # Verify equivalence STRICTLY on the actual two measured plans (no rebuild!)
                                eq_rep = compare_measured_p1_plans(
                                    dag_built,
                                    pref_built,
                                    expected_operations=r_ops,
                                    expected_initial_schema=r_schema,
                                )
                                p1_eq_ok = bool(eq_rep.equivalent)
                                p1_rec = P1PlannerObservationRecord(
                                    experiment_id=cfg.experiment_id,
                                    observation_id=f"{w.spec.workload_id}_{'w' if is_warmup else 'm'}{rep_idx}_p1",
                                    workload_id=w.spec.workload_id,
                                    workload_family=w.spec.family.value,
                                    workload_fingerprint=w.workload_fingerprint,
                                    is_warmup=is_warmup,
                                    repetition_index=rep_idx,
                                    actual_sco_count=w.actual_metrics.actual_sco_count,
                                    actual_dag_edge_count=w.actual_metrics.actual_dag_edge_count,
                                    actual_dependency_density=w.actual_metrics.actual_dependency_density,
                                    explicit_dag_planning_time_ms=round(dag_built.planning_time_ms, 6),
                                    explicit_dag_node_count=dag_built.accounting.dag_node_count,
                                    explicit_dag_edge_count=dag_built.accounting.dag_edge_count,
                                    prefix_ready_planning_time_ms=round(pref_built.planning_time_ms, 6),
                                    prefix_ready_dag_node_count=pref_built.accounting.dag_node_count,
                                    prefix_ready_dag_edge_count=pref_built.accounting.dag_edge_count,
                                    representations_equivalent=p1_eq_ok,
                                    equivalence_mismatch_summary=eq_rep.mismatch_reason,
                                    executed_representation=prep.value if prep else "explicit_dag",
                                )
                                p1_observations.append(p1_rec)
                                _append_jsonl(
                                    p1_journal_path,
                                    {"event": "p1_recorded", "record": p1_rec.to_dict()},
                                )
                                if not p1_eq_ok:
                                    failed_p1_eq = MeasuredMigrationResult(
                                        status="failed_p1_equivalence",
                                        failure_phase="p1_equivalence",
                                        error_type="PlanIntegrityError",
                                        error_message=(
                                            f"Measured P1 representation equivalence failed: {eq_rep.mismatch_reason}"
                                        ),
                                        plan=built_exec.plan,
                                        execution_result=None,
                                        requested_config=mcfg,
                                        actual_config=built_exec.plan.actual_config,
                                        requested_scheduler_representation=prep.value if prep else None,
                                        scheduler_representation=built_exec.plan.scheduler_representation,
                                        fallback_used=built_exec.plan.fallback_used,
                                        fallback_reason=built_exec.plan.fallback_reason,
                                        accounting=built_exec.plan.accounting,
                                        planning_time_ms=built_exec.planning_time_ms,
                                        preflight_read_time_ms=None,
                                        execution_time_ms=None,
                                        end_to_end_time_ms=None,
                                        failed_phase_elapsed_ms=None,
                                        actual_client_api_call_count=0,
                                    )
                                    _record_immediate(
                                        measured_r=failed_p1_eq,
                                        wire_r=WireTelemetrySnapshot.empty(
                                            target_db=db.name,
                                            scoped_collections=scoped_target_colls,
                                        ),
                                        p1_alt_rep_s=p1_alt_rep_str,
                                        p1_alt_ms_v=p1_alt_ms,
                                        p1_eq_v=False,
                                        reset_ok_v=True,
                                    )
                                    continue

                            # 3. Execute accepted plan ONCE under scoped CommandListener wire telemetry
                            t_disp0_ns = time.perf_counter_ns()
                            with listener.capture_window(
                                target_db=db.name,
                                scoped_collections=scoped_target_colls,
                            ) as slot:
                                try:
                                    measured = execute_accepted_plan_measured(
                                        db,
                                        built_exec,
                                        expected_initial_schema=r_schema,
                                        expected_operations=r_ops,
                                        expected_config=mcfg,
                                        expected_p1_representation=prep,
                                        raise_on_error=False,
                                    )
                                except Exception as exc:
                                    disp_elapsed_ms = (
                                        time.perf_counter_ns() - t_disp0_ns
                                    ) / 1_000_000.0
                                    measured = MeasuredMigrationResult(
                                        status="failed_execution",
                                        failure_phase="dispatch_verification",
                                        error_type=type(exc).__name__,
                                        error_message=str(exc),
                                        plan=built_exec.plan,
                                        execution_result=None,
                                        requested_config=mcfg,
                                        actual_config=built_exec.plan.actual_config,
                                        requested_scheduler_representation=prep.value if prep else None,
                                        scheduler_representation=built_exec.plan.scheduler_representation,
                                        fallback_used=built_exec.plan.fallback_used,
                                        fallback_reason=built_exec.plan.fallback_reason,
                                        accounting=built_exec.plan.accounting,
                                        planning_time_ms=built_exec.planning_time_ms,
                                        preflight_read_time_ms=None,
                                        execution_time_ms=None,
                                        end_to_end_time_ms=None,
                                        failed_phase_elapsed_ms=disp_elapsed_ms,
                                        actual_client_api_call_count=0,
                                    )
                            wire = slot[0]

                            # 4. Read final documents strictly outside timing
                            actual_docs = {
                                pname: read_collection_documents(db, pname)
                                for pname in scoped_target_colls
                            }
                            actual_schema = (
                                measured.plan.final_schema
                                if measured.plan is not None
                                else None
                            )
                            _record_immediate(
                                measured_r=measured,
                                wire_r=wire,
                                p1_alt_rep_s=p1_alt_rep_str,
                                p1_alt_ms_v=p1_alt_ms,
                                p1_eq_v=p1_eq_ok,
                                reset_ok_v=True,
                                actual_docs_r=actual_docs,
                                actual_schema_r=actual_schema,
                            )
                    finally:
                        _finalize_rep()

            # Separate negative & boundary workloads cleanly
            for bw in boundary_list:
                manifests.append(
                    {
                        "spec": bw.spec.to_dict(),
                        "actual_metrics": bw.actual_metrics.to_dict(),
                        "fingerprints": {
                            "script_fingerprint": bw.script_fingerprint,
                            "dataset_fingerprint": bw.dataset_fingerprint,
                            "workload_fingerprint": bw.workload_fingerprint,
                        },
                    }
                )
                boundary_observations.extend(
                    self._run_boundary_workload(
                        db,
                        listener,
                        bw,
                        pre_existing_names,
                        created_colls,
                        journal_path=bnd_journal_path,
                    )
                )

            if cfg.include_fault_injected_fallback_control:
                feasible_for_fb = next(
                    (w for w in generated_list if w.actual_metrics.feasibility_status == "feasible"),
                    None,
                )
                if feasible_for_fb is not None:
                    fb_rec = self._run_fault_injected_fallback_control(
                        db,
                        listener,
                        feasible_for_fb,
                        pre_existing_names,
                        created_colls,
                        journal_path=bnd_journal_path,
                    )
                    if fb_rec is not None:
                        boundary_observations.append(fb_rec)

            for manifest_entry in manifests:
                wid_m = manifest_entry.get("spec", {}).get("workload_id")
                w_rows_m = [r for r in raw_observations if r.workload_id == wid_m]
                manifest_entry["observed_feasibility"] = reconcile_workload_feasibility(
                    manifest_entry, w_rows_m
                )

            run_verdict = evaluate_experiment_verdict(
                raw_observations=raw_observations,
                boundary_observations=boundary_observations,
                p1_planner_observations=p1_observations,
                workload_manifests=manifests,
                boundaries_requested=boundary_specs,
                pre_existing_collections_preserved=True,
                stray_runner_collections=(),
                require_measured_observation=False,
                require_p1_equivalence=cfg.measure_both_p1_representations,
                require_fault_injected_fallback=bool(
                    boundary_specs
                    and cfg.include_fault_injected_fallback_control
                    and any(w.actual_metrics.feasibility_status == "feasible" for w in generated_list)
                ),
            )
            experiment_status = run_verdict["recommended_status"]

        except BaseException as exc:
            abort_exc = exc
            experiment_status = "aborted_with_error"
            abort_error_type = type(exc).__name__
            abort_error_message = str(exc)
        finally:
            try:
                if env_meta is not None:
                    db_clean = client[cfg.database_name]
                    for cname in sorted(created_colls):
                        _drop_runner_owned_collection(
                            db_clean,
                            cname,
                            pre_existing_names=pre_existing_names,
                            created_colls=created_colls,
                        )
                    post_colls = sorted(db_clean.list_collection_names())
                    post_set = set(post_colls)
                    stray = tuple(sorted(c for c in created_colls if c in post_set))
                    preserved = _verify_pre_existing_preserved(db_clean, pre_snapshot)
                    if abort_exc is None and (not preserved or stray) and experiment_status == "completed":
                        experiment_status = "completed_with_run_failures"
            except Exception:
                preserved = False
                if abort_exc is None and experiment_status == "completed":
                    experiment_status = "completed_with_run_failures"
            finally:
                client.close()
                _flush_artifacts(experiment_status)

        if abort_exc is not None:
            raise abort_exc

        return BenchmarkRunResult(
            environment_metadata=env_meta,
            workload_manifests=tuple(manifests),
            raw_observations=tuple(raw_observations),
            p1_planner_observations=tuple(p1_observations),
            boundary_observations=tuple(boundary_observations),
            explain_diagnostics=tuple(explain_reports_all),
            output_dir=out_path,
            pre_existing_collections_preserved=preserved,
            stray_runner_collections=stray,
            post_database_collections=tuple(post_colls),
            experiment_status=experiment_status,
            abort_error_type=abort_error_type,
            abort_error_message=abort_error_message,
        )

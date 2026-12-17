"""Phase 3.4R Final Patch live MongoDB 8.0.38 integration tests for F5, F6, and F7."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any
from unittest.mock import patch
import uuid

from bson import BSON
from pymongo import MongoClient
import pytest

from benchmarks.runner import (
    ACTIVE_SEVEN_CONFIGS,
    BenchmarkRunConfig,
    BenchmarkRunner,
)
from benchmarks.workload_generator import (
    GeneratedWorkload,
    MONGO_MAX_BSON_SIZE,
    WorkloadFamily,
    WorkloadSpec,
    _compute_canonical_fingerprints,
    _compute_workload_actual_metrics,
)
from scripts import run_benchmarks as cli_mod
from src.bson_equivalence import read_collection_documents
from src.execution_plans import MigrationConfig, P1Representation, PlanIntegrityError
from src.operations import AddAttrOp, CastAttrOp, DeleteFeatureOp
from src.schema import LogicalSchema
from src.types import DataType

MONGO_URI = "mongodb://127.0.0.1:27017"
TEST_DB_NAME = "sco_research_dev"


def _build_custom_workload(
    spec: WorkloadSpec,
    schema: LogicalSchema,
    ops: list[Any],
    docs: dict[str, list[dict[str, Any]]],
) -> GeneratedWorkload:
    act = _compute_workload_actual_metrics(spec, schema, ops, docs)
    sfp, dfp, wfp = _compute_canonical_fingerprints(spec.database_name, schema, ops, docs, spec)
    return GeneratedWorkload(
        spec=spec,
        database_name=spec.database_name,
        logical_schema=schema,
        operations=ops,
        initial_docs_by_coll=docs,
        actual_metrics=act,
        script_fingerprint=sfp,
        dataset_fingerprint=dfp,
        workload_fingerprint=wfp,
    )


def test_f5_live_persistence_boundaries_9mb_and_interleaved_and_1001_adds(tmp_path: Path) -> None:
    # 1. Exact feasibility_identity.py case: 9 MB old + ADD 8.5 MB new + DELETE old
    # C1..P1 succeed live on MongoDB; B1/B2 fail as expected (>16 MiB persisted intermediate)
    spec1 = WorkloadSpec.create(
        workload_id="F5L_9MB",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=7101,
        workload_seed=7101,
        requested_doc_count=1,
        requested_collection_count=1,
        requested_sco_count=2,
    )
    schema1 = LogicalSchema.from_dict(TEST_DB_NAME, {"coll_0": {"old": DataType.STRING}})
    docs1 = {"coll_0": [{"_id": "d0", "old": "O" * 9_000_000}]}
    ops1 = [
        AddAttrOp("coll_0", "new", DataType.STRING, "N" * 8_500_000),
        DeleteFeatureOp("coll_0", ("old",)),
    ]
    gw1 = _build_custom_workload(spec1, schema1, ops1, docs1)
    assert gw1.actual_metrics.feasible_configs == ("C1", "C2", "C3", "C4", "P1")

    res1 = BenchmarkRunner(
        BenchmarkRunConfig(
            experiment_id=f"p34rp_f5a_{uuid.uuid4().hex[:6]}",
            mongo_uri=MONGO_URI,
            database_name=TEST_DB_NAME,
            configs=ACTIVE_SEVEN_CONFIGS,
            warmup_repetitions=0,
            measured_repetitions=1,
            ordering_mode="fixed",
            measure_both_p1_representations=False,
            collect_explain_diagnostics=False,
            include_fault_injected_fallback_control=False,
            output_dir=str(tmp_path / "f5a_out"),
        )
    ).run([gw1])
    assert res1.experiment_status == "completed"
    assert res1.pre_existing_collections_preserved is True
    assert res1.stray_runner_collections == ()
    by1 = {r.requested_config: r for r in res1.raw_observations}
    for b_cfg in ("B1", "B2"):
        assert by1[b_cfg].status == "failed_execution"
        assert by1[b_cfg].config_feasibility == "statically_infeasible"
        assert by1[b_cfg].outcome_classification == "expected_infeasible_failure"
        assert by1[b_cfg].unexpected_failure is False
    for c_cfg in ("C1", "C2", "C3", "C4", "P1"):
        assert by1[c_cfg].status == "succeeded"
        assert by1[c_cfg].correctness_verified is True
        assert by1[c_cfg].verification_method == "independent_only_b1_infeasible"
        assert by1[c_cfg].outcome_classification == "feasible_verified_pass"
        assert by1[c_cfg].unexpected_failure is False

    # 2. Interleaved multi-collection C1 split: B1/B2/C1 fail, C2..P1 succeed cleanly
    spec2 = WorkloadSpec.create(
        workload_id="F5L_INTER",
        family=WorkloadFamily.MULTI_COLLECTION_INTERLEAVED,
        dataset_seed=7102,
        workload_seed=7102,
        requested_doc_count=2,
        requested_collection_count=2,
        requested_sco_count=3,
    )
    schema2 = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {"coll_0": {"old": DataType.STRING}, "coll_1": {"t": DataType.INT}},
    )
    docs2 = {
        "coll_0": [{"_id": "d0", "old": "O" * 9_000_000}],
        "coll_1": [{"_id": "d1", "t": 1}],
    }
    ops2 = [
        AddAttrOp("coll_0", "new", DataType.STRING, "N" * 8_500_000),
        AddAttrOp("coll_1", "tag", DataType.INT, 2),
        DeleteFeatureOp("coll_0", ("old",)),
    ]
    gw2 = _build_custom_workload(spec2, schema2, ops2, docs2)
    assert gw2.actual_metrics.feasible_configs == ("C2", "C3", "C4", "P1")
    res2 = BenchmarkRunner(
        BenchmarkRunConfig(
            experiment_id=f"p34rp_f5b_{uuid.uuid4().hex[:6]}",
            mongo_uri=MONGO_URI,
            database_name=TEST_DB_NAME,
            configs=ACTIVE_SEVEN_CONFIGS,
            warmup_repetitions=0,
            measured_repetitions=1,
            ordering_mode="fixed",
            measure_both_p1_representations=False,
            collect_explain_diagnostics=False,
            include_fault_injected_fallback_control=False,
            output_dir=str(tmp_path / "f5b_out"),
        )
    ).run([gw2])
    assert res2.experiment_status == "completed"
    by2 = {r.requested_config: r for r in res2.raw_observations}
    for inf_c in ("B1", "B2", "C1"):
        assert by2[inf_c].status == "failed_execution"
        assert by2[inf_c].unexpected_failure is False
    for ok_c in ("C2", "C3", "C4", "P1"):
        assert by2[ok_c].status == "succeeded"
        assert by2[ok_c].correctness_verified is True

    # 3. 1001 ADD stage reduction live: C1/C2 fail >1000 pipeline stages; B1, B2, C3, C4, P1 succeed!
    spec3 = WorkloadSpec.create(
        workload_id="F5L_1001",
        family=WorkloadFamily.SCALABLE_POPULATION,
        dataset_seed=7103,
        workload_seed=7103,
        requested_doc_count=2,
        requested_collection_count=1,
        requested_sco_count=1001,
    )
    schema3 = LogicalSchema.from_dict(TEST_DB_NAME, {"coll_0": {"k": DataType.INT}})
    docs3 = {"coll_0": [{"_id": i, "k": i} for i in range(2)]}
    ops3 = [AddAttrOp("coll_0", f"f{i}", DataType.INT, i) for i in range(1001)]
    gw3 = _build_custom_workload(spec3, schema3, ops3, docs3)
    res3 = BenchmarkRunner(
        BenchmarkRunConfig(
            experiment_id=f"p34rp_f5c_{uuid.uuid4().hex[:6]}",
            mongo_uri=MONGO_URI,
            database_name=TEST_DB_NAME,
            configs=ACTIVE_SEVEN_CONFIGS,
            warmup_repetitions=0,
            measured_repetitions=1,
            ordering_mode="fixed",
            measure_both_p1_representations=False,
            collect_explain_diagnostics=False,
            include_fault_injected_fallback_control=False,
            output_dir=str(tmp_path / "f5c_out"),
        )
    ).run([gw3])
    assert res3.experiment_status == "completed"
    by3 = {r.requested_config: r for r in res3.raw_observations}
    assert by3["C1"].status == "failed_execution" and by3["C1"].unexpected_failure is False
    assert by3["C2"].status == "failed_execution" and by3["C2"].unexpected_failure is False
    for ok_c in ("B1", "B2", "C3", "C4", "P1"):
        assert by3[ok_c].status == "succeeded"
        assert by3[ok_c].correctness_verified is True
    assert by3["C3"].aggregation_stage_count == 1
    assert by3["P1"].aggregation_stage_count == 1


def test_f5_f7_live_uncertain_reconciliation_and_partial_failure_detection(tmp_path: Path) -> None:
    # Part A: Live execution & reconciliation of "uncertain_requires_execution" CAST near 16 MiB
    spec_u = WorkloadSpec.create(
        workload_id="UNC_LIVE",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=7201,
        workload_seed=7201,
        requested_doc_count=1,
        requested_collection_count=1,
        requested_sco_count=1,
    )
    schema_u = LogicalSchema.from_dict(
        TEST_DB_NAME, {"coll_0": {"pad": DataType.STRING, "num": DataType.INT}}
    )
    docs_u = {"coll_0": [{"_id": 0, "pad": "P" * 16_777_140, "num": 42}]}
    ops_u = [CastAttrOp("coll_0", ("num",), DataType.STRING)]
    gw_u = _build_custom_workload(spec_u, schema_u, ops_u, docs_u)
    assert gw_u.actual_metrics.feasibility_status == "uncertain_requires_execution"

    out_u = tmp_path / "unc_out"
    res_u = BenchmarkRunner(
        BenchmarkRunConfig(
            experiment_id=f"p34rp_unc_{uuid.uuid4().hex[:6]}",
            mongo_uri=MONGO_URI,
            database_name=TEST_DB_NAME,
            configs=ACTIVE_SEVEN_CONFIGS,
            warmup_repetitions=0,
            measured_repetitions=1,
            ordering_mode="fixed",
            measure_both_p1_representations=False,
            collect_explain_diagnostics=False,
            include_fault_injected_fallback_control=False,
            output_dir=str(out_u),
        )
    ).run([gw_u])
    assert res_u.experiment_status == "completed"
    assert len(res_u.raw_observations) == 7
    assert all(
        r.config_feasibility == "statically_uncertain"
        and r.outcome_classification == "uncertain_observed_feasible_pass"
        and not r.unexpected_failure
        for r in res_u.raw_observations
    )
    manifest_u = res_u.workload_manifests[0]
    assert manifest_u["actual_metrics"]["feasibility_status"] == "uncertain_requires_execution"
    assert manifest_u["static_feasibility"]["matched_comparison_eligible"] is False
    assert manifest_u["observed_feasibility"]["reconciled_from_uncertain"] is True
    assert manifest_u["observed_feasibility"]["observed_feasibility_status"] == "feasible"
    assert manifest_u["observed_feasibility"]["observed_matched_comparison_eligible"] is True
    assert all(r.feasibility_status == "uncertain_requires_execution" for r in res_u.raw_observations)
    assert all(r.static_matched_comparison_eligible is False for r in res_u.raw_observations)
    assert all(r.matched_comparison_eligible is True for r in res_u.raw_observations)
    summary_u = json.loads((out_u / "summary_report.json").read_text(encoding="utf-8"))
    assert summary_u["counts"]["measured_matched_eligible"] == 7
    assert summary_u["counts"]["measured_matched_succeeded"] == 7
    assert summary_u["counts"]["measured_matched_correctness_verified"] == 7
    # Journal last record per run_id matches raw_observations.json and raw_observations.csv 100%
    raw_u_json = json.loads((out_u / "raw_observations.json").read_text(encoding="utf-8"))
    last_u_journal: dict[str, Any] = {}
    for jline in (out_u / "observations_journal.jsonl").read_text(encoding="utf-8").splitlines():
        jrec = json.loads(jline)["record"]
        last_u_journal[jrec["run_id"]] = jrec
    assert list(last_u_journal.values()) == raw_u_json
    with (out_u / "raw_observations.csv").open(newline="", encoding="utf-8") as cfh:
        csv_rows = list(csv.DictReader(cfh))
    assert len(csv_rows) == 7 and all(c["matched_comparison_eligible"] == "True" for c in csv_rows)

    # Part B: Live partial-feasible workload where feasible B2 suffers corrupted DB state
    # MUST fail BOTH BenchmarkRunner.experiment_status AND CLI validator!
    spec_p = WorkloadSpec.create(
        workload_id="F7_PARTIAL_CORRUPT",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=7202,
        workload_seed=7202,
        requested_doc_count=1,
        requested_collection_count=1,
        requested_sco_count=4,
    )
    schema_p = LogicalSchema.from_dict(TEST_DB_NAME, {"coll_0": {"keep": DataType.INT}})
    docs_p = {"coll_0": [{"_id": "d0", "keep": 7}]}
    half_plus = "A" * 8_500_000
    ops_p = [
        AddAttrOp("coll_0", "b1", DataType.STRING, half_plus),
        DeleteFeatureOp("coll_0", ("b1",)),
        AddAttrOp("coll_0", "b2", DataType.STRING, half_plus),
        DeleteFeatureOp("coll_0", ("b2",)),
    ]
    gw_p = _build_custom_workload(spec_p, schema_p, ops_p, docs_p)
    assert gw_p.actual_metrics.feasibility_status == "partial_config_feasible"
    assert gw_p.actual_metrics.feasible_configs == ("B1", "B2")

    import benchmarks.runner as runner_mod

    orig_read = runner_mod.read_collection_documents
    call_idx = 0

    def _corrupt_b2_post_read(db: Any, cname: str) -> Any:
        nonlocal call_idx
        call_idx += 1
        docs = orig_read(db, cname)
        # fixed order = (B1, B2, ...):
        # 1=B1 reset verify, 2=B1 post-run read, 3=B2 reset verify, 4=B2 post-run read!
        if call_idx == 4:
            corrupted = [dict(d) for d in docs]
            corrupted[0]["corrupted_marker"] = "boom"
            return corrupted
        return docs

    out_p = tmp_path / "f7_corrupt_b2"
    with patch("benchmarks.runner.read_collection_documents", side_effect=_corrupt_b2_post_read):
        res_p = BenchmarkRunner(
            BenchmarkRunConfig(
                experiment_id=f"p34rp_corrupt_{uuid.uuid4().hex[:6]}",
                mongo_uri=MONGO_URI,
                database_name=TEST_DB_NAME,
                configs=ACTIVE_SEVEN_CONFIGS,
                warmup_repetitions=0,
                measured_repetitions=1,
                ordering_mode="fixed",
                measure_both_p1_representations=False,
                collect_explain_diagnostics=False,
                include_fault_injected_fallback_control=False,
                output_dir=str(out_p),
            )
        ).run([gw_p])

    assert res_p.experiment_status == "completed_with_run_failures"
    by_p = {r.requested_config: r for r in res_p.raw_observations}
    assert by_p["B1"].status == "succeeded" and by_p["B1"].correctness_verified is True
    assert by_p["B2"].status == "succeeded"
    assert by_p["B2"].correctness_verified is False
    assert by_p["B2"].matched_comparison_eligible is False
    assert by_p["B2"].outcome_classification == "unexpected_correctness_failure"
    assert by_p["B2"].unexpected_failure is True
    assert cli_mod._validate_cli_run_outcomes(res_p, boundaries_requested=()) != []
    summary_p = json.loads((out_p / "summary_report.json").read_text(encoding="utf-8"))
    assert summary_p["experiment_status"] == "completed_with_run_failures"
    assert summary_p["verdict"]["passed"] is False
    assert res_p.pre_existing_collections_preserved is True
    assert res_p.stray_runner_collections == ()

    # Part C: Warm-up correctness failure MUST fail BOTH runner verdict and CLI even when measured passes!
    warm_idx = 0

    def _corrupt_warmup_only(db: Any, cname: str) -> Any:
        nonlocal warm_idx
        warm_idx += 1
        docs = orig_read(db, cname)
        # Warmup rep runs B1 (1=reset, 2=post), B2 (3=reset, 4=post -> corrupt warmup B2!)
        if warm_idx == 4:
            corrupted = [dict(d) for d in docs]
            corrupted[0]["warmup_corrupt"] = 1
            return corrupted
        return docs

    out_w = tmp_path / "f7_warmup_fail"
    spec_w = WorkloadSpec.create(
        workload_id="F7_WARM_FAIL",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=7203,
        workload_seed=7203,
        requested_doc_count=2,
        requested_collection_count=1,
        requested_sco_count=2,
    )
    with patch("benchmarks.runner.read_collection_documents", side_effect=_corrupt_warmup_only):
        res_w = BenchmarkRunner(
            BenchmarkRunConfig(
                experiment_id=f"p34rp_warm_{uuid.uuid4().hex[:6]}",
                mongo_uri=MONGO_URI,
                database_name=TEST_DB_NAME,
                configs=(MigrationConfig.B1, MigrationConfig.B2),
                warmup_repetitions=1,
                measured_repetitions=1,
                ordering_mode="fixed",
                measure_both_p1_representations=False,
                collect_explain_diagnostics=False,
                include_fault_injected_fallback_control=False,
                output_dir=str(out_w),
            )
        ).run([spec_w])
    assert res_w.experiment_status == "completed_with_run_failures"
    warm_rows = [r for r in res_w.raw_observations if r.is_warmup]
    meas_rows = [r for r in res_w.raw_observations if not r.is_warmup]
    assert any(r.unexpected_failure for r in warm_rows)
    assert all(r.correctness_verified for r in meas_rows)
    assert cli_mod._validate_cli_run_outcomes(res_w, boundaries_requested=()) != []


def test_f5_exact_16mb_doc_and_f7_c2_plan_integrity_on_infeasible_workload_live(tmp_path: Path) -> None:
    # Part A: Live exact 16,777,216-byte doc executes cleanly as "feasible"
    spec_eq = WorkloadSpec.create(
        workload_id="LIVE_EXACT_16MB",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=7301,
        workload_seed=7301,
        requested_doc_count=1,
        requested_collection_count=1,
        requested_sco_count=1,
    )
    sch_eq = LogicalSchema.from_dict(TEST_DB_NAME, {"data": {"old": DataType.STRING}})
    exact_doc: dict[str, Any] = {"_id": 1, "old": ""}
    exact_doc["old"] = "x" * (MONGO_MAX_BSON_SIZE - len(bytes(BSON.encode(exact_doc))))
    assert len(bytes(BSON.encode(exact_doc))) == MONGO_MAX_BSON_SIZE
    gw_eq = _build_custom_workload(
        spec_eq,
        sch_eq,
        [DeleteFeatureOp("data", ("old",))],
        {"data": [exact_doc]},
    )
    assert gw_eq.actual_metrics.feasibility_status == "feasible"
    res_eq = BenchmarkRunner(
        BenchmarkRunConfig(
            experiment_id=f"p34rp_eq16_{uuid.uuid4().hex[:6]}",
            mongo_uri=MONGO_URI,
            database_name=TEST_DB_NAME,
            configs=ACTIVE_SEVEN_CONFIGS,
            warmup_repetitions=0,
            measured_repetitions=1,
            ordering_mode="fixed",
            measure_both_p1_representations=False,
            collect_explain_diagnostics=False,
            include_fault_injected_fallback_control=False,
            output_dir=str(tmp_path / "eq16_out"),
        )
    ).run([gw_eq])
    assert res_eq.experiment_status == "completed"
    assert len(res_eq.raw_observations) == 7
    assert all(
        r.status == "succeeded" and r.correctness_verified and r.matched_comparison_eligible
        for r in res_eq.raw_observations
    )

    # Part A2: Authentic fallback repetition on statically uncertain workload MUST NOT promote matched eligibility!
    spec_fb_u = WorkloadSpec.create(
        workload_id="LIVE_UNC_FB_NO_PROMOTE",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=7303,
        workload_seed=7303,
        requested_doc_count=1,
        requested_collection_count=1,
        requested_sco_count=3,
    )
    sch_fb_u = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {"coll_0": {"pad": DataType.STRING, "num": DataType.INT, "drop_me": DataType.INT}},
    )
    docs_fb_u = {"coll_0": [{"_id": 0, "pad": "P" * 16_777_145, "num": 42, "drop_me": 1}]}
    ops_fb_u = [
        AddAttrOp("coll_0", "fb_a", DataType.INT, 1),
        DeleteFeatureOp("coll_0", ("drop_me",)),
        CastAttrOp("coll_0", ("num",), DataType.STRING),
    ]
    gw_fb_u = _build_custom_workload(spec_fb_u, sch_fb_u, ops_fb_u, docs_fb_u)
    assert gw_fb_u.actual_metrics.feasibility_status == "uncertain_requires_execution"

    from src.execution_plans import build_execution_plan as orig_bep
    from src.schema import LogicalSchemaValidator, SchemaValidationError
    import benchmarks.runner as runner_mod_fb
    import src.execution_plans as ep_mod

    def _c4_fallback_plan_build(mcfg: MigrationConfig, ops: Any, sch: Any, **kw: Any) -> Any:
        if mcfg == MigrationConfig.C4:
            c4_probe = orig_bep(MigrationConfig.C4, ops, sch)
            c4_idxs = list(c4_probe.actual_emitted_occurrence_indices)

            class _TrigValidator(LogicalSchemaValidator):
                def validate_and_apply_sequence(self, initial_schema: Any, seq_ops: Any) -> Any:
                    idxs = [o.original_index for o in seq_ops if hasattr(o, "original_index")]
                    if idxs == c4_idxs:
                        raise SchemaValidationError("injected_c4_reorder_rejection")
                    return super().validate_and_apply_sequence(initial_schema, seq_ops)

            return ep_mod.measure_plan_build(
                MigrationConfig.C4, ops, sch, validator=_TrigValidator(), **kw
            )
        return ep_mod.measure_plan_build(mcfg, ops, sch, **kw)

    out_fbu = tmp_path / "unc_fb_out"
    with patch.object(runner_mod_fb, "measure_plan_build", side_effect=_c4_fallback_plan_build):
        res_fbu = BenchmarkRunner(
            BenchmarkRunConfig(
                experiment_id=f"p34rp_fbu_{uuid.uuid4().hex[:6]}",
                mongo_uri=MONGO_URI,
                database_name=TEST_DB_NAME,
                configs=ACTIVE_SEVEN_CONFIGS,
                warmup_repetitions=0,
                measured_repetitions=1,
                ordering_mode="fixed",
                measure_both_p1_representations=False,
                collect_explain_diagnostics=False,
                include_fault_injected_fallback_control=False,
                output_dir=str(out_fbu),
            )
        ).run([gw_fb_u])
    c4_fbu = next(r for r in res_fbu.raw_observations if r.requested_config == "C4")
    assert c4_fbu.fallback_used is True and c4_fbu.actual_config == "C2"
    assert all(r.matched_comparison_eligible is False for r in res_fbu.raw_observations)
    assert res_fbu.workload_manifests[0]["observed_feasibility"]["observed_matched_comparison_eligible"] is False
    sum_fbu = json.loads((out_fbu / "summary_report.json").read_text(encoding="utf-8"))
    assert sum_fbu["counts"]["measured_matched_eligible"] == 0

    # Part B: audit34final-6bce/probe.py C2 PlanIntegrityError counterexample on statically infeasible C2
    # Must record unexpected_failure=True, failed experiment verdict, nonzero CLI exit status, and journals!
    spec_pi = WorkloadSpec.create(
        workload_id="LIVE_C2_INTEGRITY",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=7302,
        workload_seed=7302,
        requested_doc_count=1,
        requested_collection_count=1,
        requested_sco_count=4,
    )
    sch_pi = LogicalSchema.from_dict(TEST_DB_NAME, {"data": {"old": DataType.STRING}})
    big = "A" * 8_500_000
    pairs = [
        o
        for i in range(2)
        for o in (
            AddAttrOp("data", f"pad{i}", DataType.STRING, big),
            DeleteFeatureOp("data", (f"pad{i}",)),
        )
    ]
    gw_pi = _build_custom_workload(spec_pi, sch_pi, pairs, {"data": [{"_id": 1, "old": "ok"}]})
    assert gw_pi.actual_metrics.infeasible_configs["C2"] == "exceeds_single_update_spec_16mb"

    import benchmarks.runner as runner_mod

    orig_build = runner_mod.measure_plan_build

    def _inject_c2_plan_integrity(config: MigrationConfig, ops: Any, sch: Any, **kw: Any) -> Any:
        if config == MigrationConfig.C2 and ops and isinstance(ops[0], AddAttrOp) and ops[0].attribute == "pad0":
            raise PlanIntegrityError("audit request provenance mismatch")
        return orig_build(config, ops, sch, **kw)

    out_pi = tmp_path / "c2_plan_integrity_out"
    with patch("benchmarks.runner.measure_plan_build", side_effect=_inject_c2_plan_integrity):
        res_pi = BenchmarkRunner(
            BenchmarkRunConfig(
                experiment_id=f"p34rp_pi_{uuid.uuid4().hex[:6]}",
                mongo_uri=MONGO_URI,
                database_name=TEST_DB_NAME,
                configs=ACTIVE_SEVEN_CONFIGS,
                warmup_repetitions=0,
                measured_repetitions=1,
                ordering_mode="fixed",
                measure_both_p1_representations=False,
                collect_explain_diagnostics=False,
                include_fault_injected_fallback_control=False,
                output_dir=str(out_pi),
            )
        ).run([gw_pi])

    c2_row = next(r for r in res_pi.raw_observations if r.requested_config == "C2")
    assert c2_row.failure_phase == "planning"
    assert c2_row.error_type == "PlanIntegrityError"
    assert c2_row.outcome_classification == "unexpected_failed_planning"
    assert c2_row.unexpected_failure is True
    assert res_pi.experiment_status == "completed_with_run_failures"
    cli_msgs = cli_mod._validate_cli_run_outcomes(res_pi, boundaries_requested=())
    assert cli_msgs
    summary_pi = json.loads((out_pi / "summary_report.json").read_text(encoding="utf-8"))
    assert summary_pi["verdict"]["passed"] is False
    assert (out_pi / "raw_observations.json").exists()
    assert (out_pi / "observations_journal.jsonl").exists()
    assert res_pi.pre_existing_collections_preserved is True
    assert res_pi.stray_runner_collections == ()

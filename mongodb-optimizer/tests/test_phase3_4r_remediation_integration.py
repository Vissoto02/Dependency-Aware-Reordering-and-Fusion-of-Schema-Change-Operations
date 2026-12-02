"""Phase 3.4R live MongoDB 8.0.38 integration tests verifying F1-F7 remediations."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any
from unittest.mock import patch
import uuid

from bson import Int64
from pymongo import MongoClient
from pymongo.errors import OperationFailure, WriteConcernError
import pytest

from benchmarks.runner import (
    ACTIVE_SEVEN_CONFIGS,
    BenchmarkRunConfig,
    BenchmarkRunner,
    BoundaryObservationRecord,
)
from benchmarks.telemetry import ScopedMigrationTelemetryListener
from benchmarks.workload_generator import (
    GeneratedWorkload,
    WorkloadFamily,
    WorkloadSpec,
    _compute_canonical_fingerprints,
    _compute_workload_actual_metrics,
    build_smoke_boundary_specs,
    generate_benchmark_workload,
)
from scripts import run_benchmarks as cli_mod
from src.bson_equivalence import read_collection_documents
from src.execution_plans import (
    MigrationConfig,
    P1Representation,
    execute_accepted_plan_measured,
    measure_plan_build,
)
from src.operations import AddAttrOp, DeleteFeatureOp
from src.schema import LogicalSchema
from src.types import DataType

MONGO_URI = "mongodb://127.0.0.1:27017"
TEST_DB_NAME = "sco_research_dev"


def _clean_collections(colls: tuple[str, ...]) -> None:
    client: MongoClient[dict[str, Any]] = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        db = client[TEST_DB_NAME]
        for c in colls:
            db.drop_collection(c)
    finally:
        client.close()


def test_f1_live_sentinel_prefix_collision_preservation(tmp_path: Path) -> None:
    exp_id = f"f1live_{uuid.uuid4().hex[:6]}"
    spec = WorkloadSpec.create(
        workload_id="F1W",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=101,
        workload_seed=101,
        requested_doc_count=4,
        requested_collection_count=1,
        requested_sco_count=3,
        include_untouched_collection=True,
    )
    sentinels = (
        f"p34b_{exp_id}_F1W_coll_0",
        f"p34b_{exp_id}_F1W_untouched_keep",
        f"p34b_{exp_id}_fbctrl_coll",
    )
    client: MongoClient[dict[str, Any]] = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        db = client[TEST_DB_NAME]
        for idx, sname in enumerate(sentinels):
            db.drop_collection(sname)
            db[sname].insert_one({"_id": f"sent_{idx}", "sentinel": True, "v": Int64(700 + idx)})

        cfg = BenchmarkRunConfig(
            experiment_id=exp_id,
            mongo_uri=MONGO_URI,
            database_name=TEST_DB_NAME,
            configs=(MigrationConfig.B1, MigrationConfig.P1),
            warmup_repetitions=0,
            measured_repetitions=1,
            collect_explain_diagnostics=False,
            include_fault_injected_fallback_control=True,
            output_dir=str(tmp_path / "f1_out"),
        )
        res = BenchmarkRunner(cfg).run([spec])
        assert res.pre_existing_collections_preserved is True
        assert res.stray_runner_collections == ()
        assert all(s in res.post_database_collections for s in sentinels)
        assert all(r.status == "succeeded" and r.correctness_verified for r in res.raw_observations)

        # Verify exact sentinel document payloads survived byte-for-byte
        for idx, sname in enumerate(sentinels):
            docs = read_collection_documents(db, sname)
            assert len(docs) == 1
            assert docs[0]["_id"] == f"sent_{idx}"
            assert docs[0]["sentinel"] is True
            assert type(docs[0]["v"]) is Int64 and docs[0]["v"] == Int64(700 + idx)

        # Pre-existing non-empty output directory refused BEFORE DB calls
        with patch("benchmarks.runner.MongoClient", side_effect=AssertionError("Should not connect")):
            with pytest.raises(FileExistsError):
                BenchmarkRunner(cfg).run([spec])
    finally:
        client.close()
        _clean_collections(sentinels)


def test_f2_live_differential_untouched_drift_and_failed_b1_behavior(tmp_path: Path) -> None:
    spec = WorkloadSpec.create(
        workload_id="F2W",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=201,
        workload_seed=201,
        requested_doc_count=3,
        requested_collection_count=1,
        requested_sco_count=2,
        include_untouched_collection=True,
    )
    gen = generate_benchmark_workload(spec)

    # Part A: With independent oracle unavailable, P1 corrupting untouched_keep MUST fail B1 differential!
    from dataclasses import replace

    act_no_indep = replace(gen.actual_metrics, independent_oracle_supported=False)
    gw_no_indep = GeneratedWorkload(
        spec=gen.spec,
        database_name=gen.database_name,
        logical_schema=gen.copy_logical_schema(),
        operations=gen.copy_operations(),
        initial_docs_by_coll=gen.copy_initial_docs_by_coll(),
        actual_metrics=act_no_indep,
        script_fingerprint=gen.script_fingerprint,
        dataset_fingerprint=gen.dataset_fingerprint,
        workload_fingerprint=gen.workload_fingerprint,
    )
    orig_exec = execute_accepted_plan_measured

    def _corrupt_p1_untouched(db: Any, built: Any, **kwargs: Any) -> Any:
        out = orig_exec(db, built, **kwargs)
        if kwargs.get("expected_config") == MigrationConfig.P1:
            for c in db.list_collection_names():
                if c.endswith("_untouched_keep"):
                    db[c].update_many({}, {"$set": {"keep_label": "CORRUPTED"}})
        return out

    cfg_a = BenchmarkRunConfig(
        experiment_id=f"f2a_{uuid.uuid4().hex[:6]}",
        mongo_uri=MONGO_URI,
        database_name=TEST_DB_NAME,
        configs=(MigrationConfig.B1, MigrationConfig.P1),
        warmup_repetitions=0,
        measured_repetitions=1,
        ordering_mode="fixed",
        measure_both_p1_representations=False,
        collect_explain_diagnostics=False,
        include_fault_injected_fallback_control=False,
        output_dir=str(tmp_path / "f2_part_a"),
    )
    with patch("benchmarks.runner.execute_accepted_plan_measured", side_effect=_corrupt_p1_untouched):
        res_a = BenchmarkRunner(cfg_a).run([gw_no_indep])
    p1_row = [r for r in res_a.raw_observations if r.requested_config == "P1"][0]
    assert p1_row.b1_differential_verified is False
    assert p1_row.correctness_verified is False
    assert p1_row.verification_method == "differential_b1_only"
    assert "keep_label" in p1_row.mismatch_details

    # Part B: Failed later B1 in a repetition MUST prevent earlier C4 from passing differential checks!
    orig_build = measure_plan_build

    def _fail_b1_build(mcfg: MigrationConfig, ops: Any, sch: Any, **kw: Any) -> Any:
        if mcfg == MigrationConfig.B1:
            raise RuntimeError("injected_b1_failure")
        return orig_build(mcfg, ops, sch, **kw)

    cfg_b = BenchmarkRunConfig(
        experiment_id=f"f2b_{uuid.uuid4().hex[:6]}",
        mongo_uri=MONGO_URI,
        database_name=TEST_DB_NAME,
        configs=(MigrationConfig.C4, MigrationConfig.B1),
        warmup_repetitions=0,
        measured_repetitions=1,
        ordering_mode="fixed",
        collect_explain_diagnostics=False,
        include_fault_injected_fallback_control=False,
        output_dir=str(tmp_path / "f2_part_b"),
    )
    with patch("benchmarks.runner.measure_plan_build", side_effect=_fail_b1_build):
        res_b = BenchmarkRunner(cfg_b).run([spec])
    c4_row = [r for r in res_b.raw_observations if r.requested_config == "C4"][0]
    b1_row = [r for r in res_b.raw_observations if r.requested_config == "B1"][0]
    assert b1_row.status == "failed_planning"
    assert c4_row.status == "succeeded"
    assert c4_row.independent_oracle_verified is True
    assert c4_row.b1_differential_verified is False
    assert c4_row.correctness_verified is False
    assert c4_row.verification_method == "independent_only_b1_failed"
    assert res_b.stray_runner_collections == ()
    assert res_b.pre_existing_collections_preserved is True


def test_f3_live_measured_p1_mismatch_aborts_p1_dispatch_before_writes(tmp_path: Path) -> None:
    spec = WorkloadSpec.create(
        workload_id="F3W",
        family=WorkloadFamily.MIXED_DEPENDENCIES,
        dataset_seed=301,
        workload_seed=301,
        requested_doc_count=4,
        requested_collection_count=2,
        requested_sco_count=8,
    )
    orig_build = measure_plan_build

    def _mismatched_dag_build(mcfg: MigrationConfig, ops: Any, sch: Any, **kw: Any) -> Any:
        if mcfg == MigrationConfig.P1 and kw.get("p1_representation") == P1Representation.EXPLICIT_DAG and len(ops) > 1:
            return orig_build(mcfg, ops[:1], sch, **kw)
        return orig_build(mcfg, ops, sch, **kw)

    cfg = BenchmarkRunConfig(
        experiment_id=f"f3_{uuid.uuid4().hex[:6]}",
        mongo_uri=MONGO_URI,
        database_name=TEST_DB_NAME,
        configs=(MigrationConfig.B1, MigrationConfig.P1),
        p1_execution_representation=P1Representation.PREFIX_READY,
        measure_both_p1_representations=True,
        warmup_repetitions=0,
        measured_repetitions=1,
        ordering_mode="fixed",
        collect_explain_diagnostics=False,
        include_fault_injected_fallback_control=False,
        output_dir=str(tmp_path / "f3_out"),
    )
    with patch("benchmarks.runner.measure_plan_build", side_effect=_mismatched_dag_build):
        res = BenchmarkRunner(cfg).run([spec])

    assert len(res.p1_planner_observations) == 1
    p1_cmp = res.p1_planner_observations[0]
    assert p1_cmp.representations_equivalent is False
    assert p1_cmp.explicit_dag_node_count == 1
    assert p1_cmp.actual_sco_count == 8
    assert p1_cmp.equivalence_mismatch_summary is not None

    rows = {r.requested_config: r for r in res.raw_observations}
    assert rows["B1"].status == "succeeded"
    assert rows["P1"].status == "failed_p1_equivalence"
    assert rows["P1"].failure_phase == "p1_equivalence"
    assert rows["P1"].p1_equivalence_verified is False
    assert rows["P1"].wire_update_command_attempts == 0
    assert rows["P1"].actual_wire_update_entry_count == 0
    assert rows["P1"].planning_time_ms is not None and rows["P1"].planning_time_ms >= 0.0
    assert res.stray_runner_collections == ()
    assert res.pre_existing_collections_preserved is True


def test_f4_live_singular_write_concern_error_and_upsert_matched() -> None:
    cname = f"p34r_f4_live_{uuid.uuid4().hex[:8]}"
    listener = ScopedMigrationTelemetryListener()
    client: MongoClient[dict[str, Any]] = MongoClient(
        MONGO_URI, serverSelectionTimeoutMS=5000, event_listeners=[listener]
    )
    try:
        db = client[TEST_DB_NAME]
        db.drop_collection(cname)
        db[cname].insert_one({"_id": "d1", "v": 1})

        # Part A1: Standalone w=2 emits ok:0 OperationFailure -> wire_update_command_failed == 1
        w2_coll = db.get_collection(cname, write_concern=client.write_concern.__class__(w=2, wtimeout=10))
        with listener.capture_window(target_db=TEST_DB_NAME, scoped_collections=(cname,)) as slot_w2:
            with pytest.raises((WriteConcernError, OperationFailure)):
                w2_coll.update_many({}, {"$set": {"v": 2}})
        assert slot_w2[0].wire_update_command_attempts == 1
        assert slot_w2[0].wire_update_command_failed == 1
        assert slot_w2[0].wire_entries_command_failed == 1

        # Part A2: Singular wire `writeConcernError` payload inside listener capture (exact replica-set wire format)
        with listener.capture_window(target_db=TEST_DB_NAME, scoped_collections=(cname,)) as slot_wce:
            ev_s = type("_St", (), {"command_name": "update", "database_name": TEST_DB_NAME, "connection_id": ("127.0.0.1", 27017), "server_connection_id": 1, "request_id": 9101, "operation_id": 9101, "command": {"update": cname, "updates": [{}], "ordered": True}})()
            ev_r = type("_Su", (), {"command_name": "update", "database_name": TEST_DB_NAME, "connection_id": ("127.0.0.1", 27017), "server_connection_id": 1, "request_id": 9101, "operation_id": 9101, "reply": {"ok": 1.0, "n": 1, "nModified": 1, "writeConcernError": {"code": 64, "errmsg": "waiting for replication"}}})()
            listener.started(ev_s)  # type: ignore[arg-type]
            listener.succeeded(ev_r)  # type: ignore[arg-type]
        snap_wce = slot_wce[0]
        assert snap_wce.wire_update_command_attempts == 1
        assert snap_wce.wire_update_command_succeeded == 1
        assert snap_wce.wire_update_command_clean_write_success == 0
        assert snap_wce.wire_update_command_with_errors == 1
        assert snap_wce.wire_update_write_concern_error_commands == 1
        assert snap_wce.wire_update_write_concern_error_count == 1
        assert snap_wce.wire_entries_with_write_concern_error == 1
        assert snap_wce.wire_entries_clean_succeeded == 0

        # Part B: Live upsert=True inserting missing document returns driver matched_count=0 -> wire matched=0, upserted=1!
        with listener.capture_window(target_db=TEST_DB_NAME, scoped_collections=(cname,)) as slot_ups:
            res_ups = db[cname].update_many(
                {"_id": "new_upsert_doc"},
                {"$set": {"created": True}},
                upsert=True,
            )
        snap_ups = slot_ups[0]
        assert res_ups.matched_count == 0
        assert res_ups.upserted_id == "new_upsert_doc"
        assert snap_ups.wire_reply_docs_matched == 0
        assert snap_ups.wire_reply_docs_upserted == 1
    finally:
        client.close()
        _clean_collections((cname,))


def test_f5_live_partial_config_feasible_8_5mb_add_delete(tmp_path: Path) -> None:
    spec = WorkloadSpec.create(
        workload_id="F5_LIVE_PARTIAL",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=501,
        workload_seed=501,
        requested_doc_count=2,
        requested_collection_count=1,
        requested_sco_count=4,
    )
    schema = LogicalSchema.from_dict(TEST_DB_NAME, {"coll_0": {"keep": DataType.INT}})
    docs = {"coll_0": [{"_id": f"doc_{i}", "keep": i} for i in range(2)]}
    half_plus = "A" * 8_500_000
    ops = [
        AddAttrOp("coll_0", "big1", DataType.STRING, half_plus),
        DeleteFeatureOp("coll_0", ("big1",)),
        AddAttrOp("coll_0", "big2", DataType.STRING, half_plus),
        DeleteFeatureOp("coll_0", ("big2",)),
    ]
    act = _compute_workload_actual_metrics(spec, schema, ops, docs)
    assert act.feasibility_status == "partial_config_feasible"
    assert act.feasible_configs == ("B1", "B2")
    sfp, dfp, wfp = _compute_canonical_fingerprints(TEST_DB_NAME, schema, ops, docs, spec)
    gw = GeneratedWorkload(
        spec=spec,
        database_name=TEST_DB_NAME,
        logical_schema=schema,
        operations=ops,
        initial_docs_by_coll=docs,
        actual_metrics=act,
        script_fingerprint=sfp,
        dataset_fingerprint=dfp,
        workload_fingerprint=wfp,
    )

    cfg = BenchmarkRunConfig(
        experiment_id=f"f5_{uuid.uuid4().hex[:6]}",
        mongo_uri=MONGO_URI,
        database_name=TEST_DB_NAME,
        configs=ACTIVE_SEVEN_CONFIGS,
        warmup_repetitions=0,
        measured_repetitions=1,
        ordering_mode="fixed",
        measure_both_p1_representations=False,
        collect_explain_diagnostics=False,
        include_fault_injected_fallback_control=False,
        output_dir=str(tmp_path / "f5_out"),
    )
    res = BenchmarkRunner(cfg).run([gw])
    by_cfg = {r.requested_config: r for r in res.raw_observations}
    assert len(by_cfg) == 7
    for ok_c in ("B1", "B2"):
        assert by_cfg[ok_c].status == "succeeded"
        assert by_cfg[ok_c].correctness_verified is True
        assert by_cfg[ok_c].matched_comparison_eligible is False
    for fail_c in ("C1", "C2", "C3", "C4", "P1"):
        assert by_cfg[fail_c].status == "failed_execution"
        assert by_cfg[fail_c].matched_comparison_eligible is False
    summary = json.loads((tmp_path / "f5_out" / "summary_report.json").read_text(encoding="utf-8"))
    assert summary["experiment_status"] == "completed"
    assert summary["counts"]["measured_matched_eligible"] == 0
    assert summary["counts"]["measured_partial_feasible"] == 7
    assert res.stray_runner_collections == ()
    assert res.pre_existing_collections_preserved is True


def test_f7_live_durable_persistence_on_failures_and_cli_boundary_verdict(tmp_path: Path) -> None:
    spec = WorkloadSpec.create(
        workload_id="F7W",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=701,
        workload_seed=701,
        requested_doc_count=3,
        requested_collection_count=1,
        requested_sco_count=2,
    )

    # Part A: Mid-run C2 planning failure after B1 completes preserves B1 AND records C2 failure cleanly
    orig_build = measure_plan_build

    def _fail_c2_plan(mcfg: MigrationConfig, ops: Any, sch: Any, **kw: Any) -> Any:
        if mcfg == MigrationConfig.C2:
            raise ValueError("injected_c2_planning_boom")
        return orig_build(mcfg, ops, sch, **kw)

    out_a = tmp_path / "f7_plan_fail"
    cfg_a = BenchmarkRunConfig(
        experiment_id=f"f7a_{uuid.uuid4().hex[:6]}",
        mongo_uri=MONGO_URI,
        database_name=TEST_DB_NAME,
        configs=(MigrationConfig.B1, MigrationConfig.C2, MigrationConfig.C4),
        warmup_repetitions=0,
        measured_repetitions=1,
        ordering_mode="fixed",
        collect_explain_diagnostics=False,
        include_fault_injected_fallback_control=False,
        output_dir=str(out_a),
    )
    with patch("benchmarks.runner.measure_plan_build", side_effect=_fail_c2_plan):
        res_a = BenchmarkRunner(cfg_a).run([spec])

    assert res_a.experiment_status == "completed_with_run_failures"
    by_cfg = {r.requested_config: r for r in res_a.raw_observations}
    assert by_cfg["B1"].status == "succeeded" and by_cfg["B1"].correctness_verified is True
    assert by_cfg["C2"].status == "failed_planning"
    assert by_cfg["C2"].planning_time_ms is None
    assert by_cfg["C2"].failed_phase_elapsed_ms is not None and by_cfg["C2"].failed_phase_elapsed_ms >= 0.0
    assert by_cfg["C4"].status == "succeeded" and by_cfg["C4"].correctness_verified is True
    assert (out_a / "observations_journal.jsonl").exists()
    persisted_a = json.loads((out_a / "raw_observations.json").read_text(encoding="utf-8"))
    assert len(persisted_a) == 3
    with (out_a / "raw_observations.csv").open(encoding="utf-8") as fh:
        assert len(list(csv.DictReader(fh))) == 3

    # Part B: Hard unhandled exception mid-rep (C4 finishes BEFORE B1, crash on step 2 before B1 completes)
    import benchmarks.runner as runner_mod

    orig_read = runner_mod.read_collection_documents
    read_calls = 0

    def _crash_before_b1(db: Any, cname: str) -> Any:
        nonlocal read_calls
        read_calls += 1
        # Wait: restore_and_verify_collections calls read_collection_documents once per reset;
        # call 1 = C4 reset read, call 2 = C4 post-run read, call 3 = B1 reset read -> abort on post-B1 read (call 4)!
        if read_calls >= 4:
            raise RuntimeError("injected_unhandled_mid_rep_crash")
        return orig_read(db, cname)

    out_b = tmp_path / "f7_hard_abort"
    cfg_b = BenchmarkRunConfig(
        experiment_id=f"f7b_{uuid.uuid4().hex[:6]}",
        mongo_uri=MONGO_URI,
        database_name=TEST_DB_NAME,
        configs=(MigrationConfig.C4, MigrationConfig.B1),
        warmup_repetitions=0,
        measured_repetitions=1,
        ordering_mode="fixed",
        collect_explain_diagnostics=False,
        include_fault_injected_fallback_control=False,
        output_dir=str(out_b),
    )
    with patch("benchmarks.runner.read_collection_documents", side_effect=_crash_before_b1):
        with pytest.raises(RuntimeError, match="injected_unhandled_mid_rep_crash"):
            BenchmarkRunner(cfg_b).run([spec])

    # C4 observation BEFORE crash MUST survive as pending_b1 with correctness_verified=False!
    assert (out_b / "observations_journal.jsonl").exists()
    persisted_b = json.loads((out_b / "raw_observations.json").read_text(encoding="utf-8"))
    assert len(persisted_b) == 1
    assert persisted_b[0]["requested_config"] == "C4"
    assert persisted_b[0]["verification_method"] == "pending_b1"
    assert persisted_b[0]["correctness_verified"] is False
    summary_b = json.loads((out_b / "summary_report.json").read_text(encoding="utf-8"))
    assert summary_b["experiment_status"] == "aborted_with_error"
    assert summary_b["cleanup"]["stray_runner_collections"] == []
    assert summary_b["cleanup"]["pre_existing_collections_preserved"] is True

    # Part C: CLI returns nonzero exit status when a negative boundary control unexpectedly succeeds!
    out_cli = tmp_path / "f7_cli_bnd"
    orig_bnd = BenchmarkRunner._run_boundary_workload

    def _fake_passing_empty_bnd(self: Any, db: Any, listener: Any, workload: Any, pre: Any, created: Any, **kw: Any) -> list[BoundaryObservationRecord]:
        rows = orig_bnd(self, db, listener, workload, pre, created, **kw)
        if workload.spec.boundary_mode == "empty_collection":
            from dataclasses import replace

            return [replace(rows[0], status="succeeded", failure_phase=None)]
        return rows

    with patch.object(BenchmarkRunner, "_run_boundary_workload", new=_fake_passing_empty_bnd):
        rc = cli_mod.main(
            [
                "--experiment-id",
                f"f7cli_{uuid.uuid4().hex[:6]}",
                "--output-dir",
                str(out_cli),
                "--warmups",
                "0",
                "--repetitions",
                "1",
                "--skip-explain",
            ]
        )
    assert rc == 1

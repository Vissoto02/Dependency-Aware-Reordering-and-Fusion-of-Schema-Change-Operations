"""Phase 3.4R unit tests covering F1-F7 and Minor B remediations (strictly offline)."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import patch

from bson import BSON, Int64
import pytest

from benchmarks.runner import (
    ACTIVE_SEVEN_CONFIGS,
    BenchmarkRunConfig,
    BenchmarkRunner,
    _compute_touched_fields_by_coll,
)
from benchmarks.telemetry import (
    DiagnosticExplainReport,
    ScopedMigrationTelemetryListener,
    WireTelemetrySnapshot,
)
from benchmarks.workload_generator import (
    WorkloadFamily,
    WorkloadSpec,
    generate_benchmark_workload,
    load_workload_bson_bundle,
    save_workload_bson_bundle,
)
from src.bson_equivalence import decode_raw_bson_document
from src.execution_plans import (
    MigrationConfig,
    P1Representation,
    PlanIntegrityError,
    compare_measured_p1_plans,
    measure_plan_build,
    verify_measured_p1_plans_equivalent,
)
from src.operations import AddAttrOp, CastAttrOp, DeleteFeatureOp, RenameFeatureOp
from src.schema import LogicalSchema
from src.types import DataType
from scripts import run_benchmarks as cli_mod


class _FakeStarted:
    def __init__(self, command_name: str, database_name: str, conn: Any, req_id: int, op_id: int, command: dict) -> None:
        self.command_name = command_name
        self.database_name = database_name
        self.connection_id = conn
        self.server_connection_id = 1
        self.request_id = req_id
        self.operation_id = op_id
        self.command = command


class _FakeSucceeded:
    def __init__(self, command_name: str, database_name: str, conn: Any, req_id: int, op_id: int, reply: dict) -> None:
        self.command_name = command_name
        self.database_name = database_name
        self.connection_id = conn
        self.server_connection_id = 1
        self.request_id = req_id
        self.operation_id = op_id
        self.reply = reply


def test_f1_non_empty_output_dir_rejected_before_db_access_unit(tmp_path: Path) -> None:
    out_dir = tmp_path / "existing_run"
    out_dir.mkdir()
    sentinel = out_dir / "raw_observations.json"
    sentinel.write_text('[{"keep": true}]', encoding="utf-8")

    spec = WorkloadSpec.create(
        workload_id="U_F1",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=1,
        workload_seed=1,
        requested_doc_count=2,
        requested_collection_count=1,
        requested_sco_count=2,
    )
    cfg = BenchmarkRunConfig(
        experiment_id="u_f1_dir",
        output_dir=str(out_dir),
    )
    with patch("benchmarks.runner.MongoClient", side_effect=AssertionError("DB must not be contacted")):
        with pytest.raises(FileExistsError, match="Refusing to overwrite non-empty"):
            BenchmarkRunner(cfg).run([spec])
    assert sentinel.read_text(encoding="utf-8") == '[{"keep": true}]'

    # CLI without --output-dir must also refuse overwriting existing default experiment folder before DB calls.
    default_run_dir = cli_mod.ROOT / "results" / "phase_3_4b_runs" / "_test_u_f1_cli_collision"
    default_run_dir.mkdir(parents=True, exist_ok=True)
    cli_sentinel = default_run_dir / "raw_observations.json"
    cli_sentinel.write_text('[{"cli": "preserve"}]', encoding="utf-8")
    try:
        with patch("benchmarks.runner.MongoClient", side_effect=AssertionError("DB must not be contacted")):
            rc = cli_mod.main(["--experiment-id", "_test_u_f1_cli_collision"])
        assert rc != 0
        assert cli_sentinel.read_text(encoding="utf-8") == '[{"cli": "preserve"}]'
    finally:
        cli_sentinel.unlink(missing_ok=True)
        try:
            default_run_dir.rmdir()
        except OSError:
            pass


def test_f2_touched_fields_derived_strictly_from_sco_footprints() -> None:
    ops = [
        AddAttrOp("p_c0", "added_f", DataType.INT, 1),
        RenameFeatureOp("p_c0", "old_f", "new_f"),
        CastAttrOp("p_c0", ("cast_f",), DataType.INT),
        DeleteFeatureOp("p_c1", ("del_a", "del_b")),
    ]
    touched = _compute_touched_fields_by_coll(ops, ("p_c0", "p_c1", "p_untouched_keep"))
    assert touched["p_c0"] == {"added_f", "old_f", "new_f", "cast_f"}
    assert touched["p_c1"] == {"del_a", "del_b"}
    # Crucial: untouched collection and untouched fields inside target collections stay absent/empty.
    assert touched["p_untouched_keep"] == set()
    assert "untouched_payload" not in touched["p_c0"]


def test_f3_measured_p1_pair_verification_rejects_mismatched_and_untrusted_plans() -> None:
    schema = LogicalSchema.from_dict(
        "sco_research_dev",
        {
            "c0": {"a": DataType.STRING, "b": DataType.INT, "c": DataType.STRING},
            "c1": {"k": DataType.INT},
        },
    )
    ops_10 = [
        AddAttrOp("c0", "x1", DataType.INT, 1),
        RenameFeatureOp("c0", "a", "a_new"),
        CastAttrOp("c0", ("c",), DataType.INT),
        DeleteFeatureOp("c0", ("b",)),
        AddAttrOp("c1", "y1", DataType.STRING, "hi"),
        AddAttrOp("c0", "x2", DataType.INT, 2),
        CastAttrOp("c0", ("x2",), DataType.DOUBLE),
        RenameFeatureOp("c1", "k", "k2"),
        AddAttrOp("c1", "y2", DataType.BOOL, True),
        DeleteFeatureOp("c1", ("y1",)),
    ]
    ops_1 = [AddAttrOp("c0", "only_one", DataType.INT, 99)]

    m_exp_good = measure_plan_build(
        MigrationConfig.P1, ops_10, schema, p1_representation=P1Representation.EXPLICIT_DAG
    )
    m_pref_good = measure_plan_build(
        MigrationConfig.P1, ops_10, schema, p1_representation=P1Representation.PREFIX_READY
    )
    ok_rep = verify_measured_p1_plans_equivalent(
        m_exp_good,
        m_pref_good,
        expected_operations=ops_10,
        expected_initial_schema=schema,
    )
    assert ok_rep.equivalent is True
    assert ok_rep.accounting_matches is True
    assert m_exp_good.plan.accounting.dag_node_count == 10
    assert m_pref_good.plan.accounting.dag_node_count == 0

    # Counterexample from independent audit: 1-SCO explicit_dag paired with 10-SCO prefix_ready!
    m_exp_1 = measure_plan_build(
        MigrationConfig.P1, ops_1, schema, p1_representation=P1Representation.EXPLICIT_DAG
    )
    bad_rep = compare_measured_p1_plans(
        m_exp_1,
        m_pref_good,
        expected_operations=ops_10,
        expected_initial_schema=schema,
    )
    assert bad_rep.equivalent is False
    assert bad_rep.provenance_matches is False
    assert bad_rep.mismatch_reason is not None and "request_operations_mismatch" in bad_rep.mismatch_reason
    with pytest.raises(PlanIntegrityError, match="Measured P1 representation equivalence failed"):
        verify_measured_p1_plans_equivalent(
            m_exp_1,
            m_pref_good,
            expected_operations=ops_10,
            expected_initial_schema=schema,
        )

    # Wrong schema database must also fail!
    wrong_schema = LogicalSchema.from_dict("other_db", {"c0": {"a": DataType.STRING, "b": DataType.INT, "c": DataType.STRING}, "c1": {"k": DataType.INT}})
    bad_db_rep = compare_measured_p1_plans(
        m_exp_good,
        m_pref_good,
        expected_operations=ops_10,
        expected_initial_schema=wrong_schema,
    )
    assert bad_db_rep.equivalent is False
    assert bad_db_rep.initial_schemas_match is False


def test_f4_wire_telemetry_singular_wce_and_upsert_matched_count() -> None:
    listener = ScopedMigrationTelemetryListener()
    conn = ("127.0.0.1", 27017)

    with listener.capture_window(target_db="db_f4", scoped_collections=("c0",)) as slot:
        # 1. Singular server writeConcernError (not plural writeConcernErrors)
        listener.started(_FakeStarted("update", "db_f4", conn, 1, 10, {"update": "c0", "updates": [{}, {}], "ordered": True}))  # type: ignore[arg-type]
        listener.succeeded(_FakeSucceeded("update", "db_f4", conn, 1, 10, {"ok": 1.0, "n": 4, "nModified": 4, "writeConcernError": {"code": 100, "errmsg": "NotEnoughDataNodes"}}))  # type: ignore[arg-type]

        # 2. Both singular & plural present -> must NOT double-count writeConcernError
        listener.started(_FakeStarted("update", "db_f4", conn, 2, 11, {"update": "c0", "updates": [{}], "ordered": True}))  # type: ignore[arg-type]
        listener.succeeded(_FakeSucceeded("update", "db_f4", conn, 2, 11, {"ok": 1.0, "n": 2, "nModified": 2, "writeConcernErrors": [{"code": 64, "errmsg": "wtimeout"}], "writeConcernError": {"code": 64, "errmsg": "wtimeout"}}))  # type: ignore[arg-type]

        # 3. Pure upsert reply: wire n=1, nModified=0, upserted=[...] -> matched=0, upserted=1!
        listener.started(_FakeStarted("update", "db_f4", conn, 3, 12, {"update": "c0", "updates": [{}], "ordered": True}))  # type: ignore[arg-type]
        listener.succeeded(_FakeSucceeded("update", "db_f4", conn, 3, 12, {"ok": 1.0, "n": 1, "nModified": 0, "upserted": [{"index": 0, "_id": "abc"}]}))  # type: ignore[arg-type]

        # 4. Mixed reply: n=3 with 1 upserted -> matched=2, upserted=1!
        listener.started(_FakeStarted("update", "db_f4", conn, 4, 13, {"update": "c0", "updates": [{}], "ordered": True}))  # type: ignore[arg-type]
        listener.succeeded(_FakeSucceeded("update", "db_f4", conn, 4, 13, {"ok": 1.0, "n": 3, "nModified": 2, "upserted": [{"index": 0, "_id": "def"}]}))  # type: ignore[arg-type]

    snap: WireTelemetrySnapshot = slot[0]
    assert snap.wire_update_command_attempts == 4
    assert snap.wire_update_command_succeeded == 4
    assert snap.wire_update_command_clean_write_success == 2
    assert snap.wire_update_command_with_errors == 2
    assert snap.wire_update_write_concern_error_commands == 2
    assert snap.wire_update_write_concern_error_count == 2  # NOT 3!
    assert snap.wire_entries_with_write_concern_error == 3  # 2 + 1
    assert snap.wire_entries_clean_succeeded == 2
    assert snap.wire_write_concern_error_codes == (64, 100)
    assert snap.wire_reply_docs_matched == 8  # 4 + 2 + 0 + 2
    assert snap.wire_reply_docs_upserted == 2
    assert snap.wire_reply_docs_modified == 8


def test_f5_config_specific_feasibility_vs_global_limit_and_large_bundle(tmp_path: Path) -> None:
    base_spec = WorkloadSpec.create(
        workload_id="F5_MIXED_SIZE",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=51,
        workload_seed=51,
        requested_doc_count=2,
        requested_collection_count=2,
        requested_sco_count=2,
    )
    from benchmarks.workload_generator import (
        GeneratedWorkload,
        _compute_canonical_fingerprints,
        _compute_workload_actual_metrics,
    )

    schema_two = LogicalSchema.from_dict(
        base_spec.database_name,
        {"coll_0": {"a": DataType.INT}, "coll_1": {"b": DataType.INT}},
    )
    docs_two = {
        "coll_0": [{"_id": 1, "a": 1}],
        "coll_1": [{"_id": 1, "b": 2}],
    }
    big_str = "X" * 8_500_000

    # 1. Cross-collection 17 MB total script (< 16 MB per collection!) -> FEASIBLE for ALL 7 configs!
    cross_ops = [
        AddAttrOp("coll_0", "big_0", DataType.STRING, big_str),
        AddAttrOp("coll_1", "big_1", DataType.STRING, big_str),
    ]
    m_cross = _compute_workload_actual_metrics(base_spec, schema_two, cross_ops, docs_two)
    assert m_cross.feasibility_status == "feasible"
    assert m_cross.matched_comparison_eligible is True
    assert len(m_cross.feasible_configs) == 7
    assert m_cross.max_script_total_bytes > 16_777_216

    # 2. Same-collection 2 x 8.5 MB ADD/DELETE pairs -> partial_config_feasible (B1/B2 OK; C1..P1 fail 16 MiB update spec)
    single_spec = WorkloadSpec.create(
        workload_id="F5_PARTIAL_B2",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=52,
        workload_seed=52,
        requested_doc_count=2,
        requested_collection_count=1,
        requested_sco_count=4,
    )
    schema_one = LogicalSchema.from_dict(single_spec.database_name, {"coll_0": {"a": DataType.INT}})
    docs_one = {"coll_0": [{"_id": 1, "a": 1}]}
    partial_ops = [
        AddAttrOp("coll_0", "big_1", DataType.STRING, big_str),
        DeleteFeatureOp("coll_0", ("big_1",)),
        AddAttrOp("coll_0", "big_2", DataType.STRING, big_str),
        DeleteFeatureOp("coll_0", ("big_2",)),
    ]
    m_partial = _compute_workload_actual_metrics(single_spec, schema_one, partial_ops, docs_one)
    assert m_partial.feasibility_status == "partial_config_feasible"
    assert m_partial.matched_comparison_eligible is False
    assert m_partial.feasible_configs == ("B1", "B2")
    for fused_cfg in ("C1", "C2", "C3", "C4", "P1"):
        assert m_partial.infeasible_configs[fused_cfg] == "exceeds_single_update_spec_16mb"

    # 3. Same-collection un-deleted 2 x 8.5 MB ADD -> exceeds_server_limit on ALL 7 configs (stored doc >= 16 MiB)
    both_live_ops = [
        AddAttrOp("coll_0", "big_1", DataType.STRING, big_str),
        AddAttrOp("coll_0", "big_2", DataType.STRING, big_str),
    ]
    m_all_exceed = _compute_workload_actual_metrics(single_spec, schema_one, both_live_ops, docs_one)
    assert m_all_exceed.feasibility_status == "exceeds_server_limit"
    assert m_all_exceed.feasible_configs == ()

    # 4. >16 MiB offline .bson bundle (260 x 65536B initial docs, each doc < 16 MiB) stays FEASIBLE & round-trips!
    spec_bundle = WorkloadSpec.create(
        workload_id="F5_BIG_BUNDLE",
        family=WorkloadFamily.SCALABLE_POPULATION,
        dataset_seed=53,
        workload_seed=53,
        requested_doc_count=260,
        requested_collection_count=1,
        requested_sco_count=2,
        requested_extra_payload_fields=2,
        requested_payload_string_bytes=65536,
    )
    w_big = generate_benchmark_workload(spec_bundle)
    assert w_big.actual_metrics.feasibility_status == "feasible"
    bpath, _ = save_workload_bson_bundle(w_big, tmp_path / "big_ds")
    assert bpath.stat().st_size > 16_777_216
    reloaded_big = load_workload_bson_bundle(bpath)
    assert reloaded_big.workload_fingerprint == w_big.workload_fingerprint


def test_f6_immutable_workload_identity_and_tampered_bson_rejection(tmp_path: Path) -> None:
    spec = WorkloadSpec.create(
        workload_id="F6_MUT",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=61,
        workload_seed=61,
        requested_doc_count=4,
        requested_collection_count=1,
        requested_sco_count=2,
    )
    from benchmarks.workload_generator import GeneratedWorkload, _compute_canonical_fingerprints, _compute_workload_actual_metrics

    schema = LogicalSchema.from_dict(spec.database_name, {"coll_0": {"k": DataType.INT}})
    docs = {"coll_0": [{"_id": i, "k": i} for i in range(4)]}
    caller_map = {"x": [1, Int64(2)]}
    caller_ops = [
        AddAttrOp("coll_0", "m", DataType.MAP, caller_map),
        DeleteFeatureOp("coll_0", ("k",)),
    ]
    act = _compute_workload_actual_metrics(spec, schema, caller_ops, docs)
    sfp, dfp, wfp = _compute_canonical_fingerprints(spec.database_name, schema, caller_ops, docs, spec)
    gw = GeneratedWorkload(
        spec=spec,
        database_name=spec.database_name,
        logical_schema=schema,
        operations=caller_ops,
        initial_docs_by_coll=docs,
        actual_metrics=act,
        script_fingerprint=sfp,
        dataset_fingerprint=dfp,
        workload_fingerprint=wfp,
    )

    # Mutate caller inputs after construction -> GeneratedWorkload stays untouched!
    caller_map["x"].append(999)
    assert gw.operations[0].default_value == {"x": [1, Int64(2)]}  # type: ignore[attr-defined]

    # Mutate nested structures on copy_operations() and .operations -> gw stays untouched!
    copied = gw.copy_operations()
    copied[0].default_value["x"].append(777)  # type: ignore[attr-defined]
    gw.operations[0].default_value["x"].append(888)  # type: ignore[attr-defined]
    assert gw.copy_operations()[0].default_value == {"x": [1, Int64(2)]}  # type: ignore[attr-defined]

    # Mutate actual_metrics dict view -> stored metrics stay untouched!
    gw.actual_metrics.actual_op_family_counts["ADD"] = 999
    assert gw.actual_metrics.actual_op_family_counts["ADD"] == 1

    # Direct attribute assignment rejected!
    with pytest.raises(AttributeError):
        gw.script_fingerprint = "0" * 64  # type: ignore[misc]

    # Direct constructor with forged fingerprint rejected!
    with pytest.raises(ValueError, match="fingerprint verification failed"):
        GeneratedWorkload(
            spec=spec,
            database_name=spec.database_name,
            logical_schema=schema,
            operations=caller_ops,
            initial_docs_by_coll=docs,
            actual_metrics=act,
            script_fingerprint="deadbeef" * 8,
            dataset_fingerprint=dfp,
            workload_fingerprint=wfp,
        )

    # Save valid bundle, then tamper fields inside .bson and verify load_workload_bson_bundle rejects!
    bpath, _ = save_workload_bson_bundle(gw, tmp_path / "f6_ds")
    loaded_ok = load_workload_bson_bundle(bpath)
    assert loaded_ok.workload_fingerprint == gw.workload_fingerprint

    raw = decode_raw_bson_document(bpath.read_bytes())
    raw["fingerprints"]["script_fingerprint"] = "0" * 64
    tampered_fp = tmp_path / "f6_ds" / "tampered_fp.bson"
    tampered_fp.write_bytes(bytes(BSON.encode(raw)))
    with pytest.raises(ValueError, match="fingerprint"):
        load_workload_bson_bundle(tampered_fp)

    raw2 = decode_raw_bson_document(bpath.read_bytes())
    raw2["actual_metrics"]["actual_sco_count"] = 99
    tampered_act = tmp_path / "f6_ds" / "tampered_act.bson"
    tampered_act.write_bytes(bytes(BSON.encode(raw2)))
    with pytest.raises(ValueError, match="actual_metrics"):
        load_workload_bson_bundle(tampered_act)

    raw3 = decode_raw_bson_document(bpath.read_bytes())
    # Same-length key mutation keeps max_script_total_bytes identical, isolating SHA256 fingerprint check
    raw3["operations"][0]["attribute"] = "z"
    tampered_op = tmp_path / "f6_ds" / "tampered_op.bson"
    tampered_op.write_bytes(bytes(BSON.encode(raw3)))
    with pytest.raises(ValueError, match="fingerprint"):
        load_workload_bson_bundle(tampered_op)


def test_minor_b_explain_report_scope_clarity() -> None:
    rep = DiagnosticExplainReport(
        requested_config="P1",
        actual_config="P1",
        scheduler_representation="prefix_ready",
        explain_available=True,
        explain_scope="per_entry_initial_state_dry_run",
        multi_entry_note="Per-entry initial-state dry-run explain diagnostic ONLY",
        explain_total_docs_examined=10,
        explain_n_would_modify=10,
        explain_execution_stages=("UPDATE",),
        entry_diagnostics=(),
    )
    d = rep.to_dict()
    assert d["explain_scope"] == "per_entry_initial_state_dry_run"

"""Phase 3.4R Final Patch offline unit tests covering F5, F6, and F7 contracts."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any

from bson import BSON, Int64
import pytest

from benchmarks.runner import (
    BoundaryObservationRecord,
    RawObservationRecord,
    _is_runtime_server_limit_error,
    classify_boundary_observation,
    classify_raw_observation,
    evaluate_experiment_verdict,
    reconcile_workload_feasibility,
)
from benchmarks.workload_generator import (
    CANONICAL_DEPENDENCY_DENSITY_DEFINITION,
    DEFAULT_LOCAL_SERVER_LIMITS,
    FEASIBILITY_POLICY_VERSION,
    GeneratedWorkload,
    MONGO_MAX_BSON_SIZE,
    WorkloadActualMetrics,
    WorkloadFamily,
    WorkloadSpec,
    _classify_feasibility,
    _compute_canonical_fingerprints,
    _compute_workload_actual_metrics,
    _evaluate_plan_persistence_boundaries,
    generate_benchmark_workload,
    load_workload_bson_bundle,
    recompute_workload_feasibility_for_environment,
    save_workload_bson_bundle,
    verify_workload_bundle_consistency,
)
from scripts import run_benchmarks as cli_mod
from src.bson_equivalence import decode_raw_bson_document
from src.execution_plans import MigrationConfig, PlanIntegrityError, build_execution_plan
from src.operations import AddAttrOp, CastAttrOp, DeleteFeatureOp
from src.schema import LogicalSchema
from src.types import DataType


def _make_raw_record(
    *,
    run_id: str = "R_0",
    workload_id: str = "W0",
    feasibility_status: str = "feasible",
    matched_comparison_eligible: bool = True,
    is_warmup: bool = False,
    requested_config: str = "B2",
    actual_config: str | None = "B2",
    status: str = "succeeded",
    failure_phase: str | None = None,
    error_type: str | None = None,
    error_message: str | None = None,
    initial_reset_verified: bool = True,
    correctness_verified: bool = True,
    indep_ok: bool | None = True,
    b1_ok: bool | None = True,
    ver_method: str = "independent_and_b1_complete",
) -> RawObservationRecord:
    return RawObservationRecord(
        experiment_id="exp_u",
        run_id=run_id,
        workload_id=workload_id,
        workload_family=WorkloadFamily.SMALL_OVERHEAD.value,
        workload_fingerprint="a" * 64,
        dataset_fingerprint="b" * 64,
        script_fingerprint="c" * 64,
        dataset_seed=1,
        workload_seed=1,
        doc_count_mode="per_collection",
        requested_doc_count=4,
        actual_doc_count_total=4,
        actual_collection_count=1,
        requested_sco_count=2,
        actual_sco_count=2,
        actual_dependency_density=0.0,
        intra_collection_dependency_density=0.0,
        feasibility_status=feasibility_status,
        matched_comparison_eligible=matched_comparison_eligible,
        is_warmup=is_warmup,
        repetition_index=0,
        execution_order_position=0,
        requested_config=requested_config,
        actual_config=actual_config,
        requested_scheduler_representation=None,
        actual_scheduler_representation=None,
        p1_alt_representation=None,
        p1_alt_planning_time_ms=None,
        p1_equivalence_verified=None,
        status=status,
        failure_phase=failure_phase,
        error_type=error_type,
        error_message=error_message,
        failed_phase_elapsed_ms=None,
        planning_time_ms=0.5,
        preflight_read_time_ms=0.5,
        execution_time_ms=1.0,
        end_to_end_time_ms=2.0,
        logical_sco_count=2,
        planned_client_call_count=1,
        actual_client_api_call_count=1,
        native_modifier_entry_count=1,
        pipeline_update_entry_count=1,
        aggregation_stage_count=1,
        aggregation_stages_before_consolidation=1,
        aggregation_stages_eliminated=0,
        displaced_occurrence_count=0,
        fused_operation_count=0,
        planned_update_entry_count=2,
        actual_wire_update_entry_count=2,
        wire_update_command_attempts=1,
        wire_update_command_succeeded=1 if status == "succeeded" else 0,
        wire_update_command_failed=0,
        wire_update_command_incomplete=0,
        wire_update_command_clean_write_success=1 if status == "succeeded" else 0,
        wire_update_command_with_errors=0,
        wire_update_write_error_commands=0,
        wire_update_write_concern_error_commands=0,
        wire_update_write_error_count=0,
        wire_update_write_concern_error_count=0,
        wire_entries_clean_succeeded=2 if status == "succeeded" else 0,
        wire_entries_attempted_without_write_error_in_err_batch=0,
        wire_entries_with_write_concern_error=0,
        wire_entries_attempted_before_write_error=0,
        wire_entries_write_error=0,
        wire_entries_ordered_unattempted=0,
        wire_entries_command_failed=0,
        wire_entries_unknown_outcome=0,
        wire_reply_docs_matched=4 if status == "succeeded" else 0,
        wire_reply_docs_modified=4 if status == "succeeded" else 0,
        wire_reply_docs_upserted=0,
        fallback_used=False,
        fallback_reason=None,
        actual_emitted_occurrence_indices="[0, 1]",
        docs_matched=4 if status == "succeeded" else None,
        docs_modified=4 if status == "succeeded" else None,
        partial_docs_matched=None,
        partial_docs_modified=None,
        initial_reset_verified=initial_reset_verified,
        correctness_verified=correctness_verified,
        independent_oracle_verified=indep_ok,
        b1_differential_verified=b1_ok,
        verification_method=ver_method,
        mismatch_details="[]",
        write_concern_acknowledged=True,
        explain_total_docs_examined=4,
        explain_n_would_modify=4,
        explain_execution_stages='["UPDATE"]',
    )


def test_f5_persistence_boundary_model_all_core_cases() -> None:
    # 1. Exact F5 counterexample: 9 MB old + ADD 8.5 MB new + DELETE old
    # B1/B2 commit after ADD new (17.5 MB >= 16 MiB) -> infeasible;
    # C1..P1 commit at end of fused pipeline (~8.5 MB < 16 MiB) -> feasible!
    spec1 = WorkloadSpec.create(
        workload_id="F5_9MB_ADD_DEL",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=5101,
        workload_seed=5101,
        requested_doc_count=2,
        requested_collection_count=1,
        requested_sco_count=2,
    )
    schema1 = LogicalSchema.from_dict(spec1.database_name, {"coll_0": {"old": DataType.STRING}})
    docs1 = {"coll_0": [{"_id": 0, "old": "O" * 9_000_000}]}
    ops1 = [
        AddAttrOp("coll_0", "new", DataType.STRING, "N" * 8_500_000),
        DeleteFeatureOp("coll_0", ("old",)),
    ]
    m1 = _compute_workload_actual_metrics(spec1, schema1, ops1, docs1)
    assert m1.feasibility_status == "partial_config_feasible"
    assert m1.matched_comparison_eligible is False
    assert m1.feasible_configs == ("C1", "C2", "C3", "C4", "P1")
    assert m1.infeasible_configs == {
        "B1": "exceeds_stored_doc_16mb",
        "B2": "exceeds_stored_doc_16mb",
    }

    # 2. Interleaved multi-collection splits C1's coll_0 run: B1, B2, C1 commit 17.5 MB while C2..P1 group coll_0!
    spec2 = WorkloadSpec.create(
        workload_id="F5_INTERLEAVED_C1_SPLIT",
        family=WorkloadFamily.MULTI_COLLECTION_INTERLEAVED,
        dataset_seed=5102,
        workload_seed=5102,
        requested_doc_count=2,
        requested_collection_count=2,
        requested_sco_count=3,
    )
    schema2 = LogicalSchema.from_dict(
        spec2.database_name,
        {"coll_0": {"old": DataType.STRING}, "coll_1": {"t": DataType.INT}},
    )
    docs2 = {
        "coll_0": [{"_id": 0, "old": "O" * 9_000_000}],
        "coll_1": [{"_id": 10, "t": 1}],
    }
    ops2 = [
        AddAttrOp("coll_0", "new", DataType.STRING, "N" * 8_500_000),
        AddAttrOp("coll_1", "tag", DataType.INT, 2),
        DeleteFeatureOp("coll_0", ("old",)),
    ]
    m2 = _compute_workload_actual_metrics(spec2, schema2, ops2, docs2)
    assert m2.feasibility_status == "partial_config_feasible"
    assert m2.feasible_configs == ("C2", "C3", "C4", "P1")
    assert m2.infeasible_configs == {
        "B1": "exceeds_stored_doc_16mb",
        "B2": "exceeds_stored_doc_16mb",
        "C1": "exceeds_stored_doc_16mb",
    }

    # 3. 2 x 8.5 MB ADD/DELETE pairs in same fused command: B1/B2 feasible, C1..P1 fail 16 MiB update spec
    ops3 = [
        AddAttrOp("coll_0", "b1", DataType.STRING, "A" * 8_500_000),
        DeleteFeatureOp("coll_0", ("b1",)),
        AddAttrOp("coll_0", "b2", DataType.STRING, "B" * 8_500_000),
        DeleteFeatureOp("coll_0", ("b2",)),
    ]
    schema3 = LogicalSchema.from_dict(spec1.database_name, {"coll_0": {"keep": DataType.INT}})
    docs3 = {"coll_0": [{"_id": 0, "keep": 1}]}
    m3 = _compute_workload_actual_metrics(spec1, schema3, ops3, docs3)
    assert m3.feasibility_status == "partial_config_feasible"
    assert m3.feasible_configs == ("B1", "B2")
    assert all(m3.infeasible_configs[c] == "exceeds_single_update_spec_16mb" for c in ("C1", "C2", "C3", "C4", "P1"))

    # 4. 1001 ADD stage reduction: B1, B2, C3, C4, P1 feasible; C1, C2 fail >1000 pipeline stages
    ops4 = [AddAttrOp("coll_0", f"f{i}", DataType.INT, i) for i in range(1001)]
    m4 = _compute_workload_actual_metrics(spec1, schema3, ops4, docs3)
    assert m4.feasibility_status == "partial_config_feasible"
    assert m4.feasible_configs == ("B1", "B2", "C3", "C4", "P1")
    assert m4.infeasible_configs == {
        "C1": "exceeds_1000_pipeline_stages",
        "C2": "exceeds_1000_pipeline_stages",
    }

    # 5. Cross-collection 17 MB total script across two collections -> ALL 7 feasible!
    docs5 = {
        "coll_0": [{"_id": 0, "t": 1}],
        "coll_1": [{"_id": 1, "t": 2}],
    }
    schema5 = LogicalSchema.from_dict(
        spec2.database_name, {"coll_0": {"t": DataType.INT}, "coll_1": {"t": DataType.INT}}
    )
    ops5 = [
        AddAttrOp("coll_0", "big0", DataType.STRING, "X" * 8_500_000),
        AddAttrOp("coll_1", "big1", DataType.STRING, "Y" * 8_500_000),
    ]
    m5 = _compute_workload_actual_metrics(spec2, schema5, ops5, docs5)
    assert m5.feasibility_status == "feasible"
    assert m5.matched_comparison_eligible is True
    assert len(m5.feasible_configs) == 7

    # 6. Final persisted doc >= 16 MiB -> exceeds_server_limit on ALL 7 configs!
    ops6 = [AddAttrOp("coll_0", "extra", DataType.STRING, "N" * 8_500_000)]
    m6 = _compute_workload_actual_metrics(spec1, schema1, ops6, docs1)
    assert m6.feasibility_status == "exceeds_server_limit"
    assert m6.feasible_configs == ()
    assert len(m6.infeasible_configs) == 7

    # 7. Variable-length CAST near 16 MiB -> uncertain_requires_execution across configs!
    schema7 = LogicalSchema.from_dict(
        spec1.database_name, {"coll_0": {"pad": DataType.STRING, "num": DataType.INT}}
    )
    docs7 = {"coll_0": [{"_id": 0, "pad": "P" * 16_777_140, "num": 42}]}
    ops7 = [CastAttrOp("coll_0", ("num",), DataType.STRING)]
    m7 = _compute_workload_actual_metrics(spec1, schema7, ops7, docs7)
    assert m7.feasibility_status == "uncertain_requires_execution"
    assert len(m7.uncertain_configs) == 7
    assert all(v == "persisted_doc_size_uncertain_near_16mb" for v in m7.uncertain_configs.values())

    # 8. Large intermediate pipeline expansion >= threshold before final shrink -> uncertain!
    plan_int = build_execution_plan(MigrationConfig.C2, ops1, schema1)
    b_stat, b_reason, p_max, i_max = _evaluate_plan_persistence_boundaries(
        docs1,
        plan_int,
        max_bson_size=MONGO_MAX_BSON_SIZE,
        pipeline_intermediate_warn_bytes=16_000_000,
    )
    assert i_max >= 16_000_000 and p_max < MONGO_MAX_BSON_SIZE
    assert b_stat == "uncertain"
    assert b_reason == "intermediate_pipeline_memory_uncertain"


def test_f6_deep_spec_metrics_immutability_and_bundle_metadata_validation(tmp_path: Path) -> None:
    spec = WorkloadSpec.create(
        workload_id="F6_DEEP_IMM",
        family=WorkloadFamily.MIXED_DEPENDENCIES,
        dataset_seed=6101,
        workload_seed=6201,
        requested_doc_count=6,
        requested_collection_count=2,
        requested_sco_count=6,
    )
    gw = generate_benchmark_workload(spec)
    assert gw.actual_metrics.dependency_density_definition == CANONICAL_DEPENDENCY_DENSITY_DEFINITION
    assert gw.actual_metrics.feasibility_policy_version == FEASIBILITY_POLICY_VERSION
    assert gw.actual_metrics.recorded_server_limits == DEFAULT_LOCAL_SERVER_LIMITS

    # 1. Counterexample: direct repeat __init__ on spec and metrics MUST fail!
    with pytest.raises(AttributeError):
        gw.spec.__init__(
            workload_id="HACK",
            family=WorkloadFamily.SMALL_OVERHEAD,
            dataset_seed=1,
            workload_seed=999999,
        )
    with pytest.raises(AttributeError):
        gw.actual_metrics.__init__(  # type: ignore[misc]
            actual_collection_count=1,
            actual_target_collection_count=1,
            actual_doc_count_total=1,
            actual_doc_counts_by_coll={},
            actual_sco_count=1,
            actual_op_family_counts={},
            actual_multi_attr_op_count=0,
            actual_max_multi_attr_width=1,
            actual_initial_field_counts={},
            actual_avg_doc_field_count=1.0,
            actual_missing_proportion=0.0,
            actual_null_proportion=0.0,
            actual_dag_node_count=1,
            actual_dag_edge_count=0,
            actual_dependency_denominator=0,
            actual_dependency_density=0.0,
            intra_collection_dependency_denominator=0,
            intra_collection_dependency_density=0.0,
            dependency_density_definition=CANONICAL_DEPENDENCY_DENSITY_DEFINITION,
            independent_oracle_supported=True,
            feasibility_status="feasible",
            feasibility_notes="x",
        )

    # 2. Direct attribute assignment and delattr rejected across containers
    with pytest.raises(AttributeError):
        gw.spec.workload_seed = 777  # type: ignore[misc]
    with pytest.raises(AttributeError):
        del gw.spec.workload_seed  # type: ignore[misc]
    with pytest.raises(AttributeError):
        gw.actual_metrics.actual_sco_count = 777  # type: ignore[misc]
    with pytest.raises(AttributeError):
        gw.spec = spec  # type: ignore[misc]
    with pytest.raises(AttributeError):
        del gw.spec  # type: ignore[misc]

    # Caller dict mutations on detached views never affect gw
    m_view = gw.actual_metrics
    m_view.actual_doc_counts_by_coll.clear()
    assert gw.actual_metrics.actual_doc_counts_by_coll != {}

    # 3. Bundle save + consistency verification + tampering rejections
    bpath, mpath = save_workload_bson_bundle(gw, tmp_path / "f6_bundle")
    verified_gw = verify_workload_bundle_consistency(bpath, mpath)
    assert verified_gw.workload_fingerprint == gw.workload_fingerprint

    # Exact metric_label.py counterexample: altering dependency_density_definition
    raw = decode_raw_bson_document(bpath.read_bytes())
    raw["actual_metrics"]["dependency_density_definition"] = "edges divided by document count"
    t_lbl = tmp_path / "f6_bundle" / "bad_label.bson"
    t_lbl.write_bytes(bytes(BSON.encode(raw)))
    with pytest.raises(ValueError, match="dependency_density_definition"):
        load_workload_bson_bundle(t_lbl)

    # Tampered denominator, policy version, missing nested key, altered seed, extra key
    raw_denom = decode_raw_bson_document(bpath.read_bytes())
    raw_denom["actual_metrics"]["actual_dependency_denominator"] += 1
    p_den = tmp_path / "f6_bundle" / "bad_denom.bson"
    p_den.write_bytes(bytes(BSON.encode(raw_denom)))
    with pytest.raises(ValueError, match="actual_dependency_denominator"):
        load_workload_bson_bundle(p_den)

    raw_pol = decode_raw_bson_document(bpath.read_bytes())
    raw_pol["actual_metrics"]["feasibility_policy_version"] = "legacy_v0"
    p_pol = tmp_path / "f6_bundle" / "bad_policy.bson"
    p_pol.write_bytes(bytes(BSON.encode(raw_pol)))
    with pytest.raises(ValueError, match="feasibility_policy_version"):
        load_workload_bson_bundle(p_pol)

    raw_miss = decode_raw_bson_document(bpath.read_bytes())
    del raw_miss["actual_metrics"]["uncertain_configs"]
    p_miss = tmp_path / "f6_bundle" / "missing_key.bson"
    p_miss.write_bytes(bytes(BSON.encode(raw_miss)))
    with pytest.raises(ValueError, match="keys mismatch"):
        load_workload_bson_bundle(p_miss)

    raw_seed = decode_raw_bson_document(bpath.read_bytes())
    raw_seed["spec"]["workload_seed"] = 999999
    p_seed = tmp_path / "f6_bundle" / "bad_seed.bson"
    p_seed.write_bytes(bytes(BSON.encode(raw_seed)))
    with pytest.raises(ValueError, match="fingerprint"):
        load_workload_bson_bundle(p_seed)

    raw_doc_mod = decode_raw_bson_document(bpath.read_bytes())
    raw_doc_mod["initial_docs_by_coll"]["coll_0"][0]["tampered_field"] = "bad"
    p_doc = tmp_path / "f6_bundle" / "bad_doc.bson"
    p_doc.write_bytes(bytes(BSON.encode(raw_doc_mod)))
    with pytest.raises(ValueError, match="actual_metrics|fingerprint"):
        load_workload_bson_bundle(p_doc)

    raw_op_mod = decode_raw_bson_document(bpath.read_bytes())
    if raw_op_mod["operations"]:
        raw_op_mod["operations"][0]["collection"] = "wrong_coll"
        p_op = tmp_path / "f6_bundle" / "bad_op.bson"
        p_op.write_bytes(bytes(BSON.encode(raw_op_mod)))
        with pytest.raises(ValueError):
            load_workload_bson_bundle(p_op)

    # >16 MiB multi-doc BSON round-trip + manifest consistency
    spec_big = WorkloadSpec.create(
        workload_id="F6_BIG_ROUNDTRIP",
        family=WorkloadFamily.SCALABLE_POPULATION,
        dataset_seed=6199,
        workload_seed=6199,
        requested_doc_count=260,
        requested_collection_count=1,
        requested_sco_count=2,
        requested_extra_payload_fields=2,
        requested_payload_string_bytes=65536,
    )
    gw_big = generate_benchmark_workload(spec_big)
    bp_big, mp_big = save_workload_bson_bundle(gw_big, tmp_path / "big_f6")
    assert bp_big.stat().st_size > 16_777_216
    assert verify_workload_bundle_consistency(bp_big, mp_big).workload_fingerprint == gw_big.workload_fingerprint

    # Tampered manifest.json vs .bson rejected by verify_workload_bundle_consistency
    import json

    man = json.loads(mpath.read_text(encoding="utf-8"))
    man["actual_metrics"]["actual_sco_count"] = 999
    t_man = tmp_path / "f6_bundle" / "tampered.manifest.json"
    t_man.write_text(json.dumps(man), encoding="utf-8")
    with pytest.raises(ValueError, match="manifest 'actual_metrics'"):
        verify_workload_bundle_consistency(bpath, t_man)

    # 4. Environment drift separation: historical 8 MB limit bundle vs current 16 MiB environment
    schema_h = LogicalSchema.from_dict("sco_research_dev", {"coll_0": {"old": DataType.STRING}})
    docs_h = {"coll_0": [{"_id": 0, "old": "O" * 9_000_000}]}
    ops_h = [
        AddAttrOp("coll_0", "new", DataType.STRING, "N" * 8_500_000),
        DeleteFeatureOp("coll_0", ("old",)),
    ]
    spec_h = WorkloadSpec.create(
        workload_id="F6_ENV_HIST",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=6102,
        workload_seed=6102,
        requested_doc_count=1,
        requested_collection_count=1,
        requested_sco_count=2,
    )
    hist_limits = {**DEFAULT_LOCAL_SERVER_LIMITS, "maxBsonObjectSize": 8_000_000}
    act_h = _compute_workload_actual_metrics(
        spec_h, schema_h, ops_h, docs_h, server_limits=hist_limits
    )
    assert act_h.feasibility_status == "exceeds_server_limit"
    sfp, dfp, wfp = _compute_canonical_fingerprints(
        spec_h.database_name, schema_h, ops_h, docs_h, spec_h
    )
    gw_h = GeneratedWorkload(
        spec=spec_h,
        database_name=spec_h.database_name,
        logical_schema=schema_h,
        operations=ops_h,
        initial_docs_by_coll=docs_h,
        actual_metrics=act_h,
        script_fingerprint=sfp,
        dataset_fingerprint=dfp,
        workload_fingerprint=wfp,
    )
    bp_h, _ = save_workload_bson_bundle(gw_h, tmp_path / "hist_bundle")
    with pytest.raises(ValueError, match="recorded_server_limits differ"):
        load_workload_bson_bundle(bp_h, allow_environment_drift=False)
    loaded_h = load_workload_bson_bundle(bp_h, allow_environment_drift=True)
    recomp = recompute_workload_feasibility_for_environment(loaded_h)
    assert recomp["historical_recorded_feasibility"]["feasibility_status"] == "exceeds_server_limit"
    assert recomp["current_environment_feasibility"]["feasibility_status"] == "partial_config_feasible"
    assert recomp["environment_matches_historical"] is False


def test_f7_unified_classification_and_verdict_alignment() -> None:
    inf_map = {c: "exceeds_single_update_spec_16mb" for c in ("C1", "C2", "C3", "C4", "P1")}
    manifest = {
        "spec": {"workload_id": "W_PARTIAL"},
        "actual_metrics": {
            "feasibility_status": "partial_config_feasible",
            "matched_comparison_eligible": False,
            "feasible_configs": ["B1", "B2"],
            "infeasible_configs": inf_map,
            "uncertain_configs": {},
        },
    }

    # 1. Counterexample: feasible B2 succeeds with corrupted DB state on partial_config_feasible!
    bad_b2 = _make_raw_record(
        run_id="W_PARTIAL_m0_B2",
        workload_id="W_PARTIAL",
        feasibility_status="partial_config_feasible",
        matched_comparison_eligible=False,
        requested_config="B2",
        actual_config="B2",
        status="succeeded",
        correctness_verified=False,
        indep_ok=False,
        b1_ok=False,
        ver_method="independent_and_b1_complete",
    )
    cls_bad = classify_raw_observation(bad_b2, infeasible_configs=inf_map)
    assert cls_bad["config_feasibility"] == "feasible"
    assert cls_bad["outcome_classification"] == "unexpected_correctness_failure"
    assert cls_bad["unexpected_failure"] is True

    verdict_bad = evaluate_experiment_verdict(
        raw_observations=[bad_b2],
        workload_manifests=[manifest],
        require_measured_observation=True,
        require_p1_equivalence=False,
    )
    assert verdict_bad["passed"] is False
    assert verdict_bad["recommended_status"] == "completed_with_run_failures"

    # CLI validator uses identical logic and catches it!
    fake_res = type(
        "_FakeRes",
        (),
        {
            "experiment_status": "completed",
            "stray_runner_collections": (),
            "pre_existing_collections_preserved": True,
            "raw_observations": (bad_b2,),
            "boundary_observations": (),
            "p1_planner_observations": (),
            "workload_manifests": (manifest,),
        },
    )()
    assert cli_mod._validate_cli_run_outcomes(fake_res, boundaries_requested=()) != []

    # 2. Warmup correctness failure MUST also fail both runner verdict and CLI!
    bad_warmup = replace(
        _make_raw_record(
            run_id="W_M_w0_C4",
            workload_id="W_MATCH",
            is_warmup=True,
            requested_config="C4",
            actual_config="C4",
            correctness_verified=False,
            indep_ok=False,
            b1_ok=False,
        )
    )
    m_match = {
        "spec": {"workload_id": "W_MATCH"},
        "actual_metrics": {
            "feasibility_status": "feasible",
            "matched_comparison_eligible": True,
            "feasible_configs": ["B1", "B2", "C1", "C2", "C3", "C4", "P1"],
            "infeasible_configs": {},
            "uncertain_configs": {},
        },
    }
    good_meas = _make_raw_record(run_id="W_M_m0_C4", workload_id="W_MATCH", requested_config="C4", actual_config="C4")
    v_warm = evaluate_experiment_verdict(
        raw_observations=[bad_warmup, good_meas],
        workload_manifests=[m_match],
        require_measured_observation=True,
        require_p1_equivalence=False,
    )
    assert v_warm["passed"] is False
    assert v_warm["counts"]["warmup_unexpected_failures"] == 1

    # 3. Legitimate partial-feasible workload: B1 & B2 succeed verified, C1..P1 fail as infeasible
    ok_rows = [
        _make_raw_record(
            run_id=f"W_PARTIAL_m0_{c}",
            workload_id="W_PARTIAL",
            feasibility_status="partial_config_feasible",
            matched_comparison_eligible=False,
            requested_config=c,
            actual_config=c,
            status="succeeded",
            correctness_verified=True,
        )
        for c in ("B1", "B2")
    ] + [
        _make_raw_record(
            run_id=f"W_PARTIAL_m0_{c}",
            workload_id="W_PARTIAL",
            feasibility_status="partial_config_feasible",
            matched_comparison_eligible=False,
            requested_config=c,
            actual_config=c,
            status="failed_execution",
            failure_phase="execution",
            error_type="DocumentTooLarge",
            error_message="16MB update spec exceeded",
            correctness_verified=False,
            indep_ok=None,
            b1_ok=None,
            ver_method="execution_failed",
        )
        for c in ("C1", "C2", "C3", "C4", "P1")
    ]
    v_ok_part = evaluate_experiment_verdict(
        raw_observations=ok_rows,
        workload_manifests=[manifest],
        require_measured_observation=True,
        require_p1_equivalence=False,
    )
    assert v_ok_part["passed"] is True
    assert v_ok_part["recommended_status"] == "completed"

    # 3b. Feasible B2 planning failure on partial_config_feasible + mixed matched+partial fail
    plan_fail_b2 = _make_raw_record(
        run_id="W_PARTIAL_m0_B2_planfail",
        workload_id="W_PARTIAL",
        feasibility_status="partial_config_feasible",
        matched_comparison_eligible=False,
        requested_config="B2",
        actual_config=None,
        status="failed_planning",
        failure_phase="planning",
        error_type="ValueError",
        error_message="boom",
        correctness_verified=False,
        indep_ok=None,
        b1_ok=None,
        ver_method="execution_failed",
    )
    cls_pf = classify_raw_observation(plan_fail_b2, infeasible_configs=inf_map)
    assert cls_pf["outcome_classification"] == "unexpected_failed_planning"
    assert cls_pf["unexpected_failure"] is True
    v_mixed = evaluate_experiment_verdict(
        raw_observations=[good_meas, plan_fail_b2],
        workload_manifests=[m_match, manifest],
        require_measured_observation=True,
        require_p1_equivalence=False,
    )
    assert v_mixed["passed"] is False
    assert v_mixed["recommended_status"] == "completed_with_run_failures"

    # 4. Statically uncertain config reconciliation (pass vs server limit vs unexpected bug)
    unc_map = {"C2": "persisted_doc_size_uncertain_near_16mb", "B2": "persisted_doc_size_uncertain_near_16mb"}
    u_pass = _make_raw_record(requested_config="C2", actual_config="C2", correctness_verified=True)
    u_lim = _make_raw_record(
        requested_config="B2",
        actual_config="B2",
        status="failed_execution",
        failure_phase="execution",
        error_type="OperationFailure",
        error_message="resulting document would be larger than maximum size (10334)",
        correctness_verified=False,
        indep_ok=None,
        b1_ok=None,
        ver_method="execution_failed",
    )
    u_bug = _make_raw_record(
        requested_config="B2",
        actual_config="B2",
        status="failed_execution",
        failure_phase="execution",
        error_type="OperationFailure",
        error_message="ConversionFailure parsing string",
        correctness_verified=False,
        indep_ok=None,
        b1_ok=None,
        ver_method="execution_failed",
    )
    assert classify_raw_observation(u_pass, uncertain_configs=unc_map)["unexpected_failure"] is False
    assert classify_raw_observation(u_lim, uncertain_configs=unc_map)["outcome_classification"] == "uncertain_observed_infeasible_server_limit"
    assert classify_raw_observation(u_bug, uncertain_configs=unc_map)["unexpected_failure"] is True

    # Reconcile manifest cleanly
    m_unc = {
        "spec": {"workload_id": "W_UNC"},
        "actual_metrics": {
            "feasibility_status": "uncertain_requires_execution",
            "matched_comparison_eligible": False,
            "feasible_configs": ["B1", "C1", "C3", "C4", "P1"],
            "infeasible_configs": {},
            "uncertain_configs": {"B2": "near_16mb", "C2": "near_16mb"},
        },
    }
    rec_rows = [
        _make_raw_record(workload_id="W_UNC", requested_config=c, actual_config=c)
        for c in ("B1", "C1", "C2", "C3", "C4", "P1")
    ] + [replace(u_lim, workload_id="W_UNC")]
    reconciled = reconcile_workload_feasibility(m_unc, rec_rows)
    assert reconciled["reconciled_from_uncertain"] is True
    assert reconciled["observed_feasibility_status"] == "partial_config_feasible"
    assert reconciled["observed_infeasible_configs"]["B2"] == "runtime_observed_server_limit"

    # 5. Boundary control checks reject unexpected success
    bad_bnd = BoundaryObservationRecord(
        experiment_id="e",
        control_id="bnd_1",
        workload_id="BND_EMPTY",
        boundary_category="empty_collection_preflight",
        feasibility_status="empty_collection_preflight",
        requested_config="B2",
        actual_config="B2",
        fault_injected=False,
        status="succeeded",
        failure_phase=None,
        error_type=None,
        error_message=None,
        planning_time_ms=0.1,
        preflight_read_time_ms=0.1,
        execution_time_ms=0.1,
        end_to_end_time_ms=0.3,
        failed_phase_elapsed_ms=None,
        actual_client_api_call_count=1,
        wire_update_command_attempts=1,
        wire_update_command_succeeded=1,
        wire_update_command_failed=0,
        wire_update_command_clean_write_success=1,
        wire_update_command_with_errors=0,
        wire_update_write_error_count=0,
        wire_entries_ordered_unattempted=0,
        actual_wire_update_entry_count=1,
        fallback_used=False,
        fallback_reason=None,
        docs_matched=0,
        docs_modified=0,
        partial_docs_matched=None,
        partial_docs_modified=None,
        notes="",
    )
    assert classify_boundary_observation(bad_bnd)["unexpected_failure"] is True


def test_f5_f6_f7_final_audit_corrections_regression(tmp_path: Path) -> None:
    # 1. Exact 16,777,216-byte initial document MUST be feasible (<= maxBsonObjectSize is inclusive);
    # 16,777,217 bytes MUST be exceeds_server_limit.
    spec_eq = WorkloadSpec.create(
        workload_id="EXACT_16MB",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=8101,
        workload_seed=8101,
        requested_doc_count=1,
        requested_collection_count=1,
        requested_sco_count=1,
    )
    sch_eq = LogicalSchema.from_dict(spec_eq.database_name, {"data": {"old": DataType.STRING}})
    exact_doc = {"_id": 1, "old": ""}
    exact_doc["old"] = "x" * (MONGO_MAX_BSON_SIZE - len(bytes(BSON.encode(exact_doc))))
    assert len(bytes(BSON.encode(exact_doc))) == MONGO_MAX_BSON_SIZE
    drops = [DeleteFeatureOp("data", ("old",))]
    st_eq, _, extra_eq = _classify_feasibility(spec_eq, sch_eq, drops, {"data": [exact_doc]})
    assert st_eq == "feasible"
    assert extra_eq["matched_comparison_eligible"] is True

    over_doc = {"_id": 1, "old": exact_doc["old"] + "z"}
    assert len(bytes(BSON.encode(over_doc))) == MONGO_MAX_BSON_SIZE + 1
    st_over, _, _ = _classify_feasibility(spec_eq, sch_eq, drops, {"data": [over_doc]})
    assert st_over == "exceeds_server_limit"

    # 2. Exact 65-document sampling counterexample (bounds.py):
    # Sampling skips doc 64 where DELETE shrinks less than keep+ADD; must NOT claim "feasible"!
    sch_s = LogicalSchema.from_dict("audit", {"a": {"old": DataType.STRING, "keep": DataType.STRING}})
    docs_s = [{"_id": i, "old": "d" * 800, "keep": "x"} for i in range(64)]
    docs_s.append({"_id": 64, "old": "d", "keep": "x" * 640})
    ops_s = [DeleteFeatureOp("a", ("old",)), AddAttrOp("a", "new", DataType.STRING, "q" * 440)]
    plan_s = build_execution_plan(MigrationConfig.C2, ops_s, sch_s)
    s_status, s_reason, _, _ = _evaluate_plan_persistence_boundaries(
        {"a": docs_s},
        plan_s,
        max_bson_size=1024,
        pipeline_intermediate_warn_bytes=10_000,
    )
    assert s_status == "uncertain"
    assert s_reason == "sampled_collection_size_uncertain"

    sp_s = WorkloadSpec.create(
        workload_id="SAMP65",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=8102,
        workload_seed=8102,
        requested_doc_count=65,
        requested_collection_count=1,
        requested_sco_count=2,
        database_name="audit",
    )
    st_s, _, ex_s = _classify_feasibility(
        sp_s,
        sch_s,
        ops_s,
        {"a": docs_s},
        server_limits={"maxBsonObjectSize": 1024, "maxMessageSizeBytes": 48_000_000, "maxWriteBatchSize": 100_000, "pipelineStageLimit": 1000},
    )
    assert st_s == "uncertain_requires_execution"
    assert len(ex_s["uncertain_configs"]) == 7

    # 3. Type-aware manifest verification (bool != int): False != 0, True != 1
    import json

    sp_m = WorkloadSpec.create(
        workload_id="MAN_TYPE",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=8103,
        workload_seed=8103,
        requested_doc_count=0,
        requested_collection_count=1,
        requested_sco_count=1,
        boundary_mode="empty_collection",
    )
    gw_m = generate_benchmark_workload(sp_m)
    bp_m, mp_m = save_workload_bson_bundle(gw_m, tmp_path / "man_type")
    verify_workload_bundle_consistency(bp_m, mp_m)

    m_bool_zero = json.loads(mp_m.read_text(encoding="utf-8"))
    assert m_bool_zero["spec"]["requested_doc_count"] == 0
    m_bool_zero["spec"]["requested_doc_count"] = False
    p_bz = tmp_path / "man_type" / "bool_zero.manifest.json"
    p_bz.write_text(json.dumps(m_bool_zero), encoding="utf-8")
    with pytest.raises(ValueError, match="type"):
        verify_workload_bundle_consistency(bp_m, p_bz)

    m_bool_one = json.loads(mp_m.read_text(encoding="utf-8"))
    assert m_bool_one["actual_metrics"]["actual_sco_count"] == 1
    m_bool_one["actual_metrics"]["actual_sco_count"] = True
    p_bo = tmp_path / "man_type" / "bool_one.manifest.json"
    p_bo.write_text(json.dumps(m_bool_one), encoding="utf-8")
    with pytest.raises(ValueError, match="type"):
        verify_workload_bundle_consistency(bp_m, p_bo)

    m_int_bool = json.loads(mp_m.read_text(encoding="utf-8"))
    assert m_int_bool["spec"]["include_untouched_collection"] is False
    m_int_bool["spec"]["include_untouched_collection"] = 0
    p_ib = tmp_path / "man_type" / "int_bool.manifest.json"
    p_ib.write_text(json.dumps(m_int_bool), encoding="utf-8")
    with pytest.raises(ValueError, match="type"):
        verify_workload_bundle_consistency(bp_m, p_ib)

    # 4. Exact expected-failure correspondence (PlanIntegrityError & syntax error NEVER excused)
    assert _is_runtime_server_limit_error("OperationFailure", "Unrecognized aggregation stage name: '$unknown'") is False
    assert _is_runtime_server_limit_error("PlanExecutionError", "Pipeline length must be no longer than 1000 stages., full error: {'index': 0, 'code': 7749501}") is True

    inf_spec_map = {"C2": "exceeds_single_update_spec_16mb", "C1": "exceeds_1000_pipeline_stages"}
    c2_plan_integrity = _make_raw_record(
        run_id="W_P_m0_C2",
        workload_id="W_P",
        feasibility_status="partial_config_feasible",
        matched_comparison_eligible=False,
        requested_config="C2",
        actual_config=None,
        status="failed_planning",
        failure_phase="planning",
        error_type=PlanIntegrityError.__name__,
        error_message="audit request provenance mismatch",
        correctness_verified=False,
        indep_ok=None,
        b1_ok=None,
        ver_method="execution_failed",
    )
    c2_cls = classify_raw_observation(c2_plan_integrity, infeasible_configs=inf_spec_map)
    assert c2_cls["unexpected_failure"] is True
    assert c2_cls["outcome_classification"] == "unexpected_failed_planning"

    c1_syntax_err = _make_raw_record(
        run_id="W_P_m0_C1",
        workload_id="W_P",
        feasibility_status="partial_config_feasible",
        matched_comparison_eligible=False,
        requested_config="C1",
        actual_config="C1",
        status="failed_execution",
        failure_phase="execution",
        error_type="OperationFailure",
        error_message="Unrecognized aggregation stage name: '$unknown'",
        correctness_verified=False,
        indep_ok=None,
        b1_ok=None,
        ver_method="execution_failed",
    )
    c1_cls = classify_raw_observation(c1_syntax_err, infeasible_configs=inf_spec_map)
    assert c1_cls["unexpected_failure"] is True

    # Genuine expected stage limit passes cleanly
    c1_stage_lim = replace(
        c1_syntax_err,
        error_type="PlanExecutionError",
        error_message="C1 update_many failed: Pipeline length must be no longer than 1000 stages., full error: {'index': 0, 'code': 7749501}",
    )
    assert classify_raw_observation(c1_stage_lim, infeasible_configs=inf_spec_map)["unexpected_failure"] is False

    # 5. Reconcile fallback non-promotion check
    m_all_unc = {
        "spec": {"workload_id": "W_FB"},
        "actual_metrics": {
            "feasibility_status": "uncertain_requires_execution",
            "matched_comparison_eligible": False,
            "feasible_configs": [],
            "infeasible_configs": {},
            "uncertain_configs": {c: "near_16mb" for c in ("B1", "B2", "C1", "C2", "C3", "C4", "P1")},
        },
    }
    fb_rows = [
        _make_raw_record(workload_id="W_FB", requested_config=c, actual_config=c)
        for c in ("B1", "B2", "C1", "C2", "C3", "P1")
    ] + [
        replace(
            _make_raw_record(workload_id="W_FB", requested_config="C4", actual_config="C2"),
            fallback_used=True,
            fallback_reason="genuine_post_reorder_rejection",
        )
    ]
    rec_fb = reconcile_workload_feasibility(m_all_unc, fb_rows)
    assert rec_fb["observed_matched_comparison_eligible"] is False

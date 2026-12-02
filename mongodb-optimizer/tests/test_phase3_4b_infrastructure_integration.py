"""Phase 3.4B live MongoDB integration tests: wire splitting, error telemetry, runner & cleanup."""

from __future__ import annotations

from contextlib import ExitStack
import csv
import json
from pathlib import Path
from typing import Any
from unittest.mock import patch
import uuid

from bson import Int64
from pymongo import MongoClient
import pytest

from benchmarks.runner import (
    ACTIVE_SEVEN_CONFIGS,
    BenchmarkRunConfig,
    BenchmarkRunner,
)
from benchmarks.telemetry import (
    ScopedMigrationTelemetryListener,
    collect_plan_explain_diagnostics,
    combine_migration_metrics,
)
from benchmarks.workload_generator import (
    WorkloadFamily,
    WorkloadSpec,
    build_k2_control_spec,
    build_smoke_boundary_specs,
    generate_benchmark_workload,
    load_workload_bson_bundle,
)
from src import (
    AddAttrOp,
    CastAttrOp,
    DataType,
    DeleteFeatureOp,
    LogicalSchema,
    LogicalSchemaValidator,
    MigrationConfig,
    P1Representation,
    assert_complete_migration_states,
    execute_accepted_plan_measured,
    measure_plan_build,
    read_collection_documents,
    run_measured_migration,
)
from src import dependency as dep_mod
from src import execution_plans as ep
from src import fusion_feasibility as fu_mod
from src import generator as gen_mod
from src import grouping as grp_mod
from src import policy_check as pol_mod
from src import scheduler as sch_mod
from src import stage_consolidation as sc_mod
from src import types as types_mod

MONGO_URI = "mongodb://127.0.0.1:27017"
TEST_DB_NAME = "sco_research_dev"


def test_f2_live_batch_splitting_write_errors_partial_bulk_preflight_zero_writes_and_explain() -> None:
    tag = uuid.uuid4().hex[:8]
    listener = ScopedMigrationTelemetryListener()
    client: MongoClient[dict[str, Any]] = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000,
        event_listeners=[listener],
    )
    created: list[str] = []
    try:
        client.admin.command("ping")
        db = client[TEST_DB_NAME]

        # 1. Live PyMongo automatic batch splitting (>48 MB via contiguous B2 ADD/DELETE pairs)
        split_coll = f"p34b_test_{tag}_split"
        created.append(split_coll)
        init_doc = [{"_id": 1, "keep": "ok"}]
        db[split_coll].insert_many([dict(d) for d in init_doc])
        split_schema = LogicalSchema.from_dict(TEST_DB_NAME, {split_coll: {"keep": DataType.STRING}})
        big_val = "X" * (9 * 1024 * 1024)  # 9 MB (<16 MB per doc), 6 adds+6 deletes > 48 MB wire msg
        split_ops = []
        for i in range(6):
            split_ops.append(AddAttrOp(split_coll, f"pad_{i}", DataType.STRING, big_val))
            split_ops.append(DeleteFeatureOp(split_coll, f"pad_{i}"))

        built_split = measure_plan_build(MigrationConfig.B2, split_ops, split_schema)
        assert built_split.accounting.planned_client_call_count == 1
        assert built_split.accounting.planned_update_entry_count == 12

        with listener.capture_window(target_db=TEST_DB_NAME, scoped_collections=(split_coll,)) as slot:
            res_split = execute_accepted_plan_measured(db, built_split)
        wire_split = slot[0]
        assert res_split.applied is True
        assert res_split.actual_client_api_call_count == 1
        assert wire_split.wire_update_command_attempts >= 2
        assert wire_split.wire_update_command_succeeded == wire_split.wire_update_command_attempts
        assert wire_split.wire_update_command_clean_write_success == wire_split.wire_update_command_attempts
        assert wire_split.wire_update_command_failed == 0
        assert wire_split.actual_wire_update_entry_count == 12
        assert wire_split.wire_entries_clean_succeeded == 12
        assert read_collection_documents(db, split_coll) == [{"_id": 1, "keep": "ok"}]

        # 2. Live ok:1 reply carrying writeErrors (single update_many $convert error code 241)
        we_coll = f"p34b_test_{tag}_we"
        created.append(we_coll)
        db[we_coll].insert_many([{"_id": 1, "num_s": "not_int"}])
        we_schema = LogicalSchema.from_dict(TEST_DB_NAME, {we_coll: {"num_s": DataType.STRING}})
        with listener.capture_window(target_db=TEST_DB_NAME, scoped_collections=(we_coll,)) as slot_we:
            res_we = run_measured_migration(
                db,
                MigrationConfig.P1,
                [CastAttrOp(we_coll, ("num_s",), DataType.INT)],
                we_schema,
                p1_representation=P1Representation.PREFIX_READY,
                raise_on_error=False,
            )
        wire_we = slot_we[0]
        assert res_we.status == "failed_execution"
        assert res_we.docs_matched is None
        assert res_we.docs_modified is None
        assert wire_we.wire_update_command_attempts == 1
        assert wire_we.wire_update_command_succeeded == 1  # ok: 1 server command reply
        assert wire_we.wire_update_command_clean_write_success == 0
        assert wire_we.wire_update_write_error_commands == 1
        assert wire_we.wire_update_write_error_count == 1
        assert wire_we.wire_write_error_codes == (241,)
        assert wire_we.wire_entries_write_error == 1

        # 3. Live ordered=True partial bulk failure leaving trailing transmitted entry unattempted
        ord_coll = f"p34b_test_{tag}_ord"
        created.append(ord_coll)
        db[ord_coll].insert_many([{"_id": 1, "a": "10", "b": "bad", "c": "20"}])
        ord_schema = LogicalSchema.from_dict(
            TEST_DB_NAME,
            {ord_coll: {"a": DataType.STRING, "b": DataType.STRING, "c": DataType.STRING}},
        )
        ord_ops = [
            CastAttrOp(ord_coll, ("a",), DataType.INT),
            CastAttrOp(ord_coll, ("b",), DataType.INT),
            CastAttrOp(ord_coll, ("c",), DataType.INT),
        ]
        built_ord = measure_plan_build(MigrationConfig.B2, ord_ops, ord_schema)
        with listener.capture_window(target_db=TEST_DB_NAME, scoped_collections=(ord_coll,)) as slot_ord:
            res_ord = execute_accepted_plan_measured(db, built_ord, raise_on_error=False)
        wire_ord = slot_ord[0]
        comb_ord = combine_migration_metrics(res_ord, wire_ord)
        assert res_ord.status == "failed_execution"
        assert res_ord.docs_matched is None and res_ord.docs_modified is None
        assert res_ord.partial_docs_matched == 1 and res_ord.partial_docs_modified == 1
        assert res_ord.partial_write_error_count == 1 and res_ord.partial_write_error_codes == (241,)
        assert wire_ord.wire_update_command_attempts == 1
        assert wire_ord.wire_update_command_succeeded == 1
        assert wire_ord.wire_update_command_clean_write_success == 0
        assert wire_ord.actual_wire_update_entry_count == 3
        assert wire_ord.wire_entries_attempted_before_write_error == 1
        assert wire_ord.wire_entries_write_error == 1
        assert wire_ord.wire_entries_ordered_unattempted == 1
        assert comb_ord.partial_docs_matched == 1

        # 4. Empty collection preflight failure -> 0 wire update command attempts (listCollections/count excluded)
        empty_coll = f"p34b_test_{tag}_empty"
        created.append(empty_coll)
        db.create_collection(empty_coll)
        empty_schema = LogicalSchema.from_dict(TEST_DB_NAME, {empty_coll: {"x": DataType.STRING}})
        with listener.capture_window(target_db=TEST_DB_NAME, scoped_collections=(empty_coll,)) as slot_emp:
            res_emp = run_measured_migration(
                db,
                MigrationConfig.C4,
                [AddAttrOp(empty_coll, "y", DataType.INT, 1)],
                empty_schema,
                raise_on_error=False,
            )
        wire_emp = slot_emp[0]
        assert res_emp.status == "failed_preflight"
        assert res_emp.actual_client_api_call_count == 0
        assert wire_emp.wire_update_command_attempts == 0
        assert wire_emp.excluded_command_count >= 1

        # 5. Offline explain diagnostics on B2 multi-entry and P1 pipeline without affecting timing/listener
        exp_coll = f"p34b_test_{tag}_exp"
        created.append(exp_coll)
        db[exp_coll].insert_many([{"_id": 1, "s": "7"}, {"_id": 2, "s": "8"}])
        exp_schema = LogicalSchema.from_dict(TEST_DB_NAME, {exp_coll: {"s": DataType.STRING}})
        exp_ops = [AddAttrOp(exp_coll, "tag", DataType.INT, 1), CastAttrOp(exp_coll, ("s",), DataType.INT)]
        b2_built = measure_plan_build(MigrationConfig.B2, exp_ops, exp_schema)
        p1_built = measure_plan_build(MigrationConfig.P1, exp_ops, exp_schema, p1_representation=P1Representation.PREFIX_READY)
        diag_b2 = collect_plan_explain_diagnostics(db, b2_built.plan)
        diag_p1 = collect_plan_explain_diagnostics(db, p1_built.plan)
        assert diag_b2.explain_available is True
        assert diag_b2.multi_entry_note is not None and "size=1" in diag_b2.multi_entry_note
        assert diag_p1.explain_available is True
        assert "UPDATE" in diag_p1.explain_execution_stages
        assert diag_p1.explain_total_docs_examined == 2
        assert diag_p1.explain_n_would_modify == 2
    finally:
        for cname in created:
            db[cname].drop()
        client.close()


def test_f3_f4_live_benchmark_runner_seven_configs_p1_isolation_artifacts_and_cleanup(
    tmp_path: Path,
) -> None:
    specs = (
        WorkloadSpec.create(
            workload_id="IT_IND",
            family=WorkloadFamily.INDEPENDENT,
            dataset_seed=7101,
            workload_seed=7201,
            requested_doc_count=5,
            requested_collection_count=2,
            requested_sco_count=6,
            include_untouched_collection=True,
        ),
        build_k2_control_spec(workload_id="IT_K2", dataset_seed=7102, doc_count=5),
    )
    boundaries = (build_smoke_boundary_specs()[0],)  # empty_collection preflight control

    out_dir = tmp_path / "p34b_it_run"
    exp_id = f"it34b_{uuid.uuid4().hex[:6]}"
    run_cfg = BenchmarkRunConfig(
        experiment_id=exp_id,
        mongo_uri=MONGO_URI,
        database_name=TEST_DB_NAME,
        configs=ACTIVE_SEVEN_CONFIGS,
        p1_execution_representation=P1Representation.PREFIX_READY,
        measure_both_p1_representations=True,
        warmup_repetitions=1,
        measured_repetitions=1,
        ordering_mode="balanced_seeded",
        ordering_seed=91,
        collect_explain_diagnostics=True,
        include_fault_injected_fallback_control=True,
        save_workload_bson_bundles=True,
        output_dir=str(out_dir),
    )

    # Guard against execution-time replanning inside every live dispatch across the full runner.
    orig_dispatch_fn = ep.execute_accepted_plan_measured
    replan_guard_checks = 0

    def _guarded_dispatch(*args: Any, **kwargs: Any) -> Any:
        nonlocal replan_guard_checks
        with ExitStack() as stack:
            for mod_or_cls, attr in (
                (LogicalSchemaValidator, "validate_and_snapshot_sequence"),
                (LogicalSchemaValidator, "validate_and_apply_sequence"),
                (types_mod, "resolve_add_default"),
                (grp_mod, "stable_group_by_collection"),
                (sch_mod, "schedule_c4_rolling_barrier"),
                (sch_mod, "schedule_operations"),
                (sch_mod, "schedule_operations_prefix_ready"),
                (dep_mod, "build_dependency_graph"),
                (pol_mod, "verify_candidate_policy_independently"),
                (gen_mod, "generate_mongodb_operation"),
                (fu_mod, "build_fused_pipeline"),
                (sc_mod, "consolidate_pipeline_stages"),
                (ep, "_derive_calls_and_accounting"),
                (ep, "build_execution_plan"),
            ):
                stack.enter_context(
                    patch.object(
                        mod_or_cls,
                        attr,
                        side_effect=AssertionError(f"Execution-time replanning forbidden: {attr}"),
                    )
                )
            replan_guard_checks += 1
            return orig_dispatch_fn(*args, **kwargs)

    with (
        patch("benchmarks.runner.execute_accepted_plan_measured", side_effect=_guarded_dispatch),
        patch.object(ep, "_verify_target_collections_non_empty", wraps=ep._verify_target_collections_non_empty) as spy_preflight,
    ):
        result = BenchmarkRunner(run_cfg).run(specs, boundary_specs=boundaries)

    # 2 workloads * 7 configs * (1 warmup + 1 measured) = 28 raw rows
    assert len(result.raw_observations) == 28
    warmups = [r for r in result.raw_observations if r.is_warmup]
    measured = [r for r in result.raw_observations if not r.is_warmup]
    assert len(warmups) == 14
    assert len(measured) == 14
    assert all(r.status == "succeeded" for r in result.raw_observations)
    assert all(r.initial_reset_verified for r in result.raw_observations)
    assert all(r.correctness_verified for r in result.raw_observations)
    assert all(r.write_concern_acknowledged is True for r in result.raw_observations)
    assert all(r.wire_update_command_attempts >= 1 for r in result.raw_observations)
    assert all(r.wire_update_command_clean_write_success == r.wire_update_command_attempts for r in result.raw_observations)
    assert all(
        r.end_to_end_time_ms == pytest.approx(
            (r.planning_time_ms or 0.0) + (r.preflight_read_time_ms or 0.0) + (r.execution_time_ms or 0.0),
            abs=1e-4,
        )
        for r in result.raw_observations
    )

    # Verify fresh preflight ran once per executed run: 28 raw + 2 empty boundary + 1 fault control = 31 calls.
    assert replan_guard_checks == 31
    assert spy_preflight.call_count == 31

    # Verify P1 planner-only comparisons separate explicit_dag vs prefix_ready and never sum both into P1 end_to_end.
    assert len(result.p1_planner_observations) == 4  # 2 workloads * (1 warmup + 1 measured)
    assert all(p.representations_equivalent for p in result.p1_planner_observations)
    assert all(p.prefix_ready_dag_node_count == 0 and p.prefix_ready_dag_edge_count == 0 for p in result.p1_planner_observations)
    assert all(p.explicit_dag_node_count == p.actual_sco_count for p in result.p1_planner_observations)

    # Verify separate boundary observations (empty preflight + fault-injected fallback control).
    bnd_cats = {b.boundary_category for b in result.boundary_observations}
    assert "empty_collection_preflight" in bnd_cats
    assert "fault_injected_pre_write_fallback" in bnd_cats
    fb_rows = [b for b in result.boundary_observations if b.fault_injected]
    assert len(fb_rows) == 1
    assert fb_rows[0].fallback_used is True and fb_rows[0].actual_config == "C2"

    # Verify all persisted output files + CSV/JSON parity + BSON bundle roundtrip.
    for fname in (
        "environment_metadata.json",
        "workload_manifests.json",
        "raw_observations.json",
        "raw_observations.csv",
        "p1_planner_observations.json",
        "p1_planner_observations.csv",
        "boundary_observations.json",
        "boundary_observations.csv",
        "explain_diagnostics.json",
        "summary_report.json",
    ):
        assert (out_dir / fname).exists(), f"Missing output artifact: {fname}"

    raw_json = json.loads((out_dir / "raw_observations.json").read_text(encoding="utf-8"))
    with (out_dir / "raw_observations.csv").open(encoding="utf-8") as fh:
        csv_rows = list(csv.DictReader(fh))
    assert len(raw_json) == len(csv_rows) == 28
    assert set(csv_rows[0].keys()) == set(raw_json[0].keys())

    loaded_it = load_workload_bson_bundle(out_dir / "datasets" / "IT_IND.bson")
    assert loaded_it.workload_fingerprint == json.loads((out_dir / "datasets" / "IT_IND.manifest.json").read_text(encoding="utf-8"))["fingerprints"]["workload_fingerprint"]

    # Confirm clean database state preservation.
    assert result.pre_existing_collections_preserved is True
    assert result.stray_runner_collections == ()
    assert "env_check" in result.post_database_collections

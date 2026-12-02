"""Phase 3.4B unit tests: workload generator reproducibility, wire telemetry & runner integrity."""

from __future__ import annotations

from dataclasses import dataclass
import math
from pathlib import Path
from typing import Any
from unittest.mock import patch

from bson import Binary, Decimal128, Int64, ObjectId
import pytest

from benchmarks.runner import (
    ACTIVE_SEVEN_CONFIGS,
    BenchmarkRunConfig,
    _configuration_schedule_order,
)
from benchmarks.telemetry import (
    ScopedMigrationTelemetryListener,
    WireTelemetrySnapshot,
)
from benchmarks.workload_generator import (
    ALL_WORKLOAD_FAMILIES,
    WorkloadFamily,
    WorkloadSpec,
    build_k1_control_spec,
    build_k2_control_spec,
    build_smoke_boundary_specs,
    build_smoke_workload_specs,
    compute_dependency_density,
    generate_benchmark_workload,
    load_workload_bson_bundle,
    save_workload_bson_bundle,
)
from src import (
    AddAttrOp,
    CastAttrOp,
    DataType,
    DeleteFeatureOp,
    LogicalSchema,
    MigrationConfig,
    P1Representation,
    PlanIntegrityError,
    RenameFeatureOp,
    execute_accepted_plan_measured,
    measure_plan_build,
)
from src import dependency as dep_mod
from src import execution_plans as ep
from src import scheduler as sch_mod


@dataclass
class _FakeStartedEvent:
    command_name: str
    database_name: str
    connection_id: Any
    server_connection_id: int | None
    request_id: int
    operation_id: int | None
    command: dict[str, Any]


@dataclass
class _FakeSucceededEvent:
    command_name: str
    database_name: str
    connection_id: Any
    server_connection_id: int | None
    request_id: int
    operation_id: int | None
    reply: dict[str, Any]
    duration_micros: int = 100


@dataclass
class _FakeFailedEvent:
    command_name: str
    database_name: str
    connection_id: Any
    server_connection_id: int | None
    request_id: int
    operation_id: int | None
    failure: dict[str, Any]
    duration_micros: int = 100


def test_f1_workload_generator_reproducibility_all_families_density_and_bson_roundtrip(
    tmp_path: Path,
) -> None:
    # All methodology families + K1/K2 produce deterministic valid workloads with exact metadata.
    for idx, fam in enumerate(ALL_WORKLOAD_FAMILIES):
        spec = (
            build_k1_control_spec(workload_id=f"U_{fam.name}")
            if fam == WorkloadFamily.K1_CONTROL
            else (
                build_k2_control_spec(workload_id=f"U_{fam.name}")
                if fam == WorkloadFamily.K2_CONTROL
                else WorkloadSpec.create(
                    workload_id=f"U_{fam.name}",
                    family=fam,
                    dataset_seed=4000 + idx,
                    workload_seed=5000 + idx,
                    doc_count_mode="per_collection" if idx % 2 == 0 else "total",
                    requested_doc_count=6 if idx % 2 == 0 else 15,
                    requested_collection_count=1 if fam == WorkloadFamily.K1_CONTROL else (3 if idx % 2 else 2),
                    requested_sco_count=6 if fam == WorkloadFamily.SMALL_OVERHEAD else 10,
                    requested_multi_attr_width=2,
                    include_untouched_collection=(idx % 3 == 0),
                )
            )
        )
        w1 = generate_benchmark_workload(spec)
        w2 = generate_benchmark_workload(spec)

        assert w1.workload_fingerprint == w2.workload_fingerprint
        assert w1.dataset_fingerprint == w2.dataset_fingerprint
        assert w1.script_fingerprint == w2.script_fingerprint
        assert w1.actual_metrics.feasibility_status == "feasible"
        assert sum(w1.actual_metrics.actual_op_family_counts.values()) == w1.actual_metrics.actual_sco_count

        # Verify full conflict DAG edge density matches explicit documented formula cleanly.
        n, e, g_den, g_dens, i_den, i_dens = compute_dependency_density(
            w1.copy_logical_schema(), w1.operations
        )
        assert w1.actual_metrics.actual_dag_node_count == n
        assert w1.actual_metrics.actual_dag_edge_count == e
        assert w1.actual_metrics.actual_dependency_denominator == g_den
        assert w1.actual_metrics.actual_dependency_density == g_dens
        assert w1.actual_metrics.intra_collection_dependency_denominator == i_den
        assert w1.actual_metrics.intra_collection_dependency_density == i_dens
        if n > 1:
            assert g_dens == pytest.approx(round(2.0 * e / (n * (n - 1)), 6))

        # Verify detached return copies never mutate internal generator buffers.
        docs_copy = w1.copy_initial_docs_by_coll()
        first_coll = next(iter(docs_copy))
        docs_copy[first_coll][0]["_id"] = "MUTATED_CALLER"
        assert w1.copy_initial_docs_by_coll()[first_coll][0]["_id"] != "MUTATED_CALLER"

        # Save + load BSON bundle preserving Int64, -0.0 sign bit, Decimal128, ordered maps.
        bson_path, manifest_path = save_workload_bson_bundle(w1, tmp_path / fam.name)
        assert bson_path.exists() and manifest_path.exists()
        loaded = load_workload_bson_bundle(bson_path)
        assert loaded.workload_fingerprint == w1.workload_fingerprint
        assert loaded.dataset_fingerprint == w1.dataset_fingerprint
        assert loaded.script_fingerprint == w1.script_fingerprint

        docs_orig = w1.copy_initial_docs_by_coll()
        docs_loaded = loaded.copy_initial_docs_by_coll()
        target_c = "coll_0"
        d0_orig = docs_orig[target_c][0]
        d0_load = docs_loaded[target_c][0]
        assert type(d0_load["payload_0"]["i64"]) is Int64
        assert math.copysign(1.0, d0_load["payload_0"]["nz"]) < 0.0
        assert type(d0_load["payload_1"]) is Decimal128
        assert list(d0_load["payload_0"].keys()) == list(d0_orig["payload_0"].keys())

    # Orthogonal dataset_seed vs workload_seed checks:
    base_spec = WorkloadSpec.create(
        workload_id="ORTHO",
        family=WorkloadFamily.MIXED_DEPENDENCIES,
        dataset_seed=111,
        workload_seed=222,
        requested_doc_count=8,
        requested_collection_count=2,
        requested_sco_count=8,
    )
    diff_ds_spec = WorkloadSpec.create(
        workload_id="ORTHO",
        family=WorkloadFamily.MIXED_DEPENDENCIES,
        dataset_seed=999,
        workload_seed=222,
        requested_doc_count=8,
        requested_collection_count=2,
        requested_sco_count=8,
    )
    diff_wk_spec = WorkloadSpec.create(
        workload_id="ORTHO",
        family=WorkloadFamily.MIXED_DEPENDENCIES,
        dataset_seed=111,
        workload_seed=888,
        requested_doc_count=8,
        requested_collection_count=2,
        requested_sco_count=8,
    )
    w_base = generate_benchmark_workload(base_spec)
    w_ds = generate_benchmark_workload(diff_ds_spec)
    w_wk = generate_benchmark_workload(diff_wk_spec)
    assert w_base.script_fingerprint == w_ds.script_fingerprint
    assert w_base.dataset_fingerprint != w_ds.dataset_fingerprint
    assert w_base.dataset_fingerprint == w_wk.dataset_fingerprint
    assert w_base.script_fingerprint != w_wk.script_fingerprint

    # Boundary & limit specs classify cleanly without silent mutation or discarding.
    inv_spec = WorkloadSpec.create(
        workload_id="BND_INV_OP",
        family=WorkloadFamily.SMALL_OVERHEAD,
        dataset_seed=34904,
        workload_seed=34904,
        requested_doc_count=4,
        requested_collection_count=1,
        requested_sco_count=1,
        boundary_mode="invalid_schema_op",
    )
    bnd_workloads = {
        b.spec.workload_id: b
        for b in (generate_benchmark_workload(s) for s in (*build_smoke_boundary_specs(), inv_spec))
    }
    assert bnd_workloads["BND_EMPTY_PREFLIGHT"].actual_metrics.feasibility_status == "empty_collection_preflight"
    assert bnd_workloads["BND_RUNTIME_CAST"].actual_metrics.feasibility_status == "expected_runtime_failure"
    assert bnd_workloads["BND_EXCEEDS_STAGES"].actual_metrics.feasibility_status == "partial_config_feasible"
    assert bnd_workloads["BND_EXCEEDS_STAGES"].actual_metrics.feasible_configs == ("B1", "B2")
    assert bnd_workloads["BND_EXCEEDS_STAGES"].actual_metrics.matched_comparison_eligible is False
    assert bnd_workloads["BND_INV_OP"].actual_metrics.feasibility_status == "expected_invalid_input"


def test_f2_wire_telemetry_listener_synthetic_events_partitioning_and_isolation() -> None:
    listener = ScopedMigrationTelemetryListener()
    conn = ("127.0.0.1", 27017)

    # Inactive outside capture window -> ignored cleanly
    listener.started(_FakeStartedEvent("update", "sco_research_dev", conn, 1, 99, 1, {"update": "t1", "updates": [{}], "ordered": True}))  # type: ignore[arg-type]

    # Case 1: Mixed excluded cmds + split multi-wire batches + ok:1 clean success + ok:1 writeErrors (ordered unattempted) + writeConcernErrors + failed + incomplete
    with listener.capture_window(target_db="sco_research_dev", scoped_collections=("t1", "t2")) as slot:
        # Excluded commands: wrong db, wrong command, setup insert, wrong collection
        listener.started(_FakeStartedEvent("update", "other_db", conn, 1, 1, 1, {"update": "t1", "updates": [{}]}))  # type: ignore[arg-type]
        listener.started(_FakeStartedEvent("listCollections", "sco_research_dev", conn, 1, 2, 1, {"listCollections": 1}))  # type: ignore[arg-type]
        listener.started(_FakeStartedEvent("insert", "sco_research_dev", conn, 1, 3, 1, {"insert": "t1", "documents": []}))  # type: ignore[arg-type]
        listener.started(_FakeStartedEvent("update", "sco_research_dev", conn, 1, 4, 1, {"update": "unrelated_coll", "updates": [{}]}))  # type: ignore[arg-type]
        listener.started(_FakeStartedEvent("explain", "sco_research_dev", conn, 1, 5, 1, {"explain": {}}))  # type: ignore[arg-type]

        # Batch 101: clean single update (1 entry)
        listener.started(_FakeStartedEvent("update", "sco_research_dev", conn, 7, 101, 500, {"update": "t1", "updates": [{}], "ordered": True}))  # type: ignore[arg-type]
        listener.succeeded(_FakeSucceededEvent("update", "sco_research_dev", conn, 7, 101, 500, {"ok": 1.0, "n": 4, "nModified": 4}))  # type: ignore[arg-type]

        # Batch 102 & 103: same bulk operation_id=600 split into 2 wire commands (3 + 2 = 5 entries)
        listener.started(_FakeStartedEvent("update", "sco_research_dev", conn, 7, 102, 600, {"update": "t2", "updates": [{}, {}, {}], "ordered": True}))  # type: ignore[arg-type]
        listener.succeeded(_FakeSucceededEvent("update", "sco_research_dev", conn, 7, 102, 600, {"ok": 1.0, "n": 6, "nModified": 6}))  # type: ignore[arg-type]
        listener.started(_FakeStartedEvent("update", "sco_research_dev", conn, 7, 103, 600, {"update": "t2", "updates": [{}, {}], "ordered": True}))  # type: ignore[arg-type]
        listener.succeeded(
            _FakeSucceededEvent(
                "update",
                "sco_research_dev",
                conn,
                7,
                103,
                600,
                {
                    "ok": 1.0,
                    "n": 0,
                    "nModified": 0,
                    "writeErrors": [{"index": 0, "code": 241, "errmsg": "bad cast"}],
                },
            )  # type: ignore[arg-type]
        )

        # Batch 104: ordered=True 5-entry command with error at index 2 -> 2 before, 1 error, 2 unattempted
        listener.started(_FakeStartedEvent("update", "sco_research_dev", conn, 7, 104, 700, {"update": "t1", "updates": [{} for _ in range(5)], "ordered": True}))  # type: ignore[arg-type]
        listener.succeeded(
            _FakeSucceededEvent(
                "update",
                "sco_research_dev",
                conn,
                7,
                104,
                700,
                {
                    "ok": 1.0,
                    "n": 8,
                    "nModified": 8,
                    "writeErrors": [{"index": 2, "code": 121, "errmsg": "validator"}],
                    "writeConcernErrors": [{"code": 64, "errmsg": "waiting for replication"}],
                },
            )  # type: ignore[arg-type]
        )

        # Batch 105: writeConcernErrors only on ok:1 (2 entries)
        listener.started(_FakeStartedEvent("update", "sco_research_dev", conn, 7, 105, 800, {"update": "t2", "updates": [{}, {}], "ordered": False}))  # type: ignore[arg-type]
        listener.succeeded(
            _FakeSucceededEvent(
                "update",
                "sco_research_dev",
                conn,
                7,
                105,
                800,
                {"ok": 1.0, "n": 2, "nModified": 2, "writeConcernErrors": [{"code": 64, "errmsg": "wtimeout"}]},
            )  # type: ignore[arg-type]
        )

        # Batch 106: CommandFailedEvent (4 entries)
        listener.started(_FakeStartedEvent("update", "sco_research_dev", conn, 7, 106, 900, {"update": "t1", "updates": [{}, {}, {}, {}], "ordered": True}))  # type: ignore[arg-type]
        listener.failed(_FakeFailedEvent("update", "sco_research_dev", conn, 7, 106, 900, {"ok": 0.0, "code": 40324}))  # type: ignore[arg-type]

        # Batch 107: Orphan incomplete started command (3 entries)
        listener.started(_FakeStartedEvent("update", "sco_research_dev", conn, 7, 107, 950, {"update": "t1", "updates": [{}, {}, {}], "ordered": True}))  # type: ignore[arg-type]

        # Spurious terminal event never started -> ignored without double counting
        listener.succeeded(_FakeSucceededEvent("update", "sco_research_dev", conn, 7, 999, 999, {"ok": 1.0}))  # type: ignore[arg-type]

    snap: WireTelemetrySnapshot = slot[0]
    assert snap.excluded_command_count == 5
    assert snap.uncorrelated_terminal_events == 1
    assert snap.wire_update_command_attempts == 7
    assert snap.wire_update_command_succeeded == 5  # ok: 1 replies (101..105)
    assert snap.wire_update_command_clean_write_success == 2  # 101 & 102 only
    assert snap.wire_update_command_with_errors == 3  # 103, 104, 105
    assert snap.wire_update_write_error_commands == 2  # 103, 104
    assert snap.wire_update_write_concern_error_commands == 2  # 104, 105
    assert snap.wire_update_write_error_count == 2
    assert snap.wire_update_write_concern_error_count == 2
    assert snap.wire_update_command_failed == 1  # 106
    assert snap.wire_update_command_incomplete == 1  # 107
    assert snap.actual_wire_update_entry_count == 1 + 3 + 2 + 5 + 2 + 4 + 3  # 20
    assert snap.wire_entries_clean_succeeded == 4  # 1 + 3
    assert snap.wire_entries_attempted_before_write_error == 2  # idx 0..1 on 104
    assert snap.wire_entries_write_error == 2  # 1 on 103 + 1 on 104
    assert snap.wire_entries_ordered_unattempted == 3  # 1 trailing on 103 + 2 trailing on 104
    assert snap.wire_entries_with_write_concern_error == 2  # 105
    assert snap.wire_entries_command_failed == 4  # 106
    assert snap.wire_entries_unknown_outcome == 3  # 107
    assert snap.wire_reply_docs_matched == 20
    assert snap.wire_reply_docs_modified == 20
    assert snap.wire_write_error_codes == (121, 241)
    assert snap.wire_write_concern_error_codes == (64,)
    assert snap.wire_command_failure_codes == (40324,)

    # Next capture window starts completely reset (zero cross-run contamination)
    with listener.capture_window(target_db="sco_research_dev", scoped_collections=("t1",)) as slot2:
        pass
    snap2 = slot2[0]
    assert snap2.wire_update_command_attempts == 0
    assert snap2.actual_wire_update_entry_count == 0
    assert snap2.excluded_command_count == 0


def test_f3_f4_runner_config_ordering_and_p1_dag_trust_guards() -> None:
    cfg = BenchmarkRunConfig(warmup_repetitions=1, measured_repetitions=3, ordering_seed=77)
    assert cfg.configs == ACTIVE_SEVEN_CONFIGS
    assert len(cfg.configs) == 7

    # Ordering reproducibility + balanced shift across repetitions
    ord0 = _configuration_schedule_order(
        cfg.configs, ordering_mode="balanced_seeded", ordering_seed=77, workload_index=0, is_warmup=False, rep_index=0
    )
    ord0_repeat = _configuration_schedule_order(
        cfg.configs, ordering_mode="balanced_seeded", ordering_seed=77, workload_index=0, is_warmup=False, rep_index=0
    )
    ord1 = _configuration_schedule_order(
        cfg.configs, ordering_mode="balanced_seeded", ordering_seed=77, workload_index=0, is_warmup=False, rep_index=1
    )
    assert ord0 == ord0_repeat
    assert ord0 != ord1
    assert set(ord0) == set(ACTIVE_SEVEN_CONFIGS)

    # Generate small smoke workload and verify DAG & trust invariants hold for generated scripts
    smoke_specs = build_smoke_workload_specs()
    w = generate_benchmark_workload(smoke_specs[0])
    schema = w.copy_logical_schema()
    ops = w.copy_operations()

    # Graph-free on B1..C4 & prefix_ready P1; single DAG on explicit_dag P1.
    with patch.object(dep_mod, "build_dependency_graph", side_effect=AssertionError("No DAG")):
        with patch.object(sch_mod, "build_dependency_graph", side_effect=AssertionError("No DAG")):
            for c in (MigrationConfig.B1, MigrationConfig.B2, MigrationConfig.C1, MigrationConfig.C2, MigrationConfig.C3, MigrationConfig.C4):
                b = measure_plan_build(c, ops, schema)
                assert b.accounting.dag_node_count == 0
                assert b.accounting.dag_edge_count == 0
            b_pref = measure_plan_build(MigrationConfig.P1, ops, schema, p1_representation=P1Representation.PREFIX_READY)
            assert b_pref.accounting.dag_node_count == 0
            assert b_pref.accounting.dag_edge_count == 0

    b_dag = measure_plan_build(MigrationConfig.P1, ops, schema, p1_representation=P1Representation.EXPLICIT_DAG)
    assert b_dag.accounting.dag_node_count == len(ops)

    # Wrong request/DB still rejected cleanly before writes
    fake_wrong_db = type("FakeDB", (), {"name": "wrong_db"})()
    with pytest.raises(PlanIntegrityError):
        execute_accepted_plan_measured(fake_wrong_db, b_dag)  # type: ignore[arg-type]

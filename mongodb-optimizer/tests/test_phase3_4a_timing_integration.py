"""Phase 3.4A live MongoDB integration tests: Task F no-replanning, preflight, trust, timing & P1 isolation."""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import replace
from typing import Any, Callable, Iterator
from unittest.mock import patch
import uuid

import pytest
from bson import Int64, ObjectId
from pymongo import MongoClient, monitoring
from pymongo.database import Database

from src import (
    FALLBACK_REASON_PREFIX,
    AddAttrOp,
    CastAttrOp,
    DataType,
    DeleteFeatureOp,
    ExecutionPlanExecutor,
    LogicalSchema,
    LogicalSchemaValidator,
    MigrationConfig,
    P1Representation,
    PlanExecutionError,
    PlanIntegrityError,
    RenameFeatureOp,
    SchemaChangeOperation,
    SchemaValidationError,
    assert_complete_migration_states,
    assert_p1_representations_equivalent,
    execute_accepted_plan_measured,
    execute_execution_plan,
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
from tests.phase3_3_correctness_suite import compute_independent_expected_state

MONGO_URI = "mongodb://127.0.0.1:27017"
TEST_DB_NAME = "sco_research_dev"


class _Phase34aListener(monitoring.CommandListener):
    def __init__(self, target_db: str) -> None:
        self.target_db = target_db
        self.events: list[tuple[str, dict[str, Any]]] = []

    def started(self, event: monitoring.CommandStartedEvent) -> None:
        if event.database_name == self.target_db:
            self.events.append((event.command_name, dict(event.command)))

    def succeeded(self, event: monitoring.CommandSucceededEvent) -> None:
        return None

    def failed(self, event: monitoring.CommandFailedEvent) -> None:
        return None

    def clear(self) -> None:
        self.events.clear()

    def write_commands(self) -> list[dict[str, Any]]:
        return [
            cmd
            for name, cmd in self.events
            if name in ("update", "insert", "delete", "bulkWrite", "findAndModify")
        ]


@pytest.fixture()
def mongo_trace() -> Iterator[tuple[Database[Any], _Phase34aListener]]:
    listener = _Phase34aListener(TEST_DB_NAME)
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000, event_listeners=[listener])
    try:
        client.admin.command("ping")
        yield client[TEST_DB_NAME], listener
    finally:
        client.close()


@pytest.fixture()
def isolated_sandbox(
    mongo_trace: tuple[Database[Any], _Phase34aListener],
) -> Iterator[Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]]]:
    db, _ = mongo_trace
    created: list[str] = []

    def _create(datasets: dict[str, list[dict[str, Any]]]) -> dict[str, str]:
        tag = uuid.uuid4().hex[:8]
        cmap: dict[str, str] = {}
        for lc, docs in datasets.items():
            phys = f"p34a_{tag}_{lc}"
            created.append(phys)
            cmap[lc] = phys
            if docs:
                db[phys].insert_many([dict(d) for d in docs])
            else:
                db.create_collection(phys)
        return cmap

    try:
        yield _create
    finally:
        for cname in created:
            db.drop_collection(cname)


def _reset_phys(
    db: Database[Any], cmap: dict[str, str], datasets: dict[str, list[dict[str, Any]]]
) -> None:
    for lc, docs in datasets.items():
        phys = cmap[lc]
        db[phys].drop()
        if docs:
            db[phys].insert_many([dict(d) for d in docs])
        else:
            db.create_collection(phys)


def _enter_no_replanning_guards(stack: ExitStack) -> None:
    """Fail immediately if ANY planning, validation, default, grouping, scheduler, DAG, policy, fusion, or derivation runs."""
    targets = (
        (LogicalSchemaValidator, "validate_and_snapshot_sequence"),
        (LogicalSchemaValidator, "validate_and_apply_sequence"),
        (LogicalSchemaValidator, "validate_and_apply"),
        (types_mod, "resolve_add_default"),
        (grp_mod, "stable_group_by_collection"),
        (ep, "stable_group_by_collection"),
        (sch_mod, "schedule_c4_rolling_barrier"),
        (ep, "schedule_c4_rolling_barrier"),
        (sch_mod, "schedule_operations"),
        (ep, "schedule_operations"),
        (sch_mod, "schedule_operations_prefix_ready"),
        (ep, "schedule_operations_prefix_ready"),
        (dep_mod, "build_dependency_graph"),
        (sch_mod, "build_dependency_graph"),
        (ep, "build_dependency_graph"),
        (pol_mod, "verify_candidate_policy_independently"),
        (sch_mod, "verify_candidate_policy_independently"),
        (ep, "verify_candidate_policy_independently"),
        (gen_mod, "generate_mongodb_operation"),
        (ep, "generate_mongodb_operation"),
        (fu_mod, "build_fused_pipeline"),
        (ep, "build_fused_pipeline"),
        (fu_mod, "translate_sco_to_pipeline_stages"),
        (sc_mod, "consolidate_pipeline_stages"),
        (ep, "consolidate_pipeline_stages"),
        (ep, "_derive_calls_and_accounting"),
        (ep, "build_execution_plan"),
    )
    for mod_or_cls, attr in targets:
        stack.enter_context(
            patch.object(mod_or_cls, attr, side_effect=AssertionError(f"Forbidden replanning call: {attr}"))
        )


def test_f2_live_all_seven_configs_execute_accepted_plan_with_zero_replanning(
    mongo_trace: tuple[Database[Any], _Phase34aListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    oid = ObjectId("65000000000000000000340a")
    datasets = {
        "A": [
            {"_id": 1, "a": "10", "d1": 1, "src": "alpha", "keep": {"nz": -0.0, "i64": Int64(2**40)}},
            {"_id": 2, "a": None, "src": None, "keep": {"nz": -0.0, "i64": Int64(2**40)}},
        ],
        "B": [
            {"_id": 1, "u": "5", "drop_b": False, "oid": oid},
        ],
    }
    cmap = isolated_sandbox(datasets)
    ca, cb = cmap["A"], cmap["B"]
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME,
        {
            ca: {"a": DataType.STRING, "d1": DataType.INT, "src": DataType.STRING},
            cb: {"u": DataType.STRING, "drop_b": DataType.BOOL},
        },
    )
    ops: list[SchemaChangeOperation] = [
        AddAttrOp(ca, "meta", DataType.MAP, {"lit": "$a", "nz": -0.0}),
        DeleteFeatureOp(cb, "drop_b"),
        CastAttrOp(ca, ("a",), DataType.INT),
        DeleteFeatureOp(ca, "d1"),
        CastAttrOp(cb, ("u",), DataType.DOUBLE),
        RenameFeatureOp(ca, "src", "dst"),
        AddAttrOp(cb, "tag", DataType.STRING, "$u"),
    ]
    phys_init = {ca: datasets["A"], cb: datasets["B"]}
    indep = compute_independent_expected_state(TEST_DB_NAME, ops, schema, phys_init)

    variants: tuple[tuple[MigrationConfig, P1Representation | None, int], ...] = (
        (MigrationConfig.B1, None, 0),
        (MigrationConfig.B2, None, 0),
        (MigrationConfig.C1, None, 0),
        (MigrationConfig.C2, None, 0),
        (MigrationConfig.C3, None, 0),
        (MigrationConfig.C4, None, 0),
        (MigrationConfig.P1, P1Representation.PREFIX_READY, 0),
        (MigrationConfig.P1, P1Representation.EXPLICIT_DAG, 1),
    )
    b1_docs: dict[str, list[dict[str, Any]]] | None = None
    b1_schema: LogicalSchema | None = None

    for cfg, rep, expected_dags in variants:
        dag_count = 0
        orig_ep_dag = ep.build_dependency_graph
        orig_sch_dag = sch_mod.build_dependency_graph

        def count_dag(fn: Any) -> Any:
            def _wrap(*a: Any, **kw: Any) -> Any:
                nonlocal dag_count
                dag_count += 1
                return fn(*a, **kw)
            return _wrap

        with (
            patch.object(ep, "build_dependency_graph", side_effect=count_dag(orig_ep_dag)),
            patch.object(sch_mod, "build_dependency_graph", side_effect=count_dag(orig_sch_dag)),
        ):
            built = measure_plan_build(cfg, ops, schema, p1_representation=rep)
        assert dag_count == expected_dags

        _reset_phys(db, cmap, datasets)
        trace.clear()
        with ExitStack() as no_replan:
            _enter_no_replanning_guards(no_replan)
            measured = execute_accepted_plan_measured(
                db,
                built,
                expected_initial_schema=schema,
                expected_operations=ops,
                expected_config=cfg,
                expected_p1_representation=rep,
            )

        assert measured.applied is True
        assert measured.status == "succeeded"
        assert measured.failure_phase is None
        assert measured.planning_time_ms is not None and measured.planning_time_ms >= 0.0
        assert measured.preflight_read_time_ms is not None and measured.preflight_read_time_ms >= 0.0
        assert measured.execution_time_ms is not None and measured.execution_time_ms >= 0.0
        assert measured.end_to_end_time_ms == (
            measured.planning_time_ms + measured.preflight_read_time_ms + measured.execution_time_ms
        )
        assert measured.preflight_checked_collections == (ca, cb)
        assert measured.write_concern_acknowledged is True

        actual_docs = {ca: read_collection_documents(db, ca), cb: read_collection_documents(db, cb)}
        assert measured.plan is not None
        assert_complete_migration_states(
            left_docs_by_coll=actual_docs,
            right_docs_by_coll=indep.final_docs_by_coll,
            left_schema=measured.plan.final_schema,
            right_schema=indep.final_schema,
            initial_docs_by_coll=phys_init,
            touched_fields_by_coll=indep.touched_fields_by_coll,
            target_collections=(ca, cb),
        )
        if cfg == MigrationConfig.B1:
            b1_docs = actual_docs
            b1_schema = measured.plan.final_schema
        else:
            assert b1_docs is not None and b1_schema is not None
            assert_complete_migration_states(
                left_docs_by_coll=actual_docs,
                right_docs_by_coll=b1_docs,
                left_schema=measured.plan.final_schema,
                right_schema=b1_schema,
                initial_docs_by_coll=phys_init,
                touched_fields_by_coll=indep.touched_fields_by_coll,
                target_collections=(ca, cb),
            )


def test_f3_f4_f5_f6_live_preflight_order_reset_trust_boundaries_and_fallback_reuse(
    mongo_trace: tuple[Database[Any], _Phase34aListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_trace
    datasets = {
        "C": [{"_id": 1, "x": "10", "d": 1}],
        "U": [{"_id": 2, "u": "5"}],
    }
    cmap = isolated_sandbox(datasets)
    cc, cu = cmap["C"], cmap["U"]
    schema = LogicalSchema.from_dict(
        TEST_DB_NAME, {cc: {"x": DataType.STRING, "d": DataType.INT}, cu: {"u": DataType.STRING}}
    )
    ops: list[SchemaChangeOperation] = [
        AddAttrOp(cc, "n1", DataType.INT, 1),
        CastAttrOp(cu, ("u",), DataType.DOUBLE),
        DeleteFeatureOp(cc, "d"),
        AddAttrOp(cc, "n2", DataType.INT, 2),
    ]

    # F6: Confirm P1 equivalence cleanly outside measured planning; execute once cleanly.
    eq = assert_p1_representations_equivalent(ops, schema)
    assert eq.equivalent is True
    p1_built = measure_plan_build(
        MigrationConfig.P1, ops, schema, p1_representation=P1Representation.PREFIX_READY
    )
    _reset_phys(db, cmap, datasets)
    trace.clear()
    with patch.object(
        ep, "_verify_target_collections_non_empty", wraps=ep._verify_target_collections_non_empty
    ) as spy_pre:
        m1 = ExecutionPlanExecutor(db).execute_plan_measured(p1_built)
        assert spy_pre.call_count == 1
    cmd_names = [name for name, _ in trace.events]
    assert "update" in cmd_names
    first_write_idx = cmd_names.index("update")
    assert "listCollections" in cmd_names[:first_write_idx]
    assert m1.actual_client_api_call_count == len(p1_built.plan.client_calls)
    assert m1.docs_matched == 2

    # F3: Reuse the SAME accepted plan after emptying collection U -> fresh preflight catches it with 0 writes.
    _reset_phys(db, cmap, datasets)
    db[cu].delete_many({})
    trace.clear()
    with patch.object(
        ep, "_verify_target_collections_non_empty", wraps=ep._verify_target_collections_non_empty
    ) as spy_pre2:
        m_pre_fail = execute_accepted_plan_measured(db, p1_built, raise_on_error=False)
        assert spy_pre2.call_count == 1
    assert m_pre_fail.status == "failed_preflight"
    assert m_pre_fail.failure_phase == "preflight"
    assert m_pre_fail.planning_time_ms == p1_built.planning_time_ms
    assert m_pre_fail.preflight_read_time_ms is None
    assert m_pre_fail.execution_time_ms is None
    assert m_pre_fail.end_to_end_time_ms is None
    assert trace.write_commands() == []

    # F3/D: Live unacknowledged MongoClient(w=0) rejected cleanly before writes.
    _reset_phys(db, cmap, datasets)
    client_w0 = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000, w=0)
    try:
        db_w0 = client_w0[TEST_DB_NAME]
        assert db_w0.write_concern.acknowledged is False
        with pytest.raises(PlanIntegrityError, match="Unacknowledged"):
            execute_accepted_plan_measured(db_w0, p1_built)
        res_w0 = execute_accepted_plan_measured(db_w0, p1_built, raise_on_error=False)
        assert res_w0.status == "failed_execution"
        assert res_w0.failure_phase == "execution"
        assert db[cc].find_one({"_id": 1}) == {"_id": 1, "x": "10", "d": 1}
    finally:
        client_w0.close()

    # F4 & F5: Copied/wrong-DB/wrong-request plans rejected cleanly with 0 writes.
    copied = replace(p1_built.plan)
    trace.clear()
    with pytest.raises(PlanIntegrityError, match="unaccepted"):
        execute_execution_plan(db, copied)
    assert trace.write_commands() == []

    other_db_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        wrong_db = other_db_client["sco_other_db_unused"]
        with pytest.raises(PlanIntegrityError, match="database schema identity"):
            execute_accepted_plan_measured(wrong_db, p1_built)
    finally:
        other_db_client.close()

    # F5: Genuine fault-injected C2 fallback plan reusable without fault validator and zero replanning.
    c2_plan = measure_plan_build(MigrationConfig.C2, ops, schema)
    c2_idxs = list(c2_plan.plan.actual_emitted_occurrence_indices)

    class _FaultRevalidationValidator(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, initial_schema, seq_ops):
            idxs = [o.original_index for o in seq_ops if hasattr(o, "original_index")]
            if idxs not in (list(range(len(seq_ops))), c2_idxs):
                raise SchemaValidationError("Simulated post-reorder fault")
            return super().validate_and_apply_sequence(initial_schema, seq_ops)

    fb_built = measure_plan_build(
        MigrationConfig.C4, ops, schema, validator=_FaultRevalidationValidator()
    )
    assert fb_built.fallback_used is True
    assert fb_built.actual_config == MigrationConfig.C2
    assert fb_built.fallback_reason is not None and fb_built.fallback_reason.startswith(f"{FALLBACK_REASON_PREFIX}[C4]: ")

    _reset_phys(db, cmap, datasets)
    trace.clear()
    with ExitStack() as guards:
        _enter_no_replanning_guards(guards)
        fb_measured = execute_accepted_plan_measured(
            db,
            fb_built,
            expected_initial_schema=schema,
            expected_operations=ops,
            expected_config=MigrationConfig.C4,
        )
    assert fb_measured.status == "succeeded"
    assert fb_measured.fallback_used is True
    assert fb_measured.requested_config == MigrationConfig.C4
    assert fb_measured.actual_config == MigrationConfig.C2
    assert fb_measured.end_to_end_time_ms == (
        fb_measured.planning_time_ms
        + fb_measured.preflight_read_time_ms
        + fb_measured.execution_time_ms
    )

    # F5: Post-write runtime failure captures planning + preflight intervals and leaves incomplete execution None.
    bad_datasets = {"bad": [{"_id": 1, "v": "not_int"}]}
    bad_map = isolated_sandbox(bad_datasets)
    bc = bad_map["bad"]
    bad_schema = LogicalSchema.from_dict(TEST_DB_NAME, {bc: {"v": DataType.STRING}})
    bad_ops: list[SchemaChangeOperation] = [CastAttrOp(bc, ("v",), DataType.INT)]
    fail_res = run_measured_migration(
        db,
        MigrationConfig.P1,
        bad_ops,
        bad_schema,
        p1_representation=P1Representation.EXPLICIT_DAG,
        raise_on_error=False,
    )
    assert fail_res.status == "failed_execution"
    assert fail_res.failure_phase == "execution"
    assert fail_res.error_type == "PlanExecutionError"
    assert fail_res.planning_time_ms is not None and fail_res.planning_time_ms >= 0.0
    assert fail_res.preflight_read_time_ms is not None and fail_res.preflight_read_time_ms >= 0.0
    assert fail_res.execution_time_ms is None
    assert fail_res.end_to_end_time_ms is None
    assert fail_res.docs_matched is None
    assert fail_res.docs_modified is None
    assert fail_res.failed_phase_elapsed_ms is not None and fail_res.failed_phase_elapsed_ms >= 0.0

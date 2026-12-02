"""Phase 3.2R targeted remediation verification script (corrected F1-F4 expectations).

Reproduces and verifies the four Phase 3.2 audit findings (F1-F4) cleanly without modifying
or depending on frozen audit artifacts under C:\\DBMS\\audit32-f097.
"""

from __future__ import annotations

import gc
import sys
import uuid
import weakref
from dataclasses import FrozenInstanceError, replace
from pathlib import Path
from unittest.mock import patch

from pymongo import MongoClient, monitoring

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import (  # noqa: E402
    FALLBACK_REASON_PREFIX,
    AddAttrOp,
    CastAttrOp,
    DataType,
    DeleteFeatureOp,
    LogicalSchema,
    LogicalSchemaValidator,
    MigrationConfig,
    P1Representation,
    PlanIntegrityError,
    RenameFeatureOp,
    ReorderedScheduleSchemaRejectionError,
    SchemaValidationError,
    build_c4_execution_plan,
    build_execution_plan,
    build_p1_execution_plan,
    execute_execution_plan,
    verify_execution_plan,
)
from src.bson_equivalence import assert_complete_migration_states, read_collection_documents  # noqa: E402
from src.execution_plans import _ACCEPTED_PLAN_RECORDS, _derive_calls_and_accounting  # noqa: E402
from src.grouping import stable_group_by_collection  # noqa: E402
from src.scheduler import schedule_operations  # noqa: E402

MONGO_URI = "mongodb://127.0.0.1:27017"
DEMO_DB = "sco_research_dev"


class _WriteListener(monitoring.CommandListener):
    def __init__(self) -> None:
        self.writes: list[str] = []

    def started(self, event: monitoring.CommandStartedEvent) -> None:
        if event.command_name in ("update", "insert", "delete", "bulkWrite", "findAndModify"):
            self.writes.append(event.command_name)

    def succeeded(self, event: monitoring.CommandSucceededEvent) -> None:
        pass

    def failed(self, event: monitoring.CommandFailedEvent) -> None:
        pass


def main() -> None:
    listener = _WriteListener()
    client = MongoClient(MONGO_URI, event_listeners=[listener], serverSelectionTimeoutMS=5000)
    db = client[DEMO_DB]
    tag = uuid.uuid4().hex[:8]
    ca, cb = f"p32r_ver_a_{tag}", f"p32r_ver_b_{tag}"
    created = [ca, cb]

    schema = LogicalSchema.from_dict(
        DEMO_DB,
        {
            ca: {"old": DataType.INT, "s": DataType.STRING},
            cb: {"p": DataType.INT},
        },
    )
    ops = [
        AddAttrOp(ca, "new_x", DataType.INT, 1),
        AddAttrOp(cb, "q", DataType.INT, 2),
        DeleteFeatureOp(ca, "old"),
        AddAttrOp(ca, "new_y", DataType.INT, 3),
    ]
    init_a = [{"_id": 1, "old": 5, "s": "11"}]
    init_b = [{"_id": 2, "p": 3}]

    def _reset_live() -> None:
        for phys, docs in ((ca, init_a), (cb, init_b)):
            db[phys].drop()
            db[phys].insert_many([dict(d) for d in docs])

    try:
        # F1: Off-policy C3 forgery & structurally equal copy rejected; accepted plan reusable.
        _reset_live()
        good = build_p1_execution_plan(ops, schema, representation=P1Representation.EXPLICIT_DAG)
        c3 = build_execution_plan(MigrationConfig.C3, ops, schema)
        c3_calls, c3_final, c3_acc = _derive_calls_and_accounting(
            MigrationConfig.P1,
            good.original_occurrences,
            c3.scheduled_occurrences,
            schema,
            LogicalSchemaValidator(),
            dag_node_count=good.accounting.dag_node_count,
            dag_edge_count=good.accounting.dag_edge_count,
            planning_time_ms=good.accounting.planning_time_ms,
        )
        forged = replace(
            good,
            scheduled_occurrences=c3.scheduled_occurrences,
            frozen_final_schema=c3_final,
            client_calls=c3_calls,
            accounting=c3_acc,
            actual_emitted_occurrence_indices=c3.actual_emitted_occurrence_indices,
        )
        forged.verify()  # diagnostic check passes without admitting forged
        listener.writes.clear()
        for bad in (forged, replace(good)):
            try:
                execute_execution_plan(db, bad)
            except PlanIntegrityError:
                pass
            else:
                raise AssertionError("F1 failure: unaccepted plan was dispatched")
        assert listener.writes == []

        # Weakref cleanup check.
        temp_plan = build_c4_execution_plan(ops, schema)
        temp_id = id(temp_plan)
        temp_ref = weakref.ref(temp_plan)
        assert temp_id in _ACCEPTED_PLAN_RECORDS
        del temp_plan
        gc.collect()
        assert temp_ref() is None and temp_id not in _ACCEPTED_PLAN_RECORDS

        # Reusable accepted execution without scheduler/DAG rebuilds.
        _reset_live()
        with (
            patch("src.execution_plans.build_dependency_graph", side_effect=AssertionError("no DAG")),
            patch("src.execution_plans.schedule_operations", side_effect=AssertionError("no sched")),
        ):
            r1 = execute_execution_plan(db, good)
            _reset_live()
            r2 = execute_execution_plan(db, good)
        assert r1.applied and r2.applied
        print("[PASS] F1: unaccepted/copied candidates blocked (0 writes); accepted plans reusable & GC-clean")

        # F2: Fabricated fallback rejected even in diagnostic verify(); genuine fallback reusable.
        direct_c2 = build_execution_plan(MigrationConfig.C2, ops, schema)
        fake_fb = replace(
            direct_c2,
            requested_config=MigrationConfig.P1,
            requested_scheduler_representation="explicit_dag",
            fallback_used=True,
            fallback_reason=f"{FALLBACK_REASON_PREFIX}[P1(explicit_dag)]: synthetic",
        )
        for strict_flag in (False, True):
            try:
                verify_execution_plan(fake_fb, verify_policy_schedule=strict_flag)
            except PlanIntegrityError:
                pass
            else:
                raise AssertionError("F2 failure: fabricated fallback accepted")
        listener.writes.clear()
        try:
            execute_execution_plan(db, fake_fb)
        except PlanIntegrityError:
            pass
        else:
            raise AssertionError("F2 failure: fabricated fallback executed")
        assert listener.writes == []

        c2_indices = list(direct_c2.actual_emitted_occurrence_indices)

        class RejectReordered(LogicalSchemaValidator):
            def validate_and_apply_sequence(self, initial_schema, seq_ops):
                indices = [o.original_index for o in seq_ops if hasattr(o, "original_index")]
                if indices not in (list(range(len(seq_ops))), c2_indices):
                    raise SchemaValidationError("Authentic post-reorder revalidation fault")
                return super().validate_and_apply_sequence(initial_schema, seq_ops)

        fb_pref = build_p1_execution_plan(
            ops,
            schema,
            representation=P1Representation.PREFIX_READY,
            validator=RejectReordered(),
        )
        assert fb_pref.fallback_used is True and fb_pref.actual_config == MigrationConfig.C2
        try:
            verify_execution_plan(replace(fb_pref), verify_policy_schedule=False)
        except PlanIntegrityError:
            pass
        else:
            raise AssertionError("F2 failure: copied genuine fallback accepted")
        _reset_live()
        with patch("src.execution_plans.schedule_operations_prefix_ready", side_effect=AssertionError("no resched")):
            fb_res = execute_execution_plan(db, fb_pref)
        _reset_live()
        direct_res = execute_execution_plan(db, direct_c2)
        assert fb_res.final_schema == direct_res.final_schema
        print("[PASS] F2: fabricated/copied fallback rejected everywhere; genuine fallback reusable")

        # F3: Counterexample A & Counterexample B abort cleanly with zero grouping & zero writes.
        broken = replace(
            schedule_operations(ops, schema),
            fell_back_to_original=True,
            fallback_reason="invariant failed",
            scheduled_occurrences=(),
        )
        listener.writes.clear()
        with (
            patch("src.execution_plans.schedule_operations", return_value=broken),
            patch("src.execution_plans.stable_group_by_collection", wraps=stable_group_by_collection) as spy_g,
        ):
            try:
                build_p1_execution_plan(ops, schema, representation=P1Representation.EXPLICIT_DAG)
            except PlanIntegrityError:
                pass
            else:
                raise AssertionError("F3A failure: broken strict schedule fell back")
            assert spy_g.call_count == 0

        early_exc = ReorderedScheduleSchemaRejectionError(
            config_label="C4",
            reason="early injected error",
            original_error=SchemaValidationError("early"),
        )
        with (
            patch("src.scheduler._prepare_bucketed_occurrences", side_effect=early_exc),
            patch("src.execution_plans.stable_group_by_collection", wraps=stable_group_by_collection) as spy_g,
        ):
            try:
                build_c4_execution_plan(ops, schema)
            except PlanIntegrityError:
                pass
            else:
                raise AssertionError("F3B failure: early rejection fell back")
            assert spy_g.call_count == 0
        assert listener.writes == []
        print("[PASS] F3: Counterexample A & B abort with PlanIntegrityError, 0 grouping calls, 0 writes")

        # F4: Nested ConsolidationDecision and plan/result dataclasses resist __init__ & mutation.
        fuse_schema = LogicalSchema.from_dict(DEMO_DB, {ca: {"s": DataType.STRING, "old": DataType.INT}})
        fuse_ops = [
            AddAttrOp(ca, "a", DataType.INT, 1),
            AddAttrOp(ca, "b", DataType.INT, 2),
            CastAttrOp(ca, ("s",), DataType.INT),
            RenameFeatureOp(ca, "old", "renamed_old"),
        ]
        fuse_plan = build_p1_execution_plan(fuse_ops, fuse_schema, representation=P1Representation.PREFIX_READY)
        dec = next(
            d
            for call in fuse_plan.client_calls
            for entry in call.entries
            for d in entry.consolidated_decisions
        )
        orig = (dec.left_kind, dec.right_kind, dec.merged, dec.reason)
        try:
            dec.__init__("changed", "changed", False, "altered")  # type: ignore[misc]
        except AttributeError:
            pass
        else:
            raise AssertionError("F4 failure: ConsolidationDecision.__init__ succeeded")
        try:
            dec.reason = "altered"  # type: ignore[misc]
        except (FrozenInstanceError, AttributeError):
            pass
        else:
            raise AssertionError("F4 failure: ConsolidationDecision setattr succeeded")
        assert (dec.left_kind, dec.right_kind, dec.merged, dec.reason) == orig

        # Live parity check against B1 on clean collection state.
        _reset_live()
        b1_plan = build_execution_plan(MigrationConfig.B1, ops, schema)
        b1_res = execute_execution_plan(db, b1_plan)
        b1_docs = {ca: read_collection_documents(db, ca), cb: read_collection_documents(db, cb)}
        _reset_live()
        p1_res = execute_execution_plan(db, good)
        p1_docs = {ca: read_collection_documents(db, ca), cb: read_collection_documents(db, cb)}
        assert_complete_migration_states(
            left_docs_by_coll=b1_docs,
            right_docs_by_coll=p1_docs,
            left_schema=b1_res.final_schema,
            right_schema=p1_res.final_schema,
            initial_docs_by_coll={ca: init_a, cb: init_b},
            touched_fields_by_coll={ca: {"new_x", "old", "new_y"}, cb: {"q"}},
        )
        print("[PASS] F4: nested ConsolidationDecision immutable & B1/P1 live state equivalence verified")
        print("Phase 3.2R remediation verification PASSED cleanly.")
    finally:
        for phys in created:
            db.drop_collection(phys)
        client.close()


if __name__ == "__main__":
    main()

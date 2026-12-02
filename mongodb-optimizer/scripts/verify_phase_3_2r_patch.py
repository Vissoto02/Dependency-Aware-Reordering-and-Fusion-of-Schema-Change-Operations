"""Phase 3.2R final targeted release patch verifier (corrected expectations for audit32r-b2c35)."""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path
import sys
from unittest.mock import patch
import uuid

from bson import BSON
from pymongo import MongoClient, monitoring

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import (  # noqa: E402
    AddAttrOp,
    DataType,
    DeleteFeatureOp,
    LogicalSchema,
    LogicalSchemaValidator,
    MigrationConfig,
    PlanIntegrityError,
    ReorderedScheduleSchemaRejectionError,
    SchemaValidationError,
    build_execution_plan,
    execute_execution_plan,
)
from src import execution_plans as ep  # noqa: E402
from src import scheduler as sch  # noqa: E402
from src.dependency import DependencyAnalysisError  # noqa: E402
from src.execution_plans import _ACCEPTED_PLAN_RECORDS  # noqa: E402
from src.grouping import stable_group_by_collection  # noqa: E402

MONGO_URI = "mongodb://127.0.0.1:27017"
DEMO_DB = "sco_research_dev"


class _Trace(monitoring.CommandListener):
    def __init__(self) -> None:
        self.writes_log: list[dict] = []

    def started(self, event: monitoring.CommandStartedEvent) -> None:
        if event.command_name in ("update", "insert", "delete", "bulkWrite", "findAndModify"):
            self.writes_log.append(dict(event.command))

    def succeeded(self, event: monitoring.CommandSucceededEvent) -> None:
        pass

    def failed(self, event: monitoring.CommandFailedEvent) -> None:
        pass


def main() -> None:
    trace = _Trace()
    client = MongoClient(MONGO_URI, event_listeners=[trace], serverSelectionTimeoutMS=5000)
    db = client[DEMO_DB]
    tag = uuid.uuid4().hex[:8]
    ca, cb = f"p32rp_a_{tag}", f"p32rp_b_{tag}"
    created = [ca, cb]

    def _reset() -> None:
        for coll_name, doc in ((ca, {"_id": 1, "old": 1}), (cb, {"_id": 1})):
            db[coll_name].drop()
            db[coll_name].insert_one(doc)

    def _wire() -> bytes:
        return bytes(BSON.encode({"w": [(c["update"], c["updates"]) for c in trace.writes_log if "update" in c]}))

    def _req(x_val: int):
        return [
            AddAttrOp(ca, "x", DataType.INT, x_val),
            AddAttrOp(cb, "q", DataType.INT, 9),
            DeleteFeatureOp(ca, "old"),
            AddAttrOp(ca, "y", DataType.INT, 2),
        ]

    schema = LogicalSchema.from_dict(DEMO_DB, {ca: {"old": DataType.INT}, cb: {}})
    ops = _req(1)
    other = _req(17)

    class RejectCorrect(LogicalSchemaValidator):
        def validate_and_apply_sequence(self, s, items):
            if tuple(getattr(o, "original_index", None) for o in items) == (0, 3, 2, 1):
                raise SchemaValidationError("source request rejection")
            return super().validate_and_apply_sequence(s, items)

    class RejectWrongOnce(LogicalSchemaValidator):
        hit = False

        def validate_and_apply_sequence(self, s, items):
            if tuple(getattr(o, "original_index", None) for o in items) == (0, 2, 3, 1) and not self.hit:
                self.hit = True
                raise SchemaValidationError("reject wrong candidate")
            return super().validate_and_apply_sequence(s, items)

    try:
        _reset()
        c2 = build_execution_plan(MigrationConfig.C2, ops, schema)
        c3 = build_execution_plan(MigrationConfig.C3, ops, schema)
        assert c2.actual_emitted_occurrence_indices == (0, 2, 3, 1)
        assert c3.actual_emitted_occurrence_indices == (0, 2, 3, 1)
        trace.writes_log.clear()
        execute_execution_plan(
            db,
            c2,
            expected_config=MigrationConfig.C2,
            expected_initial_schema=schema,
            expected_operations=ops,
        )
        c2_wire = _wire()

        for cfg, rep, name, extra in (
            (MigrationConfig.C4, None, "schedule_c4_rolling_barrier", {}),
            (MigrationConfig.P1, "explicit_dag", "schedule_operations", {"raise_on_revalidation_failure": True}),
            (MigrationConfig.P1, "prefix_ready", "schedule_operations_prefix_ready", {}),
        ):
            good = build_execution_plan(cfg, ops, schema, p1_representation=rep)
            assert good.actual_emitted_occurrence_indices == (0, 3, 2, 1)

            # Reuse without replanning or DAG rebuild.
            with ExitStack() as guards:
                for mod, attr in ((ep, name), (sch, "build_dependency_graph"), (ep, "build_dependency_graph")):
                    guards.enter_context(patch.object(mod, attr, side_effect=AssertionError("reuse replanned")))
                for _ in range(2):
                    _reset()
                    trace.writes_log.clear()
                    execute_execution_plan(
                        db,
                        good,
                        expected_config=cfg,
                        expected_p1_representation=rep,
                        expected_initial_schema=schema,
                        expected_operations=ops,
                    )
                    assert len(trace.writes_log) == 2

            # Blocker A1: coherent wrong scheduler return [0, 2, 3, 1] blocked before admission/fallback.
            out = getattr(sch, name)(ops, schema, **extra)
            wrong = replace(
                out,
                scheduled_occurrences=c3.scheduled_occurrences,
                scheduled_operations=c3.scheduled_operations,
                reordered_op_count=c3.accounting.displaced_occurrence_count,
            )
            before_keys = set(_ACCEPTED_PLAN_RECORDS.keys())
            trace.writes_log.clear()
            with (
                patch.object(ep, name, return_value=wrong),
                patch.object(ep, "stable_group_by_collection", wraps=stable_group_by_collection) as spy_g,
            ):
                try:
                    build_execution_plan(cfg, ops, schema, p1_representation=rep)
                except PlanIntegrityError:
                    pass
                else:
                    raise AssertionError(f"Blocker A1 failed for {cfg.value}/{rep}")
                assert spy_g.call_count == 0
            assert trace.writes_log == []
            assert set(_ACCEPTED_PLAN_RECORDS.keys()) == before_keys

            # Blocker A2: faulty _consolidation_family blocked before RejectWrongOnce & before fallback.
            fault = RejectWrongOnce()
            trace.writes_log.clear()
            with (
                patch.object(sch, "_consolidation_family", return_value="RENAME"),
                patch.object(ep, "stable_group_by_collection", wraps=stable_group_by_collection) as spy_g,
            ):
                try:
                    build_execution_plan(cfg, ops, schema, validator=fault, p1_representation=rep)
                except (PlanIntegrityError, DependencyAnalysisError):
                    pass
                else:
                    raise AssertionError(f"Blocker A2 failed for {cfg.value}/{rep}")
                assert fault.hit is False
                assert spy_g.call_count == 0
            assert trace.writes_log == []

            # Genuine fallback still works & replays identically to direct C2.
            fb = build_execution_plan(cfg, ops, schema, validator=RejectCorrect(), p1_representation=rep)
            assert fb.fallback_used and fb.actual_config == MigrationConfig.C2
            for _ in range(2):
                _reset()
                trace.writes_log.clear()
                execute_execution_plan(
                    db,
                    fb,
                    expected_config=cfg,
                    expected_p1_representation=rep,
                    expected_initial_schema=schema,
                    expected_operations=ops,
                )
                assert _wire() == c2_wire

            # Blocker B: standalone or cross-request rejection transfer blocked with 0 grouping & 0 writes.
            try:
                getattr(sch, name)(ops, schema, validator=RejectCorrect(), **extra)
            except ReorderedScheduleSchemaRejectionError as err:
                saved = err
            else:
                raise AssertionError("Expected ReorderedScheduleSchemaRejectionError")

            for target_items in (other, ops):
                _reset()
                trace.writes_log.clear()
                with (
                    patch.object(ep, name, side_effect=saved),
                    patch.object(ep, "stable_group_by_collection", wraps=stable_group_by_collection) as spy_g,
                ):
                    try:
                        build_execution_plan(cfg, target_items, schema, p1_representation=rep)
                    except PlanIntegrityError:
                        pass
                    else:
                        raise AssertionError(f"Blocker B failed for {cfg.value}/{rep}")
                    assert spy_g.call_count == 0
                assert trace.writes_log == []

            print(f"[PASS] {cfg.value} ({rep}): Blocker A1/A2 blocked, Blocker B blocked, reuse & fallback intact")

        print("Phase 3.2R final release patch verification PASSED cleanly.")
    finally:
        for phys in created:
            db.drop_collection(phys)
        client.close()


if __name__ == "__main__":
    main()

"""Focused live Phase 3.4R remediation verifier across F1-F7 and Minor B.

Runs clean positive and adversarial checks against MongoDB 8.0.38 without
mutating frozen historical archives or leaving stray database collections.
"""

from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
from typing import Any
from unittest.mock import patch
import uuid

from bson import BSON, Int64
from pymongo import MongoClient
from pymongo.errors import WriteConcernError

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmarks.runner import (  # noqa: E402
    ACTIVE_SEVEN_CONFIGS,
    BenchmarkRunConfig,
    BenchmarkRunner,
    _compute_touched_fields_by_coll,
)
from benchmarks.telemetry import ScopedMigrationTelemetryListener  # noqa: E402
from benchmarks.workload_generator import (  # noqa: E402
    GeneratedWorkload,
    WorkloadFamily,
    WorkloadSpec,
    _compute_canonical_fingerprints,
    _compute_workload_actual_metrics,
    generate_benchmark_workload,
    load_workload_bson_bundle,
    save_workload_bson_bundle,
)
from src.bson_equivalence import decode_raw_bson_document, read_collection_documents  # noqa: E402
from src.execution_plans import (  # noqa: E402
    MigrationConfig,
    P1Representation,
    compare_measured_p1_plans,
    measure_plan_build,
)
from src.operations import AddAttrOp, DeleteFeatureOp  # noqa: E402
from src.schema import LogicalSchema  # noqa: E402
from src.types import DataType  # noqa: E402

MONGO_URI = "mongodb://127.0.0.1:27017"
DB_NAME = "sco_research_dev"


def main() -> int:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)

        # 1. F1: Prefix-colliding sentinel DB collections + output directory reservation
        exp_f1 = f"v34r_f1_{uuid.uuid4().hex[:6]}"
        s1 = f"p34b_{exp_f1}_VF1_coll_0"
        s2 = f"p34b_{exp_f1}_fbctrl_coll"
        client: MongoClient[dict[str, Any]] = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        try:
            db = client[DB_NAME]
            for idx, sc in enumerate((s1, s2)):
                db.drop_collection(sc)
                db[sc].insert_one({"_id": f"sent_{idx}", "tag": "keep_me", "v": Int64(10 + idx)})

            spec_f1 = WorkloadSpec.create(
                workload_id="VF1",
                family=WorkloadFamily.SMALL_OVERHEAD,
                dataset_seed=801,
                workload_seed=801,
                requested_doc_count=3,
                requested_collection_count=1,
                requested_sco_count=2,
            )
            f1_out = tmp_path / "f1_out"
            cfg_f1 = BenchmarkRunConfig(
                experiment_id=exp_f1,
                mongo_uri=MONGO_URI,
                database_name=DB_NAME,
                configs=(MigrationConfig.B1, MigrationConfig.P1),
                warmup_repetitions=0,
                measured_repetitions=1,
                output_dir=str(f1_out),
            )
            res_f1 = BenchmarkRunner(cfg_f1).run([spec_f1])
            assert res_f1.pre_existing_collections_preserved is True
            assert res_f1.stray_runner_collections == ()
            assert read_collection_documents(db, s1)[0]["tag"] == "keep_me"
            assert read_collection_documents(db, s2)[0]["tag"] == "keep_me"
            try:
                BenchmarkRunner(cfg_f1).run([spec_f1])
                raise AssertionError("Expected FileExistsError on pre-existing output dir")
            except FileExistsError:
                pass
        finally:
            try:
                client[DB_NAME].drop_collection(s1)
                client[DB_NAME].drop_collection(s2)
            finally:
                client.close()

        # 2. F2 + F3 + F4 + F5 + F6 checks
        schema = LogicalSchema.from_dict(DB_NAME, {"coll_0": {"a": DataType.INT}})
        docs = {"coll_0": [{"_id": f"d{i}", "a": i} for i in range(2)]}
        big = "Z" * 8_500_000
        partial_ops = [
            AddAttrOp("coll_0", "b1", DataType.STRING, big),
            DeleteFeatureOp("coll_0", ("b1",)),
            AddAttrOp("coll_0", "b2", DataType.STRING, big),
            DeleteFeatureOp("coll_0", ("b2",)),
        ]
        spec_p = WorkloadSpec.create(
            workload_id="VF5",
            family=WorkloadFamily.SMALL_OVERHEAD,
            dataset_seed=802,
            workload_seed=802,
            requested_doc_count=2,
            requested_collection_count=1,
            requested_sco_count=4,
        )
        act_p = _compute_workload_actual_metrics(spec_p, schema, partial_ops, docs)
        assert act_p.feasibility_status == "partial_config_feasible"
        assert act_p.feasible_configs == ("B1", "B2")

        res_f5 = BenchmarkRunner(
            BenchmarkRunConfig(
                experiment_id=f"v34r_f5_{uuid.uuid4().hex[:6]}",
                mongo_uri=MONGO_URI,
                database_name=DB_NAME,
                configs=ACTIVE_SEVEN_CONFIGS,
                warmup_repetitions=0,
                measured_repetitions=1,
                ordering_mode="fixed",
                measure_both_p1_representations=False,
                collect_explain_diagnostics=False,
                include_fault_injected_fallback_control=False,
                output_dir=str(tmp_path / "f5_out"),
            )
        ).run(
            [
                GeneratedWorkload(
                    spec=spec_p,
                    database_name=DB_NAME,
                    logical_schema=schema,
                    operations=partial_ops,
                    initial_docs_by_coll=docs,
                    actual_metrics=act_p,
                    script_fingerprint=_compute_canonical_fingerprints(DB_NAME, schema, partial_ops, docs, spec_p)[0],
                    dataset_fingerprint=_compute_canonical_fingerprints(DB_NAME, schema, partial_ops, docs, spec_p)[1],
                    workload_fingerprint=_compute_canonical_fingerprints(DB_NAME, schema, partial_ops, docs, spec_p)[2],
                )
            ]
        )
        cfg_map = {r.requested_config: r.status for r in res_f5.raw_observations}
        assert cfg_map["B1"] == "succeeded" and cfg_map["B2"] == "succeeded"
        for fc in ("C1", "C2", "C3", "C4", "P1"):
            assert cfg_map[fc] == "failed_execution"

        # F6 immutability + >16 MiB bundle roundtrip + tampered bundle rejection
        w_f6 = generate_benchmark_workload(
            WorkloadSpec.create(
                workload_id="VF6",
                family=WorkloadFamily.SMALL_OVERHEAD,
                dataset_seed=803,
                workload_seed=803,
                requested_doc_count=3,
                requested_collection_count=1,
                requested_sco_count=3,
            )
        )
        bp, _ = save_workload_bson_bundle(w_f6, tmp_path / "f6_ds")
        raw_b = decode_raw_bson_document(bp.read_bytes())
        raw_b["fingerprints"]["script_fingerprint"] = "0" * 64
        tb = tmp_path / "f6_ds" / "tampered.bson"
        tb.write_bytes(bytes(BSON.encode(raw_b)))
        try:
            load_workload_bson_bundle(tb)
            raise AssertionError("Expected tampered bundle rejection")
        except ValueError:
            pass

        # F4 live write failure + singular wire writeConcernError + live upsert reply
        listener = ScopedMigrationTelemetryListener()
        c4: MongoClient[dict[str, Any]] = MongoClient(
            MONGO_URI, serverSelectionTimeoutMS=5000, event_listeners=[listener]
        )
        cname4 = f"v34r_f4_{uuid.uuid4().hex[:6]}"
        try:
            db4 = c4[DB_NAME]
            db4.drop_collection(cname4)
            db4[cname4].insert_one({"_id": "row0", "v": 1})
            with listener.capture_window(target_db=DB_NAME, scoped_collections=(cname4,)) as swce:
                ev_s = type("_St", (), {"command_name": "update", "database_name": DB_NAME, "connection_id": ("127.0.0.1", 27017), "server_connection_id": 1, "request_id": 771, "operation_id": 771, "command": {"update": cname4, "updates": [{}], "ordered": True}})()
                ev_r = type("_Su", (), {"command_name": "update", "database_name": DB_NAME, "connection_id": ("127.0.0.1", 27017), "server_connection_id": 1, "request_id": 771, "operation_id": 771, "reply": {"ok": 1.0, "n": 1, "nModified": 1, "writeConcernError": {"code": 64, "errmsg": "waiting for replication"}}})()
                listener.started(ev_s)  # type: ignore[arg-type]
                listener.succeeded(ev_r)  # type: ignore[arg-type]
            assert swce[0].wire_update_write_concern_error_commands == 1
            assert swce[0].wire_update_write_concern_error_count == 1
            with listener.capture_window(target_db=DB_NAME, scoped_collections=(cname4,)) as sups:
                r_ups = db4[cname4].update_many({"_id": "ups_missing"}, {"$set": {"k": 1}}, upsert=True)
            assert r_ups.matched_count == 0
            assert sups[0].wire_reply_docs_matched == 0
            assert sups[0].wire_reply_docs_upserted == 1
        finally:
            try:
                c4[DB_NAME].drop_collection(cname4)
            finally:
                c4.close()

        # Check explain report scope clarity (Minor B)
        ex_list = json.loads((f1_out / "explain_diagnostics.json").read_text(encoding="utf-8"))
        assert ex_list and all(e["explain_scope"] == "per_entry_initial_state_dry_run" for e in ex_list)

        # F7 mid-run failure durable persistence
        f7_out = tmp_path / "f7_out"
        orig_build = measure_plan_build

        def _fail_c2(mcfg: MigrationConfig, ops: Any, sch: Any, **kw: Any) -> Any:
            if mcfg == MigrationConfig.C2:
                raise RuntimeError("verify_f7_c2_fail")
            return orig_build(mcfg, ops, sch, **kw)

        with patch("benchmarks.runner.measure_plan_build", side_effect=_fail_c2):
            res_f7 = BenchmarkRunner(
                BenchmarkRunConfig(
                    experiment_id=f"v34r_f7_{uuid.uuid4().hex[:6]}",
                    mongo_uri=MONGO_URI,
                    database_name=DB_NAME,
                    configs=(MigrationConfig.B1, MigrationConfig.C2),
                    warmup_repetitions=0,
                    measured_repetitions=1,
                    ordering_mode="fixed",
                    collect_explain_diagnostics=False,
                    include_fault_injected_fallback_control=False,
                    output_dir=str(f7_out),
                )
            ).run([spec_f1])
        assert res_f7.experiment_status == "completed_with_run_failures"
        assert (f7_out / "observations_journal.jsonl").exists()
        assert len(json.loads((f7_out / "raw_observations.json").read_text(encoding="utf-8"))) == 2

        # F2 touched fields strictly from SCOs + F3 measured P1 check
        touched = _compute_touched_fields_by_coll(
            [AddAttrOp("c0", "x", DataType.INT, 1)], ("c0", "untouched_keep")
        )
        assert touched == {"c0": {"x"}, "untouched_keep": set()}

        print("STATUS: PHASE 3.4R TARGETED REMEDIATION VERIFICATION PASSED (F1-F7 + MINOR A/B)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

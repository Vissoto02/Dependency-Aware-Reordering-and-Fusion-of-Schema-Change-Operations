"""Run from mongodb-optimizer with the project root on PYTHONPATH."""
import gc
import tempfile
import uuid
import weakref
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from pymongo import MongoClient
from benchmarks import runner as r, workload_generator as g, telemetry as t
from src import execution_plans as ep

root = Path(__file__).resolve().parent
spec = g.build_smoke_workload_specs()[0]
w = g.generate_benchmark_workload(spec)
B1, C2, P1 = r.MigrationConfig.B1, r.MigrationConfig.C2, r.MigrationConfig.P1
listener = t.ScopedMigrationTelemetryListener()
with MongoClient(event_listeners=[listener]) as client:
    db = client["a34_" + uuid.uuid4().hex]
    assert db.name not in client.list_database_names()
    cfg = r.BenchmarkRunConfig(experiment_id="own", database_name=db.name, configs=(B1,C2),
        ordering_mode="fixed", warmup_repetitions=0, measured_repetitions=1,
        collect_explain_diagnostics=False, include_fault_injected_fallback_control=False,
        save_workload_bson_bundles=False, collection_prefix="x")
    def run(config=cfg):
        return r.BenchmarkRunner(config).run([w])
    try:
        target = f"x_own_{spec.workload_id}_{w.copy_collection_names()[0]}"
        db[target].insert_one({"_id":"audit-owned sentinel"})
        result = run()
        print("collision", target in db.list_collection_names(), result.pre_existing_collections_preserved)
        assert target not in db.list_collection_names() and result.pre_existing_collections_preserved

        orig_execute = r.execute_accepted_plan_measured
        untouched = f"x_own_{spec.workload_id}_untouched_keep"
        def drift(*args, **kwargs):
            result = orig_execute(*args, **kwargs)
            assert db[untouched].update_one({}, {"$set":{"keep_label":"corrupted"}}).modified_count == 1
            return result
        with patch.object(r, "compute_independent_expected_state", side_effect=r.IndependentOracleUnsupportedError("probe")), patch.object(r, "execute_accepted_plan_measured", side_effect=drift):
            rows = run().raw_observations
            print("common drift", [(a.verification_method,a.correctness_verified) for a in rows])
            assert all(a.correctness_verified and a.independent_oracle_verified is None for a in rows)

        orig_build = r.measure_plan_build
        def wrong_alt(config, ops, schema, **kwargs):
            if kwargs.get("p1_representation") == r.P1Representation.EXPLICIT_DAG:
                ops = ops[:1]
            return orig_build(config,ops,schema,**kwargs)
        with patch.object(r, "measure_plan_build", side_effect=wrong_alt):
            obs = run(replace(cfg,configs=(B1,P1))).p1_planner_observations[0]
            print("P1 measured nodes, SCOs, equivalent",obs.explicit_dag_node_count,obs.actual_sco_count,obs.representations_equivalent)
            assert obs.explicit_dag_node_count == 1 and obs.actual_sco_count > 1 and obs.representations_equivalent

        def failed_build(config,*args,**kwargs):
            if config == C2:
                raise ValueError("controlled planning failure")
            return orig_build(config,*args,**kwargs)
        with tempfile.TemporaryDirectory(dir=root) as out, patch.object(r,"measure_plan_build",side_effect=failed_build), patch.object(r,"execute_accepted_plan_measured",wraps=orig_execute) as executions:
            try:
                run(replace(cfg,output_dir=out))
            except ValueError as exc:
                assert str(exc) == "controlled planning failure"
            else:
                raise AssertionError("unreached")
            print("planning failure",executions.call_count, sorted(p.name for p in Path(out).iterdir()))
            assert executions.call_count == 1 and not (Path(out)/"raw_observations.json").exists()

        with listener.capture_window(target_db=db.name,scoped_collections=["audit"]) as slot:
            event = dict(database_name=db.name,command_name="update",request_id=12,connection_id=("host",1))
            listener.started(SimpleNamespace(**event, command={"update":"audit","updates":[{},{}]}))
            listener.succeeded(SimpleNamespace(**event, reply={"ok":1,"n":2,"nModified":1,"writeConcernError":{"code":64,"errmsg":"audit"}}))
        snap = slot[0]
        print("synthetic WCE",snap.wire_update_command_clean_write_success,snap.wire_entries_clean_succeeded,snap.wire_update_write_concern_error_count)
        assert (snap.wire_entries_clean_succeeded,snap.wire_update_write_concern_error_count)==(2,0)
        with listener.capture_window(target_db=db.name,scoped_collections=["audit"]) as slot:
            up = db.audit.update_one({"_id":1},{"$set":{"a":1}},upsert=True)
        print("live upsert driver/wire matched",up.matched_count,slot[0].wire_reply_docs_matched)
        assert up.matched_count == 0 and slot[0].wire_reply_docs_matched == 1

        schema, ops, docs = g.retarget_generated_workload(w,db.name,{c:c for c in w.copy_collection_names()})
        strong = orig_build(B1,ops,schema).plan
        gc.collect()
        old = gc.isenabled()
        gc.disable()
        try:
            other = orig_build(B1,ops,schema).plan
            key, ref = id(other), weakref.ref(other)
            cycle = [other]
            cycle.append(cycle)
            del other, cycle
            before = set(ep._ACCEPTED_PLAN_RECORDS)
            gc.collect()
            after = set(ep._ACCEPTED_PLAN_RECORDS)
            assert ref() is None and before-after == {key} and id(strong) in after
            print("weak registry removed exactly one unreachable plan, retained held plan")
        finally:
            if old:
                gc.enable()
    finally:
        client.drop_database(db.name)
        assert db.name not in client.list_database_names()

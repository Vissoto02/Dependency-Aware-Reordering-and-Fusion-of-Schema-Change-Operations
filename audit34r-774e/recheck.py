"""Independent corrected-expectation controls. Run with mongodb-optimizer on PYTHONPATH."""
import csv, json, uuid, tempfile
from contextlib import redirect_stdout
from dataclasses import replace
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from bson import BSON, Int64
from pymongo import MongoClient
from benchmarks import runner as r, telemetry as t, workload_generator as g
from scripts import run_benchmarks as cli
root=Path(__file__).resolve().parent
spec=g.build_smoke_workload_specs()[0]
w=g.generate_benchmark_workload(spec)
B1,B2,C2,P1=(getattr(r.MigrationConfig,n) for n in ("B1","B2","C2","P1"))
listener=t.ScopedMigrationTelemetryListener()
def read(out,name):
    return json.loads((out/(name+".json")).read_text())
def journal(out):
    rows=read(out,"raw_observations")
    last={}
    for line in (out/"observations_journal.jsonl").read_text().splitlines():
        row=json.loads(line)["record"]
        last[row["run_id"]]=row
    assert list(last.values())==rows
    with (out/"raw_observations.csv").open(newline="") as f:
        for actual,saved in zip(rows,csv.DictReader(f),strict=True):
            assert all(saved[k]==("" if v is None else str(v)) for k,v in actual.items())
with MongoClient(event_listeners=[listener]) as client, tempfile.TemporaryDirectory(dir=root) as tmp:
    db=client["audit34r_"+uuid.uuid4().hex]
    assert db.name not in client.list_database_names()
    cfg=r.BenchmarkRunConfig(database_name=db.name,experiment_id="own",collection_prefix="x",configs=(B1,C2),
        ordering_mode="fixed",warmup_repetitions=0,measured_repetitions=1,collect_explain_diagnostics=False,
        include_fault_injected_fallback_control=False,save_workload_bson_bundles=False)
    run=lambda config,**kw:r.BenchmarkRunner(config).run([w],**kw)
    def out(name):
        return Path(tmp)/name
    execute=r.execute_accepted_plan_measured
    build=r.measure_plan_build
    try:
        empty=g.build_smoke_boundary_specs()[0]
        sentinels=["x_own_"+wid+"_coll_0" for wid in (spec.workload_id,empty.workload_id)]
        marker={"_id":1,"typed":Int64(1),"order":{"y":1,"x":2}}
        for c in sentinels: db[c].insert_one(marker.copy())
        def preserved():
            assert set(db.list_collection_names())==set(sentinels)
            assert all(BSON.encode(db[c].find_one())==BSON.encode(marker) for c in sentinels)
        res=run(cfg,boundary_specs=[empty])
        assert res.pre_existing_collections_preserved and not res.stray_runner_collections
        preserved()
        d=out("results")/"phase_3_4b_runs"/"repeat"
        d.mkdir(parents=True)
        file=d/"raw_observations.json"
        file.write_bytes(b"SENTINEL")
        with patch.object(r,"MongoClient",side_effect=AssertionError("connected before refusal")),patch.object(cli,"ROOT",Path(tmp)):
            assert cli.main(["--experiment-id","repeat"])!=0
            try: run(replace(cfg,output_dir=str(d)))
            except FileExistsError: pass
            else: raise AssertionError("unsafe output accepted")
        assert file.read_bytes()==b"SENTINEL"
        print("F1 ordinary/boundary collisions, direct/implicit CLI output preserved")
        def footprints(ops):
            ans={}
            for o in ops:
                fields=[o.attribute] if isinstance(o,g.AddAttrOp) else ([o.source_attribute,o.target_attribute] if isinstance(o,g.RenameFeatureOp) else o.attributes)
                ans.setdefault(o.collection,set()).update(fields)
            return ans
        with patch.object(r,"compute_independent_expected_state",side_effect=r.IndependentOracleUnsupportedError("outside domain")):
            assert all(x.correctness_verified for x in run(cfg).raw_observations)
            def bad_b1(db,built,**kwargs):
                if kwargs["expected_config"]==B1: kwargs["expected_operations"]=[]
                return execute(db,built,**kwargs)
            with patch.object(r,"execute_accepted_plan_measured",side_effect=bad_b1):
                earlier,failed=run(replace(cfg,configs=(C2,B1))).raw_observations
                assert not earlier.correctness_verified and not earlier.b1_differential_verified and failed.status!="succeeded"
                print("F2 failed later B1",earlier.verification_method,earlier.correctness_verified)
            absent=run(replace(cfg,configs=(C2,))).raw_observations[0]
            assert not absent.correctness_verified and not absent.b1_differential_verified
            for kind in ("untouched","migrated","same_name"):
                def drift(db,built,**kw):
                    res=execute(db,built,**kw)
                    coll=kw["expected_initial_schema"].collections
                    touched=footprints(kw["expected_operations"])
                    if kind=="untouched": c=next(k for k in coll if k.endswith("untouched_keep")); field="keep_label"
                    else:
                        c,field=next((k,f) for k in touched for f in coll[k].fields if f not in touched[k] and (kind!="same_name" or any(f in v for j,v in touched.items() if j!=k)))
                    db[c].update_many({},{"$set":{field:"audit drift"}})
                    return res
                with patch.object(r,"execute_accepted_plan_measured",side_effect=drift):
                    rows=run(cfg).raw_observations
                    assert all(x.b1_differential_verified is False and not x.correctness_verified for x in rows)
                    print("F2",kind,[x.correctness_verified for x in rows])
        for typ in ("one","typed","normal"):
            def alternate(config,ops,schema,**kw):
                if kw.get("p1_representation")==r.P1Representation.EXPLICIT_DAG:
                    if typ=="one": ops=ops[:1]
                    if typ=="typed":
                        ops=list(ops)
                        ops[-1]=g.AddAttrOp(ops[-1].collection,"audit_typed",g.DataType.MAP,{"v":True})
                return build(config,ops,schema,**kw)
            folder=out(typ)
            with patch.object(r,"measure_plan_build",side_effect=alternate) as builds,patch.object(r,"execute_accepted_plan_measured",wraps=execute) as sends:
                res=run(replace(cfg,configs=(P1,),output_dir=str(folder)))
            row=res.raw_observations[0]; pp=res.p1_planner_observations[0]
            assert builds.call_count==2 and pp.representations_equivalent==(typ=="normal") and sends.call_count==int(typ=="normal")
            assert pp.explicit_dag_node_count==(1 if typ=="one" else 10)
            assert (row.wire_update_command_attempts>0)==(typ=="normal")
            journal(folder)
            print("F3",typ,pp.explicit_dag_node_count,pp.actual_sco_count,pp.representations_equivalent,row.wire_update_command_attempts)
        for interrupt in (False,True):
            folder=out("interrupt" if interrupt else "failed")
            def fail(config,*a,**kw):
                if config==(B1 if interrupt else C2):
                    if interrupt: raise KeyboardInterrupt("independent interruption")
                    raise ValueError("independent planning failure")
                return build(config,*a,**kw)
            with patch.object(r,"measure_plan_build",side_effect=fail):
                try: run(replace(cfg,configs=(C2,B1) if interrupt else (B1,C2),output_dir=str(folder)))
                except KeyboardInterrupt: assert interrupt
            journal(folder); preserved()
            rows=read(folder,"raw_observations"); status=read(folder,"summary_report")["experiment_status"]
            if interrupt: assert len(rows)==1 and rows[0]["verification_method"]=="pending_b1" and not rows[0]["correctness_verified"] and status=="aborted_with_error"
            else: assert rows[0]["correctness_verified"] and rows[1]["failure_phase"]=="planning" and rows[1]["failed_phase_elapsed_ms"] is not None and rows[1]["execution_time_ms"] is None
            print("F7",status,[(x["requested_config"],x["verification_method"]) for x in rows])
        original=r.BenchmarkRunner._execute_single_boundary_run
        def fake(self,db,config,ops,schema,rep):
            return original(self,db,config,[],schema,rep)
        with patch.object(cli,"build_smoke_workload_specs",return_value=(spec,)),patch.object(cli,"build_smoke_boundary_specs",return_value=(empty,)),patch.object(r.BenchmarkRunner,"_execute_single_boundary_run",fake),redirect_stdout(StringIO()):
            code=cli.main(["--output-dir",str(out("cli")),"--database",db.name,"--warmups","0","--repetitions","1","--skip-explain"])
        assert code!=0
        print("F7 unexpected successful empty controls CLI",code)
        for combo in (False,True):
            event=dict(database_name=db.name,command_name="update",request_id=11,connection_id=("host",1))
            wc={"code":64,"errmsg":"audit"}
            reply={"ok":1,"n":2,"nModified":1,"writeConcernError":wc}
            if combo: reply.update(writeConcernErrors=[wc],writeErrors=[{"index":1,"code":121}])
            with listener.capture_window(target_db=db.name,scoped_collections=["wire"]) as slot:
                listener.started(SimpleNamespace(**event,command={"update":"wire","updates":[{},{}]}))
                listener.succeeded(SimpleNamespace(**event,reply=reply))
                listener.started(SimpleNamespace(**dict(event,request_id=12),command={"update":"wire","updates":[{}]}))
            a=slot[0]
            assert (a.wire_update_command_succeeded,a.wire_update_command_clean_write_success,a.wire_update_write_concern_error_count,a.wire_entries_clean_succeeded,a.wire_update_command_incomplete)==(1,0,1,0,1)
            assert a.wire_update_write_error_count==int(combo)
        with listener.capture_window(target_db=db.name,scoped_collections=["wire"]) as slot:
            up=db.wire.update_one({"_id":1},{"$set":{"x":1}},upsert=True)
        a=slot[0]; assert up.matched_count==a.wire_reply_docs_matched==0 and a.wire_reply_docs_upserted==1
        print("F4 singular, combined, incomplete, live upsert passed")
    finally:
        client.drop_database(db.name)

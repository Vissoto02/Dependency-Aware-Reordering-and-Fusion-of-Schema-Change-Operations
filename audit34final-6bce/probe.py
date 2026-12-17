import json, uuid, tempfile
from pathlib import Path
from unittest.mock import patch
from dataclasses import fields,replace
from bson import BSON,Int64,Binary,Timestamp,Decimal128,ObjectId
from pymongo import MongoClient
from benchmarks import workload_generator as g, runner as r
from scripts.run_benchmarks import _validate_cli_run_outcomes
from src import execution_plans as ep
root=Path(__file__).resolve().parent
T=g.DataType
spec=replace(g.build_smoke_workload_specs()[0],workload_id="probe",requested_collection_count=1,include_untouched_collection=False)
def make(sch,ops,docs):
    metrics=g._compute_workload_actual_metrics(spec,sch,ops,docs)
    s,d,w=g._compute_canonical_fingerprints(sch.name,sch,ops,docs,spec)
    return g.GeneratedWorkload(spec=spec,database_name=sch.name,logical_schema=sch,operations=ops,initial_docs_by_coll=docs,
      actual_metrics=metrics,script_fingerprint=s,dataset_fingerprint=d,workload_fingerprint=w)
B1,B2,C2,P1=[getattr(r.MigrationConfig,k) for k in ("B1","B2","C2","P1")]
with MongoClient() as client,tempfile.TemporaryDirectory(dir=root) as tmp:
    db=client["audit34r_"+uuid.uuid4().hex]
    spec=replace(spec,database_name=db.name)
    assert db.name not in client.list_database_names()
    try:
        sch=g.LogicalSchema.from_dict(db.name,{"data":{"old":T.STRING}})
        big="A"*8_500_000
        docs={"data":[{"_id":1,"old":"ok"}]}
        pairs=[o for i in range(2) for o in (g.AddAttrOp("data",f"pad{i}",T.STRING,big),g.DeleteFeatureOp("data",f"pad{i}"))]
        w=make(sch,pairs,docs)
        print("F5 pairs feasible",w.actual_metrics.feasible_configs,w.actual_metrics.infeasible_configs)
        assert w.actual_metrics.feasible_configs==("B1","B2") and not w.actual_metrics.matched_comparison_eligible
        db.data.insert_one(docs["data"][0].copy())
        result=ep.execute_accepted_plan_measured(db,ep.measure_plan_build(B2,pairs,sch))
        assert result.applied and db.data.find_one()==docs["data"][0]
        print("F5 live B2 restored",result.actual_client_api_call_count)
        cfg=r.BenchmarkRunConfig(database_name=db.name,configs=(B1,B2),warmup_repetitions=0,measured_repetitions=1,
          ordering_mode="fixed",collect_explain_diagnostics=False,include_fault_injected_fallback_control=False,save_workload_bson_bundles=False)
        normal=g.build_smoke_workload_specs()[0]
        real=r.measure_plan_build
        def fault(config,ops,schema,**kw):
            if config==B2 and ops and isinstance(ops[0],g.AddAttrOp) and ops[0].attribute=="pad0":
                raise ValueError("unexpected feasible B2 planning failure")
            return real(config,ops,schema,**kw)
        with patch.object(r,"measure_plan_build",side_effect=fault):
            res=r.BenchmarkRunner(cfg).run([normal,w])
        assert res.experiment_status=="completed_with_run_failures" and _validate_cli_run_outcomes(res,boundaries_requested=[])
        print("F7 partial feasible B2 planning failure",res.experiment_status)
        run=r.execute_accepted_plan_measured
        def drift(db,built,**kw):
            m=run(db,built,**kw)
            ops=kw["expected_operations"]
            if kw["expected_config"]==B2 and isinstance(ops[0],g.AddAttrOp) and ops[0].attribute=="pad0":
                db[ops[0].collection].update_one({},{"$set":{"old":"corrupted"}})
            return m
        with patch.object(r,"execute_accepted_plan_measured",side_effect=drift):
            res=r.BenchmarkRunner(cfg).run([normal,w])
        row=res.raw_observations[-1]
        print("F7 partial feasible shared run",row.requested_config,row.status,row.correctness_verified,res.experiment_status,_validate_cli_run_outcomes(res,boundaries_requested=[]))
        assert not row.correctness_verified and row.unexpected_failure and res.experiment_status=="completed_with_run_failures" and _validate_cli_run_outcomes(res,boundaries_requested=[])
        def wrong_failure(config,ops,schema,**kw):
            if config==C2 and isinstance(ops[0],g.AddAttrOp) and ops[0].attribute=="pad0":
                raise ep.PlanIntegrityError("audit request provenance mismatch")
            return real(config,ops,schema,**kw)
        with patch.object(r,"measure_plan_build",side_effect=wrong_failure):
            masked=r.BenchmarkRunner(replace(cfg,configs=r.ACTIVE_SEVEN_CONFIGS,output_dir=tmp+"/masked")).run([normal,w])
        fail=next(x for x in masked.raw_observations if x.workload_id==spec.workload_id and x.requested_config=="C2")
        print("F7 unrelated failure",fail.failure_phase,fail.error_type,fail.outcome_classification,fail.unexpected_failure,masked.experiment_status,_validate_cli_run_outcomes(masked,boundaries_requested=[]))
        print("uncertain classifier invalid stage name",r._is_runtime_server_limit_error("OperationFailure","Unrecognized aggregation stage name: '$unknown'"))
        docs={"data":[{"_id":1,"old":"o"*9_000_000}]}
        ops=[g.AddAttrOp("data","new",T.STRING,big),g.DeleteFeatureOp("data","old")]
        status,_,detail=g._classify_feasibility(spec,sch,ops,docs)
        assert status=="partial_config_feasible" and set(detail["infeasible_configs"])=={"B1","B2"}
        print("F5 transient estimation",status,detail["infeasible_configs"])
        db.data.replace_one({},docs["data"][0].copy())
        built=ep.measure_plan_build(C2,ops,sch)
        res=ep.execute_accepted_plan_measured(db,built)
        assert res.applied and db.data.find_one()=={"_id":1,"new":big}
        print("F5 transient observed C2",res.status,res.actual_client_api_call_count,len(BSON.encode(db.data.find_one())))
        exact={"_id":1,"old":""}
        exact["old"]="x"*(16777216-len(BSON.encode(exact)))
        drops=[g.DeleteFeatureOp("data","old")]
        predicted=g._classify_feasibility(spec,sch,drops,{"data":[exact]})[0]
        db.data.delete_many({})
        db.data.insert_one(exact)
        rr=ep.execute_accepted_plan_measured(db,ep.measure_plan_build(B2,drops,sch))
        print("exact BSON boundary",len(BSON.encode(exact)),predicted,rr.status,db.data.find_one())
        typed={"items":[1,Int64(1),True,-0.0,0.0,{"b":2,"a":1}]}
        docs={"data":[{"_id":1,"old":"x","null":None,"types":[typed,Binary(b"xy",2),Timestamp(4,1),ObjectId(),Decimal128("0.00")]}]}
        ops=[g.AddAttrOp("data","nested",T.MAP,typed),g.AddAttrOp("data","auto",T.INT),g.AddAttrOp("data","null",None,None)]
        u=make(sch,ops,docs)
        reference=BSON.encode(docs["data"][0])
        typed["items"].clear()
        u.operations[0].default_value.clear()
        u.copy_operations()[0].default_value.clear()
        u.copy_initial_docs_by_coll()["data"][0].clear()
        u.copy_logical_schema().collections.clear()
        u.actual_metrics.actual_doc_counts_by_coll.clear()
        path,_=g.save_workload_bson_bundle(u,tmp)
        v=g.load_workload_bson_bundle(path)
        assert BSON.encode(v.copy_initial_docs_by_coll()["data"][0])==reference
        assert len(v.operations[0].default_value["items"])==6 and v.operations[1].default_value is g.OMITTED and v.operations[2].default_value is None
        original=path.read_bytes()
        for part in ("doc","metrics","label"):
            raw=BSON(original).decode()
            if part=="doc": raw["initial_docs_by_coll"]["data"][0]["old"]="y"
            elif part=="metrics": raw["actual_metrics"]["actual_sco_count"]+=1
            else: raw["actual_metrics"]["dependency_density_definition"]="wrong denominator"
            path.write_bytes(BSON.encode(raw))
            try: g.load_workload_bson_bundle(path)
            except ValueError as exc: print("F6 rejected",part,str(exc)[:90])
            else: raise AssertionError(part)
        p=[g.AddAttrOp("data",f"x{i}",T.MAP,{"v":1}) for i in range(10)]
        q=p[:-1]+[g.AddAttrOp("data","x9",T.MAP,{"v":True})]
        b=ep.measure_plan_build(P1,p,sch,p1_representation="prefix_ready")
        a=ep.measure_plan_build(P1,q,sch,p1_representation="explicit_dag")
        report=ep.compare_measured_p1_plans(a,b,expected_operations=p,expected_initial_schema=sch)
        assert not report.equivalent and a.accounting.dag_node_count==10
        print("F3 same-length accepted bool/int pair",report.mismatch_reason)
        original_fp=u.workload_fingerprint
        handle=u.spec
        altered=replace(handle,workload_seed=handle.workload_seed+1)
        try: handle.__init__(**{f.name:getattr(altered,f.name) for f in fields(handle)})
        except (TypeError,AttributeError): print("F6 spec reinitialization rejected")
        else:
            print("F6 spec seed changed",u.spec.workload_seed==altered.workload_seed,"cached fingerprint unchanged",u.workload_fingerprint==original_fp)
            new=g._compute_canonical_fingerprints(u.database_name,u.copy_logical_schema(),u.operations,u.copy_initial_docs_by_coll(),u.spec)
            assert new[2]==u.workload_fingerprint and u.spec.workload_seed!=altered.workload_seed
    finally: client.drop_database(db.name)

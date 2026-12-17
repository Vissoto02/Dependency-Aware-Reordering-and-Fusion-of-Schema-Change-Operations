"""Guard live dispatch, observe B1 reference failures, and check grouped limits."""
from dataclasses import replace
from unittest.mock import patch
from uuid import uuid4
from contextlib import ExitStack, nullcontext
from pymongo import MongoClient, WriteConcern, monitoring
from pymongo.errors import PyMongoError
from benchmarks import runner as r, workload_generator as g
from benchmarks.telemetry import ScopedMigrationTelemetryListener
from scripts.verify_phase_3_4a_timing import _no_replanning_stack
from src import execution_plans as ep

class Reply(monitoring.CommandListener):
    def started(self,event): pass
    def failed(self,event): pass
    def succeeded(self,event):
        if event.command_name=="update" and "writeConcernError" in event.reply:
            print("live raw writeConcernError",event.reply["writeConcernError"].get("code"))

listener=ScopedMigrationTelemetryListener()
with MongoClient(event_listeners=[listener,Reply()]) as client:
    db=client["a34_"+uuid4().hex]
    assert db.name not in client.list_database_names()
    try:
        spec=g.build_smoke_workload_specs()[0]
        w=g.generate_benchmark_workload(spec)
        schema,ops,docs=g.retarget_generated_workload(w,db.name,{c:c for c in w.copy_collection_names()})
        for rep in (r.P1Representation.PREFIX_READY,r.P1Representation.EXPLICIT_DAG):
            built=ep.measure_plan_build(r.MigrationConfig.P1,ops,schema,p1_representation=rep)
            for i in range(2):
                r.restore_and_verify_collections(db,docs,schema)
                with _no_replanning_stack(), patch.object(ep,"_verify_target_collections_non_empty",wraps=ep._verify_target_collections_non_empty) as checks, listener.capture_window(target_db=db.name,scoped_collections=docs) as slot:
                    res=ep.execute_accepted_plan_measured(db,built,expected_operations=ops,expected_initial_schema=schema)
                assert res.applied and checks.call_count==1 and res.plan is built.plan and res.execution_time_ms+res.preflight_read_time_ms+res.planning_time_ms-res.end_to_end_time_ms < 1e-8
            for db_arg,plan,request in ((db,replace(built.plan),ops),(db,built,ops[:-1]),(client[db.name+"_wrong"],built,ops),(db.with_options(write_concern=WriteConcern(w=0)),built,ops)):
                with listener.capture_window(target_db=db_arg.name,scoped_collections=docs) as slot:
                    failed=ep.execute_accepted_plan_measured(db_arg,plan,expected_operations=request,raise_on_error=False)
                assert not failed.applied and failed.failed_phase_elapsed_ms is not None and slot[0].wire_update_command_attempts==0
            print(rep.value,"guarded reuse x2, preflight x1 per execution, four zero-write rejections")
        real=r.execute_accepted_plan_measured
        def fail_b1(db,built,**kwargs):
            if kwargs["expected_config"]==r.MigrationConfig.B1:
                kwargs["expected_operations"]=[]
            return real(db,built,**kwargs)
        cfg=r.BenchmarkRunConfig(database_name=db.name,configs=(r.MigrationConfig.C2,r.MigrationConfig.B1),
            warmup_repetitions=0,measured_repetitions=1,ordering_mode="fixed",
            collect_explain_diagnostics=False,include_fault_injected_fallback_control=False)
        for indep in (True,False):
            oracle=nullcontext() if indep else patch.object(r,"compute_independent_expected_state",side_effect=r.IndependentOracleUnsupportedError("probe"))
            with patch.object(r,"execute_accepted_plan_measured",side_effect=fail_b1) as interactions, oracle:
                rows=r.BenchmarkRunner(cfg).run([w]).raw_observations
            assert interactions.call_count==2 and rows[1].verification_method=="execution_failed" and rows[0].b1_differential_verified is None
            assert rows[0].correctness_verified==indep
            print("failed later B1:",rows[0].verification_method,rows[0].correctness_verified)
        db.data.insert_one({"_id":1,"keep":"ok"})
        sch=g.LogicalSchema.from_dict(db.name,{"data":{"keep":g.DataType.STRING}})
        big="a"*8_500_000
        pairs=[o for i in range(2) for o in (g.AddAttrOp("data",f"pad_{i}",g.DataType.STRING,big),g.DeleteFeatureOp("data",f"pad_{i}"))]
        state,reason=g._classify_feasibility(spec,sch,pairs,{"data":[{"_id":1,"keep":"ok"}]})
        assert state=="exceeds_server_limit"
        b=ep.measure_plan_build(r.MigrationConfig.B2,pairs,sch)
        with listener.capture_window(target_db=db.name,scoped_collections=["data"]) as slot:
            res=ep.execute_accepted_plan_measured(db,b)
        assert res.applied and db.data.find_one()=={"_id":1,"keep":"ok"}
        print("classified infeasible vs live B2",res.actual_client_api_call_count,slot[0].wire_update_command_attempts,slot[0].actual_wire_update_entry_count,reason)

        with listener.capture_window(target_db=db.name,scoped_collections=["data"]) as slot:
            try:
                db.get_collection("data",write_concern=WriteConcern(w=2,wtimeout=1000)).update_one({"_id":1},{"$set":{"keep":"wc"}})
            except PyMongoError as exc:
                print("live concern driver",type(exc).__name__,getattr(exc,"code",None))
        print("live concern counts clean/wce/command_failed",slot[0].wire_update_command_clean_write_success,slot[0].wire_update_write_concern_error_count,slot[0].wire_update_command_failed)
    finally:
        client.drop_database(db.name)
        assert db.name not in client.list_database_names()

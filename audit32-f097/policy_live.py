"""Independent execution-boundary probes on two owned collections."""
from dataclasses import replace
from uuid import uuid4
from contextlib import ExitStack
from unittest.mock import patch
from pymongo import MongoClient
from bson import BSON, Int64
from live import Trace, Add, Cast, Delete, S, T
import src.execution_plans as p
from src.schema import LogicalSchemaValidator as V, SchemaValidationError
from src.scheduler import schedule_operations
from src.dependency import DependencyAnalysisError

M=p.MigrationConfig
trace=Trace()
def stopped(fn,errors=(ValueError,)):
    trace.commands.clear()
    try:fn()
    except errors:assert not trace.writes()
    else:raise AssertionError("expected pre-write rejection")

with MongoClient(event_listeners=[trace]) as client, ExitStack() as stack:
    db=client.sco_research_dev
    def new():
        col=db.create_collection("audit32_"+uuid4().hex)
        stack.callback(col.drop)
        return col
    a,b=new(),new()
    A,B=a.name,b.name
    a.insert_one({"_id":1,"old":0,"bad":"no"});b.insert_one({"_id":1})
    s=S.from_dict(db.name,{A:{"old":T.INT,"bad":T.STRING},B:{}})
    ops=[Add(A,"x",T.INT,1),Add(B,"q",T.INT,3),Delete(A,"old"),Add(A,"y",T.INT,2)]
    def build(cfg,**kw):return p.build_execution_plan(cfg,ops,s,**kw)
    def dispatch(plan,**kw):
        return p.execute_execution_plan(db,plan,expected_initial_schema=s,expected_operations=ops,**kw)
    c2,c3=build(M.C2),build(M.C3)
    for cfg,rep in [(M.C4,None),(M.P1,"prefix_ready"),(M.P1,"explicit_dag")]:
        good=build(cfg,p1_representation=rep)
        assert good.actual_emitted_occurrence_indices==(0,3,2,1)
        metrics=replace(c3.accounting,dag_node_count=good.accounting.dag_node_count,
                        dag_edge_count=good.accounting.dag_edge_count)
        candidate=replace(good,scheduled_occurrences=c3.scheduled_occurrences,client_calls=c3.client_calls,
                          actual_emitted_occurrence_indices=c3.actual_emitted_occurrence_indices,accounting=metrics)
        expect=dict(expected_config=cfg,expected_p1_representation=rep)
        stopped(lambda:dispatch(candidate,verify_policy_schedule=True,**expect))
        trace.commands.clear()
        assert dispatch(candidate,**expect).applied
        print("off-policy execution",cfg.value,rep,candidate.actual_emitted_occurrence_indices,len(trace.writes()))
        class Reject(V):
            def validate_and_apply_sequence(self,schema,items):
                if tuple(getattr(o,"original_index",None) for o in items)==(0,3,2,1):
                    raise SchemaValidationError("independent revalidation rejection")
                return super().validate_and_apply_sequence(schema,items)
        fb=build(cfg,p1_representation=rep,validator=Reject())
        assert fb.actual_config==M.C2 and fb.fallback_used and fb.scheduler_representation is None
        assert fb.requested_scheduler_representation==rep and fb.client_calls==c2.client_calls
        assert replace(fb.accounting,planning_time_ms=0)==replace(c2.accounting,planning_time_ms=0)
        trace.commands.clear(); dispatch(fb,**expect)
        wire=[(cmd["update"],u["u"]) for cmd in trace.writes() for u in cmd["updates"]]
        assert BSON.encode({"x":wire})==BSON.encode({"x":[(g.collection,g.entries[0].update_spec) for g in c2.client_calls]})
        fake=replace(c2,requested_config=cfg,requested_scheduler_representation=rep,fallback_used=True,
                     fallback_reason=fb.fallback_reason.split(": ")[0]+": fabricated event")
        trace.commands.clear();dispatch(fake,verify_policy_schedule=True,**expect)
        print("genuine fallback matched direct C2; fabricated fallback also dispatched",rep,len(trace.writes()))
    returned=schedule_operations(ops,s)
    broken=replace(returned,fell_back_to_original=True,fallback_reason="invariant failed",scheduled_occurrences=())
    with patch.object(p,"schedule_operations",return_value=broken):
        trace.commands.clear()
        assert dispatch(build(M.P1,p1_representation="explicit_dag")).fallback_used
        print("corrupt strict-mode return converted to C2",len(trace.writes()))
    with patch.object(p,"schedule_operations",side_effect=RuntimeError("unexpected")):
        stopped(lambda:build(M.P1,p1_representation="explicit_dag"),(RuntimeError,))
    with patch.object(p,"schedule_operations",return_value=broken),patch.object(p,"stable_group_by_collection",side_effect=RuntimeError("fallback build failed")) as rebuild:
        stopped(lambda:build(M.P1,p1_representation="explicit_dag"),(RuntimeError,))
        assert rebuild.call_count==1
    stopped(lambda:dispatch(c3,expected_config=M.C4))
    stopped(lambda:dispatch(build(M.P1,p1_representation="prefix_ready"),expected_p1_representation="explicit_dag"))
    stopped(lambda:p.execute_execution_plan(db,c2,expected_operations=[Add(A,"sub")],expected_initial_schema=s))
    stopped(lambda:p.execute_execution_plan(client["audit32_wrong_db"],c2))
    decision=build(M.C4)
    record=decision.client_calls[0].entries[0].consolidated_decisions[0]
    record.__init__("changed","changed",False,"altered")
    assert record.reason=="altered"
    stopped(lambda:dispatch(decision))
    print("accepted consolidation record reinitialized; dispatch subsequently rejected")
    val={"z":[True,1,Int64(1),-0.0,"$x"],"a":1}
    wanted=BSON.encode({"v":val})
    cast=Cast(A,"bad",T.STRING)
    bops=[Add(A,"m",T.MAP,val),Delete(A,"old"),Add(B,"u"),cast,cast]
    bulk=p.build_execution_plan(M.B2,bops,s)
    val.clear(); bulk.initial_schema.collections.clear()
    g=bulk.client_calls[0];g.entries[0].update_spec.clear();g.to_bulk_operations()[0]._doc.clear()
    trace.commands.clear();p.execute_execution_plan(db,bulk)
    cmd=trace.writes()
    assert [v["update"] for v in cmd]==[A,B,A] and all(v["ordered"] for v in cmd)
    assert [[u.get("upsert",False) for u in v["updates"]] for v in cmd]==[[True,False],[True],[False,False]]
    assert BSON.encode({"v":cmd[0]["updates"][0]["u"][0]["$addFields"]["m"]["$literal"]})==wanted
    assert bulk.accounting.aggregation_stage_count==4
    print("B2 calls 3, entries 5, native 1, stages 4; detached views and wire verified")
    failops=[Add(B,"prior"),Add(A,"first"),Cast(A,"bad",T.INT),Add(A,"never"),Add(B,"later")]
    trace.commands.clear()
    try:p.execute_migration(db,M.B2,failops,s)
    except p.PlanExecutionError as exc:
        assert exc.failed_call_index==1 and not exc.rolled_back and len(exc.completed_call_results)==1
        assert exc.write_errors[0]["index"]==1 and exc.bulk_partial_result
    else:raise AssertionError()
    assert len(trace.writes())==2 and "prior" in b.find_one() and "first" in a.find_one()
    assert "never" not in a.find_one() and "later" not in b.find_one()
    print("ordered runtime failure: prior group and first entry retained; last group absent")
    with patch("src.scheduler._prepare_bucketed_occurrences",
               side_effect=p.ReorderedScheduleSchemaRejectionError(config_label="C4",
                           reason="before candidate exists",original_error=SchemaValidationError("early"))):
        trace.commands.clear()
        assert dispatch(build(M.C4)).fallback_used
        print("correctly labelled rejection from wrong origin accepted",len(trace.writes()))
    with patch("src.scheduler._prepare_bucketed_occurrences",
               side_effect=p.ReorderedScheduleSchemaRejectionError(config_label="wrong",
                           reason="early",original_error=SchemaValidationError("early"))):
        stopped(lambda:build(M.C4))
    missing="audit32_missing_"+uuid4().hex
    empty=new()
    for target in [missing,empty.name]:
        sc=S.from_dict(db.name,{A:{},target:{}})
        stopped(lambda:p.execute_migration(db,M.B2,[Add(A,"prefix"),Add(target,"x")],sc))
    stopped(lambda:p.execute_migration(db,M.B2,[Add(A,"prefix"),Add(A,"_id")],s))
    entry=c2.client_calls[0].entries[0]
    bad=replace(entry,filter_bson=bytes(BSON.encode({"v":{"_id":-1}})))
    group=replace(c2.client_calls[0],entries=(bad,))
    stopped(lambda:dispatch(replace(c2,client_calls=(group,*c2.client_calls[1:]))))
    print("wrong label, late invalid input, missing/empty target and changed filter: zero writes")

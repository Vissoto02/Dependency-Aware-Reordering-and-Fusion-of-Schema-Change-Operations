"""Focused live controls for Phase 3.2R. Only create/drop owned collections."""
from copy import copy, deepcopy
from dataclasses import replace
import gc
import weakref
from contextlib import ExitStack
from unittest.mock import patch
from uuid import uuid4
from bson import BSON
from pymongo import MongoClient
from live import Trace, Add, Delete, S, T
from src.schema import LogicalSchemaValidator as V, SchemaValidationError
from src import execution_plans as p, scheduler as sch

M=p.MigrationConfig
trace=Trace()
def rejected(fn, error=ValueError):
    trace.commands.clear()
    try: fn()
    except error: assert trace.writes()==[]
    else: raise AssertionError("expected rejection")
def wire():
    return bytes(BSON.encode({"w":[(c["update"],c["updates"]) for c in trace.writes()]}))
correct=(0,3,2,1)
class Reject(V):
    def validate_and_apply_sequence(self,schema,items):
        if tuple(getattr(o,"original_index",None) for o in items)==correct:
            raise SchemaValidationError("source request rejection")
        return super().validate_and_apply_sequence(schema,items)

with MongoClient(event_listeners=[trace]) as client, ExitStack() as stack:
    db=client.sco_research_dev
    def new():
        col=db.create_collection("audit32final_"+uuid4().hex)
        stack.callback(col.drop)
        col.insert_one({"_id":1,"old":1})
        return col.name
    A,B=new(),new()
    s=S.from_dict(db.name,{A:{"old":T.INT},B:{}})
    def request(x):return [Add(A,"x",T.INT,x),Add(B,"q",T.INT,9),Delete(A,"old"),Add(A,"y",T.INT,2)]
    ops=request(1)
    def build(cfg,rep=None,items=None,**kw):
        return p.build_execution_plan(cfg,ops if items is None else items,s,p1_representation=rep,**kw)
    def send(plan,cfg,rep=None,items=None):
        return p.execute_execution_plan(db,plan,expected_config=cfg,expected_p1_representation=rep,
                    expected_initial_schema=s,expected_operations=ops if items is None else items)
    from src.policy_check import get_active_planning_attempt as active
    def reset():
        for col in (A,B):db[col].replace_one({"_id":1},{"_id":1,"old":1})
    c2,c3=build(M.C2),build(M.C3)
    reset();trace.commands.clear();send(c2,M.C2);baseline=wire()
    def blocked(fn):
        with patch.object(p,"stable_group_by_collection",wraps=p.stable_group_by_collection) as group, patch.object(p,"_register_accepted_plan",wraps=p._register_accepted_plan) as reg:
            rejected(fn);group.assert_not_called();reg.assert_not_called()
    assert len(M)==7
    for cfg,rep,name in [(M.C4,None,"schedule_c4_rolling_barrier"),(M.P1,"explicit_dag","schedule_operations"),(M.P1,"prefix_ready","schedule_operations_prefix_ready")]:
        scheduler=getattr(sch,name)
        extra={"raise_on_revalidation_failure":True} if rep=="explicit_dag" else {}
        with ExitStack() as guard:
            if rep!="explicit_dag":
                for mod in (p,sch):guard.enter_context(patch.object(mod,"build_dependency_graph",side_effect=AssertionError("unexpected DAG")))
            good=build(cfg,rep)
        assert good.actual_emitted_occurrence_indices==correct
        res=scheduler(ops,s,**extra)
        wrong=replace(res,scheduled_occurrences=c3.scheduled_occurrences,scheduled_operations=c3.scheduled_operations,reordered_op_count=2)
        with patch.object(p,name,return_value=wrong):blocked(lambda:build(cfg,rep))
        try:scheduler(ops,s,validator=Reject(),**extra)
        except sch.ReorderedScheduleSchemaRejectionError as exc:standalone=exc
        assert id(standalone) not in sch._REVALIDATION_REJECTIONS
        with patch.object(p,name,side_effect=standalone):blocked(lambda:build(cfg,rep,items=request(17)))
        saved=[]
        def nested(*args,**kwargs):
            outer=active();assert outer is not None
            try:scheduler(*args,**kwargs)
            except sch.ReorderedScheduleSchemaRejectionError as exc:
                saved.append(exc)
                assert id(exc) in sch._REVALIDATION_REJECTIONS
                with patch.object(p,name,side_effect=exc):
                    for n in (17,1):blocked(lambda:build(cfg,rep,items=request(n)))
                assert active() is outer
                raise
        with patch.object(p,name,side_effect=nested):fb=build(cfg,rep,validator=Reject())
        assert active() is None and fb.actual_config==M.C2 and fb.fallback_used
        assert replace(fb.accounting,planning_time_ms=0)==replace(c2.accounting,planning_time_ms=0)
        def interrupted(*args,**kwargs):
            try:scheduler(*args,**kwargs)
            except sch.ReorderedScheduleSchemaRejectionError as exc:
                saved.append(exc);raise RuntimeError("interrupted planning") from exc
        with patch.object(p,name,side_effect=interrupted):
            rejected(lambda:build(cfg,rep,validator=Reject()),RuntimeError)
        for err in saved:
            assert id(err) not in sch._REVALIDATION_REJECTIONS
            with patch.object(p,name,side_effect=err):blocked(lambda:build(cfg,rep))
        assert active() is None
        for plan in (good,fb):
            rejected(lambda:send(replace(plan),cfg,rep))
            with ExitStack() as guards:
                for mod,fn in [(p,name),(p,"build_dependency_graph"),(sch,"build_dependency_graph")]:
                    guards.enter_context(patch.object(mod,fn,side_effect=AssertionError("unexpected replanning")))
                for _ in range(2):
                    reset();trace.commands.clear();send(plan,cfg,rep)
                    assert len(trace.writes())==2 and db[A].find_one()=={"_id":1,"x":1,"y":2}
                    if plan is fb:assert wire()==baseline
        print(cfg.value,rep,"off-policy, standalone, two live nested transfers, consumed and purged replay rejected; normal/fallback reuse passed")
    class CatchWrong(V):
        def validate_and_apply_sequence(self,schema,items):
            if tuple(getattr(o,"original_index",None) for o in items)==(0,2,3,1):
                raise AssertionError("wrong candidate reached revalidation")
            return super().validate_and_apply_sequence(schema,items)
    with patch.object(sch,"_consolidation_family",return_value="RENAME"):blocked(lambda:build(M.C4,validator=CatchWrong()))
    decision=build(M.C4).client_calls[0].entries[0].consolidated_decisions[0]
    rejected(lambda:decision.__init__("x","y",False,"changed"),AttributeError)
    print("family fault blocked before schema validation; decision immutable")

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
        col=db.create_collection("audit32r_"+uuid4().hex)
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
    c2,c3=build(M.C2),build(M.C3)
    trace.commands.clear();send(c2,M.C2);c2wire=wire()
    temp=build(M.B2);key=id(temp);ref=weakref.ref(temp);del temp;gc.collect()
    assert ref() is None and key not in p._ACCEPTED_PLAN_RECORDS
    with patch.object(p,"_verify_execution_plan_impl",side_effect=p.PlanIntegrityError("late failure")),patch.object(p,"_register_accepted_plan",wraps=p._register_accepted_plan) as reg:
        rejected(lambda:build(M.C2));reg.assert_not_called()
    for cfg,rep,name in [(M.C4,None,"schedule_c4_rolling_barrier"),(M.P1,"explicit_dag","schedule_operations"),(M.P1,"prefix_ready","schedule_operations_prefix_ready")]:
        good=build(cfg,rep);assert good.actual_emitted_occurrence_indices==correct
        actual=getattr(sch,name)
        extra={"raise_on_revalidation_failure":True} if rep=="explicit_dag" else {}
        out=actual(ops,s,**extra)
        metrics=replace(c3.accounting,dag_node_count=good.accounting.dag_node_count,dag_edge_count=good.accounting.dag_edge_count)
        external=replace(good,scheduled_occurrences=c3.scheduled_occurrences,actual_emitted_occurrence_indices=c3.actual_emitted_occurrence_indices,
                         client_calls=c3.client_calls,accounting=metrics)
        external.verify()
        for candidate in (external,replace(good),copy(good)):
            rejected(lambda:send(candidate,cfg,rep))
        try: dc=deepcopy(good)
        except TypeError: pass
        else: rejected(lambda:send(dc,cfg,rep))
        with ExitStack() as guards:
            for module,n in [(p,name),(sch,"build_dependency_graph"),(p,"build_dependency_graph")]:
                guards.enter_context(patch.object(module,n,side_effect=AssertionError("reuse replanned")))
            for _ in range(2):
                trace.commands.clear();send(good,cfg,rep);assert len(trace.writes())==2
        wrong=replace(out,scheduled_occurrences=c3.scheduled_occurrences,scheduled_operations=c3.scheduled_operations,
                      reordered_op_count=c3.accounting.displaced_occurrence_count)
        with patch.object(p,name,return_value=wrong):
            registered=build(cfg,rep)
        trace.commands.clear();send(registered,cfg,rep)
        assert registered.actual_emitted_occurrence_indices==(0,2,3,1) and len(trace.writes())==2
        print("coherent wrong scheduler return admitted and dispatched",cfg.value,rep)
        fb=build(cfg,rep,validator=Reject())
        assert fb.fallback_used and fb.actual_config==M.C2 and fb.scheduler_representation is None
        assert replace(fb.accounting,planning_time_ms=0)==replace(c2.accounting,planning_time_ms=0)
        for _ in range(2):
            trace.commands.clear();send(fb,cfg,rep);assert wire()==c2wire
        fake=replace(c2,requested_config=cfg,requested_scheduler_representation=rep,fallback_used=True,fallback_reason=fb.fallback_reason)
        for obj in (fake,replace(fb)):
            for mode in (False,True):rejected(lambda:obj.verify(verify_policy_schedule=mode))
            rejected(lambda:send(obj,cfg,rep))
        # Capture a real unconsumed rejection from request A via the public scheduler.
        try:actual(ops,s,validator=Reject(),**extra)
        except sch.ReorderedScheduleSchemaRejectionError as err: saved=err
        else:raise AssertionError("missing genuine rejection")
        other=request(17)
        with patch.object(p,name,side_effect=saved):
            transfer=build(cfg,rep,items=other)
            trace.commands.clear();send(transfer,cfg,rep,items=other)
            assert transfer.fallback_used and len(trace.writes())==2 and db[A].find_one()["x"]==17
            with patch.object(p,"stable_group_by_collection",wraps=p.stable_group_by_collection) as group:
                rejected(lambda:build(cfg,rep,items=other));group.assert_not_called()
        print("cross-request rejection authorized C2, two writes; second use blocked",cfg.value,rep)
    bad=replace(sch.schedule_operations(ops,s),fell_back_to_original=True,scheduled_occurrences=(),fallback_reason="invariant failed")
    for path,value,cfg,rep in [
        ("src.execution_plans.schedule_operations",dict(return_value=bad),M.P1,"explicit_dag"),
        ("src.scheduler._prepare_bucketed_occurrences",dict(side_effect=sch.ReorderedScheduleSchemaRejectionError(config_label="C4",reason="early",original_error=SchemaValidationError("early"))),M.C4,None)]:
        with patch(path,**value),patch.object(p,"stable_group_by_collection",wraps=p.stable_group_by_collection) as group:
            rejected(lambda:build(cfg,rep));group.assert_not_called()
    with patch.object(p,"stable_group_by_collection",side_effect=RuntimeError("reconstruction failed")) as group:
        rejected(lambda:build(M.C4,validator=Reject()),RuntimeError);assert group.call_count==1
    good=build(M.C4)
    rec=good.client_calls[0].entries[0].consolidated_decisions[0]
    orig=replace(rec)
    for fn in (lambda:rec.__init__("x","y",False,"changed"),lambda:setattr(rec,"merged",False),lambda:delattr(rec,"reason")):
        rejected(fn,AttributeError);assert rec==orig
    send(good,M.C4)
    # A wrong family classification changes C4's candidate to valid G2 order.
    # Reject this candidate once; the same order in fresh C2 must then validate.
    class RejectOnce(V):
        hit=False
        def validate_and_apply_sequence(self,schema,items):
            indices=tuple(getattr(o,"original_index",None) for o in items)
            if indices==(0,2,3,1) and not self.hit:
                self.hit=True
                raise SchemaValidationError("reject wrong candidate")
            return super().validate_and_apply_sequence(schema,items)
    with patch.object(sch,"_consolidation_family",return_value="RENAME"):
        fault=RejectOnce()
        accepted=build(M.C4,validator=fault)
    assert fault.hit and accepted.fallback_used
    trace.commands.clear();send(accepted,M.C4);assert wire()==c2wire
    print("incorrect C4 candidate became eligible for fallback before policy check")
    print("reuse, external copies, registry GC, both origin guards, one-shot rebuild, nested immutability passed")

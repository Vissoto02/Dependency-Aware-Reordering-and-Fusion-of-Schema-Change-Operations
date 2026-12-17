"""Differential consolidation against committed code, plus independent scheduler checks."""
import subprocess,sys,types
from random import Random
from contextlib import ExitStack
from unittest.mock import patch
from bson import BSON
import schedule_probe as ref
import src.execution_plans as p
import src.scheduler as sch
from src.stage_consolidation import consolidate_pipeline_stages
from src.fusion_feasibility import OperationTranslation
from src.operations import AddAttrOp as Add

old=types.ModuleType("src.audit32_committed")
sys.modules[old.__name__]=old
source=subprocess.check_output(["git","show","9b4c34b:mongodb-optimizer/src/stage_consolidation.py"])
exec(compile(source,"committed-stage-consolidation","exec"),old.__dict__)
def check(items):
    trans=[OperationTranslation(i,Add("C","unused"),kind,tuple(stages)) for i,(kind,stages) in enumerate(items)]
    a=consolidate_pipeline_stages(trans);b=old.consolidate_pipeline_stages(trans)
    assert BSON.encode({"p":a.stages_after})==BSON.encode({"p":b.stages_after})
    assert len(a.decisions)==len(b.decisions)
    labels=[kind for kind,stages in items for st in stages]
    provenance=labels[:1]
    for i,(x,y) in enumerate(zip(a.decisions,b.decisions)):
        assert x.merged==y.merged and x.left_kind==labels[i] and x.right_kind==labels[i+1]
        if x.merged:provenance[-1]+="+"+labels[i+1]
        else:provenance.append(labels[i+1])
    assert tuple(provenance)==a.stage_provenances
r=Random(9271)
chain=[("ADD_ATTR",[{"$addFields":{"v"+str(i):{"$literal":"$v0"}}}]) for i in range(220)]
mixed=[("CAST_ATTR",[{"$set":{"a":"$v0","b":"$x"}}]),("DELETE",[{"$unset":["a","b"]}]),
       ("DELETE",[{"$unset":["b","x"]}]),("RENAME",[{"$set":{"v":"$x"}},{"$unset":["x"]}])]
check(chain+mixed)
for j in range(75):check([r.choice(chain[:4]+mixed) for i in range(25)])
print("76 committed-reference pipeline, decision and provenance checks")
for trial in range(100):
    schema,ops=ref.random_case(r)
    fam=[ref.family(o) for o in ops];fields=[ref.touches(o) for o in ops]
    buckets={}
    for i,o in enumerate(ops):buckets.setdefault(o.collection,[]).append(i)
    rolling=sum((ref.roll(bucket,fam,fields) for bucket in buckets.values()),[])
    preds=[{j for j in range(i) if ops[j].collection==o.collection and fields[j]&fields[i]} for i,o in enumerate(ops)]
    rem=set(range(len(ops)));order=[];ready_sets=[]
    while rem:
        ready={i for i in rem if not preds[i]&rem};ready_sets.append(ready)
        local=[i for i in ready if order and ops[order[-1]].collection==ops[i].collection]
        pick=min(local,key=lambda i:(fam[i]!=fam[order[-1]],fam[i]=="rename",i)) if local else min(ready)
        order.append(pick);rem.remove(pick)
    dag=sch.schedule_operations(ops,schema,record_ready_sets=True)
    with ExitStack() as stack:
        for path in ["src.scheduler.build_dependency_graph","src.execution_plans.build_dependency_graph","src.dependency.build_dependency_graph"]:
            stack.enter_context(patch(path,side_effect=AssertionError("unexpected DAG")))
        pref=sch.schedule_operations_prefix_ready(ops,schema,record_ready_sets=True)
        roll=sch.schedule_c4_rolling_barrier(ops,schema)
        if trial==0:
            for cfg in p.MigrationConfig:
                plan=p.build_execution_plan(cfg,ops,schema,p1_representation="prefix_ready" if cfg==p.MigrationConfig.P1 else None)
                plan.verify(verify_policy_schedule=True)
    for schedule in [dag,pref]:
        assert list(schedule.step_ready_index_sets)==ready_sets and [x.original_index for x in schedule.scheduled_occurrences]==order
    assert [x.original_index for x in roll.scheduled_occurrences]==rolling
print("100 additional scripts: independent residual ready sets, both P1 orders, C4 orders and graph-free guards passed")

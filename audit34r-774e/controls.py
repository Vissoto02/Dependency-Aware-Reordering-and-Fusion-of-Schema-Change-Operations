from collections import Counter
from pathlib import Path
from unittest.mock import patch
import gc,json,uuid,weakref
from bson import BSON
from pymongo import MongoClient
from benchmarks import runner as r,workload_generator as g
from src import execution_plans as ep
from scripts.verify_phase_3_4a_timing import _no_replanning_stack

base=Path(__file__).resolve().parent
for out in [base/"smoke",base.parent/"mongodb-optimizer/results/phase_3_4r_smoke"]:
    get=lambda name:json.loads((out/(name+".json")).read_text())
    rows=get("raw_observations"); p=get("p1_planner_observations"); bounds=get("boundary_observations"); exp=get("explain_diagnostics")
    assert len({x["run_id"] for x in rows})==63 and sum(x["is_warmup"] for x in rows)==21
    assert sum(not x["is_warmup"] and x["correctness_verified"] for x in rows)==42
    assert len(p)==9 and sum(not x["is_warmup"] for x in p)==6 and all(x["representations_equivalent"] for x in p)
    assert len(exp)==21 and all(x["explain_scope"]=="per_entry_initial_state_dry_run" for x in exp)
    assert len(bounds)==7 and len(set(x["requested_config"] for x in rows))==7
    assert all(abs(x["end_to_end_time_ms"]-sum(x[k] for k in ("planning_time_ms","preflight_read_time_ms","execution_time_ms")))<0.000002 for x in rows)
    print(out.name,len(rows),len(p),Counter(x["status"] for x in bounds),"timing identities passed")
with MongoClient() as client:
    db=client["audit34r_"+uuid.uuid4().hex]
    assert db.name not in client.list_database_names()
    try:
        sch=g.LogicalSchema.from_dict(db.name,{"a":{},"b":{}})
        spec=g.build_smoke_workload_specs()[0]
        docs={k:[{"_id":1}] for k in ("a","b")}
        big="A"*8_500_000
        ops=[g.AddAttrOp(k,"added",g.DataType.STRING,big) for k in ("a","b")]
        for k in docs: db[k].insert_one({"_id":1})
        status,_,extra=g._classify_feasibility(spec,sch,ops,docs)
        assert status=="feasible" and len(extra["feasible_configs"])==7
        built=ep.measure_plan_build(r.MigrationConfig.P1,ops,sch,p1_representation="prefix_ready")
        with _no_replanning_stack(),patch.object(ep,"_verify_target_collections_non_empty",wraps=ep._verify_target_collections_non_empty) as pre:
            result=ep.execute_accepted_plan_measured(db,built,expected_operations=ops,expected_initial_schema=sch)
        assert pre.call_count==1 and result.applied and all(db[k].find_one()["added"]==big for k in docs)
        print("F5 independent collections",extra["max_script_total_bytes"],status,"live P1 success under planner guards")
        sch=g.LogicalSchema.from_dict(db.name,{"a":{}})
        small=[g.AddAttrOp("a",f"p{i}",g.DataType.INT,i) for i in range(1001)]
        status,_,extra=g._classify_feasibility(spec,sch,small,{"a":[{"_id":1}]})
        reduced=ep.measure_plan_build(r.MigrationConfig.P1,small,sch,p1_representation="prefix_ready")
        db.a.replace_one({},{"_id":1})
        result=ep.execute_accepted_plan_measured(db,reduced)
        assert result.applied and len(db.a.find_one())==1002 and extra["per_config_max_pipeline_stages"]["P1"]<=1000
        print("F5 1001 ADD; per-config emitted max stages",extra["per_config_max_pipeline_stages"],"feasible",extra["feasible_configs"])
        gc.collect()
        other=ep.measure_plan_build(r.MigrationConfig.B1,small[:1],sch).plan
        ref=weakref.ref(other); key=id(other)
        cycle=[other];cycle.append(cycle)
        del cycle,other
        gc.collect()
        assert ref() is None and key not in ep._ACCEPTED_PLAN_RECORDS and id(reduced.plan) in ep._ACCEPTED_PLAN_RECORDS
        print("Minor A evicted unreachable registration; retained live plan")
    finally: client.drop_database(db.name)

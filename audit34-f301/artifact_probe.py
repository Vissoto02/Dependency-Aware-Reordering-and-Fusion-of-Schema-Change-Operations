"""Reconcile archived and reproduced evidence without writing to either."""
from collections import Counter, defaultdict
import csv
import json
import random
from pathlib import Path
from benchmarks import workload_generator as g

root=Path(__file__).resolve().parent
old=root.parent/"mongodb-optimizer"/"results"/"phase_3_4b_smoke"
new=root/"smoke"
def read(d,name):
    return json.loads((d/(name+".json")).read_text())
def audit(d):
    raw=read(d,"raw_observations")
    planner=read(d,"p1_planner_observations")
    boundary=read(d,"boundary_observations")
    explains=read(d,"explain_diagnostics")
    manifests=read(d,"workload_manifests")
    env=read(d,"environment_metadata")
    for file,rows,key in (("raw_observations",raw,"run_id"),("p1_planner_observations",planner,"observation_id"),("boundary_observations",boundary,"control_id")):
        with (d/(file+".csv")).open(newline="") as f:
            csvrows=list(csv.DictReader(f))
        assert len(csvrows)==len(rows)==len({r[key] for r in rows})
        for a,b in zip(rows,csvrows):
            assert set(a)==set(b)
            for k in a:
                assert b[k]==("" if a[k] is None else str(a[k])),(k,a[k],b[k])
    assert len({(x["workload_id"],x["requested_config"]) for x in explains})==21
    assert len(raw)==63 and sum(r["is_warmup"] for r in raw)==21 and len(planner)==9 and len(boundary)==6
    assert sum(b["fault_injected"] for b in boundary)==1
    assert all(b["actual_config"]=="C2" and b["fallback_used"] for b in boundary if b["fault_injected"])
    assert (env["python_version"],env["pymongo_version"],env["mongodb_version"])==("3.13.2","4.20.2","8.0.38")
    groups=defaultdict(list)
    pk={(p["workload_id"],p["is_warmup"],p["repetition_index"]):p for p in planner}
    max_err=0
    for r in raw:
        k=(r["workload_id"],r["is_warmup"],r["repetition_index"])
        groups[k].append(r)
        assert r["correctness_verified"] and r["initial_reset_verified"] and r["independent_oracle_verified"] and r["b1_differential_verified"] and r["write_concern_acknowledged"]
        assert not r["fallback_used"] and r["requested_config"]==r["actual_config"]
        assert r["docs_matched"]==r["wire_reply_docs_matched"] and r["docs_modified"]==r["wire_reply_docs_modified"]
        assert r["logical_sco_count"]==r["actual_sco_count"]
        assert r["actual_client_api_call_count"]==r["planned_client_call_count"]
        assert r["planned_update_entry_count"]==r["actual_wire_update_entry_count"]==r["native_modifier_entry_count"]+r["pipeline_update_entry_count"]==r["wire_entries_clean_succeeded"]
        assert r["wire_update_command_attempts"]==r["wire_update_command_clean_write_success"]==r["wire_update_command_succeeded"]
        err=abs(sum(r[k] for k in ("planning_time_ms","preflight_read_time_ms","execution_time_ms"))-r["end_to_end_time_ms"])
        max_err=max(max_err,err)
        if r["requested_config"]=="P1":
            assert pk[k]["prefix_ready_planning_time_ms"]==r["planning_time_ms"] and pk[k]["explicit_dag_planning_time_ms"]==r["p1_alt_planning_time_ms"]
    assert max_err<0.000002
    earlier=0
    for (wid,warm,rep),rows in groups.items():
        rows.sort(key=lambda x:x["execution_order_position"])
        ix=next(i for i,m in enumerate(manifests) if m["spec"]["workload_id"]==wid)
        cfg=env["runner_config"]
        order=cfg["configs"].copy()
        random.Random(f"{cfg['ordering_seed']}:{ix}:{0 if warm else 1}").shuffle(order)
        order=order[rep:]+order[:rep]
        assert len(rows)==7 and [x["requested_config"] for x in rows]==order
        earlier+=order.index("B1")
    for m in manifests:
        w=g.load_workload_bson_bundle(d/"datasets"/(m["spec"]["workload_id"]+".bson"))
        assert (w.script_fingerprint,w.dataset_fingerprint,w.workload_fingerprint)==g._compute_canonical_fingerprints(w.database_name,w.copy_logical_schema(),w.operations,w.copy_initial_docs_by_coll(),w.spec)
    deviations=[(r["workload_id"],r["requested_config"],r["docs_modified"],r["explain_n_would_modify"]) for r in raw if not r["is_warmup"] and r["docs_modified"]!=r["explain_n_would_modify"]]
    print(d.name,"earlier than matched B1",earlier,"timing residual",max_err,"actual vs initial-state explain",deviations[:2],"boundary",dict(Counter(b["status"] for b in boundary)))
    assert read(d,"summary_report")["counts"]["measured_correctness_verified"]==42
    return raw,env
a,e=audit(old)
b,f=audit(new)
diff={k for x,y in zip(a,b) for k in x if x[k]!=y[k]}
assert diff <= {"experiment_id","planning_time_ms","end_to_end_time_ms","execution_time_ms","preflight_read_time_ms","p1_alt_planning_time_ms"},diff
assert read(old,"workload_manifests")==read(new,"workload_manifests")
assert e["benchmarks_sha256"]==f["benchmarks_sha256"] and e["src_sha256"]==f["src_sha256"]
print("matching manifests, source digests and stable raw columns",len(a[0])-len(diff),"of",len(a[0]))

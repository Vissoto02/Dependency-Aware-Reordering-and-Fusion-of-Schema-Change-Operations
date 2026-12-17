import json,csv,tempfile
from pathlib import Path
from bson import BSON
from benchmarks import workload_generator as g
root=Path(__file__).resolve().parent
out=root/"smoke"
get=lambda name: json.loads((out/(name+".json")).read_text())
rows=get("raw_observations"); ps=get("p1_planner_observations"); bounds=get("boundary_observations"); explain=get("explain_diagnostics")
assert len({x["run_id"] for x in rows})==63 and sum(x["is_warmup"] for x in rows)==21 and sum(x["correctness_verified"] and not x["is_warmup"] for x in rows)==42
assert len(ps)==9 and all(x["representations_equivalent"] for x in ps) and len(bounds)==7 and len(explain)==21
assert all(abs(sum(x[k] for k in ("planning_time_ms","execution_time_ms","preflight_read_time_ms"))-x["end_to_end_time_ms"])<2e-6 for x in rows)
for folder in (out,root/"failure",*root.glob("uncertain-*")):
    recs=json.loads((folder/"raw_observations.json").read_text())
    last={}
    for line in (folder/"observations_journal.jsonl").read_text().splitlines():
        x=json.loads(line)["record"];last[x["run_id"]]=x
    assert list(last.values())==recs
    with (folder/"raw_observations.csv").open(newline="") as f:
        for actual,saved in zip(recs,csv.DictReader(f),strict=True):
            assert all(saved[k]==("" if v is None else str(v)) for k,v in actual.items())
paths=list((out/"datasets").glob("*.bson"))
assert len(paths)==6
for p in paths:g.verify_workload_bundle_consistency(p)
print("63 rows, 21 warmups, 42 measured correct, 9 equivalent pairs, 7 boundaries, 21 explain reports, 6 verified pairs; journals, exports and timing agree")
with tempfile.TemporaryDirectory(dir=root) as d:
    p=next(p for p in paths if "EMPTY" in p.name)
    m=json.loads(p.with_suffix(".manifest.json").read_text())
    assert m["spec"]["requested_doc_count"]==0
    m["spec"]["requested_doc_count"]=False
    f=Path(d)/"edited.manifest.json";f.write_text(json.dumps(m))
    try:g.verify_workload_bundle_consistency(p,f)
    except ValueError:print("manifest rejected boolean count")
    else:raise AssertionError("manifest accepted false as integer document count zero")

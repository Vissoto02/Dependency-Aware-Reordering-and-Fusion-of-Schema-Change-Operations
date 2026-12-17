"""Offline generator, provenance, sizing, and feasibility checks."""
from collections import Counter
from dataclasses import replace
from itertools import combinations
from pathlib import Path
import struct
import tempfile
import tracemalloc
from bson import BSON, Binary, Int64, Decimal128, Timestamp, ObjectId
from benchmarks import workload_generator as g

root = Path(__file__).resolve().parent
base = g.build_smoke_workload_specs()[1]
def fp(w):
    return w.script_fingerprint, w.dataset_fingerprint, w.workload_fingerprint
def fields(op):
    if isinstance(op,g.AddAttrOp):
        return {op.attribute}
    if isinstance(op,g.RenameFeatureOp):
        return {op.source_attribute, op.target_attribute}
    return set(op.attributes)
for family in g.WorkloadFamily:
    spec = replace(base,family=family)
    w = g.generate_benchmark_workload(spec)
    m = w.actual_metrics
    ops = w.operations
    docs = w.copy_initial_docs_by_coll()
    sch = w.copy_logical_schema()
    assert fp(w) == fp(g.generate_benchmark_workload(spec))
    g.LogicalSchemaValidator().validate_and_snapshot_sequence(sch,ops)
    edges = same = 0
    for a,b in combinations(ops,2):
        if a.collection == b.collection:
            same += 1
            edges += bool(fields(a) & fields(b))
    denom = len(ops)*(len(ops)-1)//2
    assert (edges,denom,same) == (m.actual_dag_edge_count,m.actual_dependency_denominator,m.intra_collection_dependency_denominator)
    assert (round(edges/denom,6),round(edges/same,6) if same else 0)==(m.actual_dependency_density,m.intra_collection_dependency_density)
    counts = Counter(g._encode_op_typed(o)["kind"] for o in ops)
    assert all(m.actual_op_family_counts[k] == counts[k] for k in ("ADD","DELETE","RENAME","CAST"))
    assert m.actual_doc_counts_by_coll == {c:len(rows) for c,rows in docs.items()}
    assert m.actual_initial_field_counts == {c:len(v.fields) for c,v in sch.collections.items()}
    widths = [len(o.attributes) if hasattr(o,"attributes") else 1 for o in ops]
    assert max(widths) == m.actual_max_multi_attr_width and sum(x>1 for x in widths) == m.actual_multi_attr_op_count
    print(family.name,len(ops),edges,denom,same,m.actual_dependency_density)
w = g.generate_benchmark_workload(base)
ds = g.generate_benchmark_workload(replace(base,dataset_seed=777))
ws = g.generate_benchmark_workload(replace(base,workload_seed=877))
assert ds.script_fingerprint == w.script_fingerprint and ds.dataset_fingerprint != w.dataset_fingerprint
assert ws.script_fingerprint != w.script_fingerprint and ws.dataset_fingerprint == w.dataset_fingerprint
sch, docs = w.copy_logical_schema(), w.copy_initial_docs_by_coll()
coll = next(iter(docs))
typed = [1,Int64(1),True,-0.0,0.0,{"a":1,"b":2},{"b":2,"a":1},[1,2],[2,1],None]
def fingerprints(docs,ops):
    return g._compute_canonical_fingerprints(w.database_name,sch,ops,docs,base)
data_hashes, script_hashes = set(),set()
with tempfile.TemporaryDirectory(dir=root) as d:
    for value in typed:
        docs[coll][0]["audit_field"] = value
        ops = [g.AddAttrOp(coll,"new",None,value)]
        script,dataset,combined = fingerprints(docs,ops)
        data_hashes.add(dataset)
        script_hashes.add(script)
        u=g.GeneratedWorkload(spec=base,database_name=w.database_name,logical_schema=sch,operations=ops,
            initial_docs_by_coll=docs,actual_metrics=w.actual_metrics,script_fingerprint=script,
            dataset_fingerprint=dataset,workload_fingerprint=combined)
        path,_=g.save_workload_bson_bundle(u,d)
        loaded=g.load_workload_bson_bundle(path)
        assert BSON.encode(loaded.copy_initial_docs_by_coll()[coll][0])==BSON.encode(docs[coll][0])
        assert BSON.encode({"v":loaded.operations[0].default_value})==BSON.encode({"v":value})
    del docs[coll][0]["audit_field"]
    assert len(data_hashes | {fingerprints(docs,ops)[1]})==len(typed)+1 and len(script_hashes)==len(typed)
    raw=BSON(path.read_bytes()).decode()
    raw["initial_docs_by_coll"][coll][0]["audit_field"]=42
    path.write_bytes(BSON.encode(raw))
    replay=g.load_workload_bson_bundle(path)
    assert replay.dataset_fingerprint==dataset and fingerprints(replay.copy_initial_docs_by_coll(),ops)[1]!=dataset
    print("altered bundle accepted with original fingerprint")
    for name,typ in [("bin",Binary(b"xy",2)),("dec",Decimal128("12.50")),("ts",Timestamp(5,4)),("oid",ObjectId())]:
        docs[coll][0][name]=typ
    ops=[g.AddAttrOp(coll,"audit_obj",None,{"x":[1]})]
    script,dataset,combined=fingerprints(docs,ops)
    u=g.GeneratedWorkload(spec=base,database_name=w.database_name,logical_schema=sch,operations=ops,
        initial_docs_by_coll=docs,actual_metrics=w.actual_metrics,script_fingerprint=script,
        dataset_fingerprint=dataset,workload_fingerprint=combined)
    path,_=g.save_workload_bson_bundle(u,d)
    assert BSON.encode(g.load_workload_bson_bundle(path).copy_initial_docs_by_coll()[coll][0])==BSON.encode(docs[coll][0])
    u.copy_operations()[0].default_value["x"].append(2)
    assert u.script_fingerprint!=fingerprints(docs,u.operations)[0]
    print("copy_operations changed source script while identifier stayed fixed")

    scaled=replace(base,workload_id="scale",requested_doc_count=260,requested_payload_string_bytes=65536,requested_extra_payload_fields=1)
    tracemalloc.start()
    large=g.generate_benchmark_workload(scaled)
    path,_=g.save_workload_bson_bundle(large,d)
    restored=g.load_workload_bson_bundle(path)
    actual=fingerprints(restored.copy_initial_docs_by_coll(),restored.operations)
    assert actual[:2]==fp(large)[:2]
    size=path.stat().st_size
    with path.open("rb") as f:
        assert struct.unpack("<i", f.read(4))[0]==size and size>16*1024*1024
    peak=tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    print("single BSON file bytes / traced peak",size,peak)

# Same shape as the recovered passing live B2 split test, smaller aggregate.
big="a"*8_500_000
pairs=[o for i in range(2) for o in (g.AddAttrOp(coll,f"pad_{i}",g.DataType.STRING,big),g.DeleteFeatureOp(coll,f"pad_{i}"))]
state,reason=g._classify_feasibility(base,sch,pairs,docs)
assert state=="exceeds_server_limit"
print("four sequential bounded entries rejected for all configs:",reason)

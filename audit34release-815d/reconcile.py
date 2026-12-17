import json, tempfile, uuid
from pathlib import Path
from pymongo import MongoClient
from bson import BSON,Int64,Binary
from src.bson_equivalence import decode_raw_bson_document
from benchmarks import workload_generator as g,runner as r
root=Path(__file__).resolve().parent
value={"ordered":{"b":Int64(1),"a":True},"list":[-0.0,Binary(b"xy",2)]}
encoded=BSON.encode(value)
for raw in (bytes(encoded),bytearray(encoded),memoryview(encoded)):
    assert BSON.encode(decode_raw_bson_document(raw))==encoded
with MongoClient() as client:
    db=client["audit_final_"+uuid.uuid4().hex]
    assert db.name not in client.list_database_names()
    try:
        spec=g.WorkloadSpec.create(workload_id="uncertain",family=g.WorkloadFamily.SMALL_OVERHEAD,database_name=db.name,dataset_seed=1,workload_seed=2,requested_collection_count=1,requested_doc_count=1)
        schema=g.LogicalSchema.from_dict(db.name,{"c":{"pad":g.DataType.STRING,"num":g.DataType.INT}})
        docs={"c":[{"_id":0,"pad":"P"*16777140,"num":42}]}
        ops=[g.CastAttrOp("c",("num",),g.DataType.STRING)]
        met=g._compute_workload_actual_metrics(spec,schema,ops,docs)
        a,b,c=g._compute_canonical_fingerprints(db.name,schema,ops,docs,spec)
        w=g.GeneratedWorkload(spec=spec,database_name=db.name,logical_schema=schema,operations=ops,initial_docs_by_coll=docs,actual_metrics=met,script_fingerprint=a,dataset_fingerprint=b,workload_fingerprint=c)
        folder=root/("uncertain-"+uuid.uuid4().hex[:6])
        cfg=r.BenchmarkRunConfig(database_name=db.name,warmup_repetitions=0,measured_repetitions=1,collect_explain_diagnostics=False,include_fault_injected_fallback_control=False,save_workload_bson_bundles=False,output_dir=str(folder))
        res=r.BenchmarkRunner(cfg).run([w])
        assert len(res.raw_observations)==7 and all(x.correctness_verified for x in res.raw_observations)
        assert sum(x.matched_comparison_eligible for x in res.raw_observations)==7
        assert all(not x.static_matched_comparison_eligible for x in res.raw_observations)
        assert res.workload_manifests[0]["observed_feasibility"]["observed_matched_comparison_eligible"]
        assert json.loads((folder/"summary_report.json").read_text())["counts"]["measured_matched_eligible"]==7
        print("uncertain static",met.feasibility_status,"observed matched",res.workload_manifests[0]["observed_feasibility"]["observed_matched_comparison_eligible"],"raw matched",sum(x.matched_comparison_eligible for x in res.raw_observations),"summary matched",json.loads((folder/"summary_report.json").read_text())["counts"]["measured_matched_eligible"])
    finally: client.drop_database(db.name)

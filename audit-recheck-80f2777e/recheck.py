"""Targeted Phase 3.1R independent controls; uses one disposable collection."""
from dataclasses import replace
from datetime import datetime, timezone
from struct import pack
from uuid import uuid4
from unittest.mock import patch

from bson import BSON, Binary, Decimal128, Int64, ObjectId, Timestamp
from bson.datetime_ms import DatetimeMS
from pymongo import MongoClient
from foundation import (Add, Delete, OMITTED, T, S, V, I, snap, verify, doc,
                        build_dependency_graph, DependencyAnalysisError, gen)
from live import Trace, SequentialExecutor, ExperimentalFusionExecutor, C, plan_configuration, execute_configuration, schedule_operations
from src.bson_equivalence import (decode_raw_bson_document as decode, compare_final_states as compare,
                                  assert_complete_migration_states as strict, compare_logical_schemas,
                                  read_collection_documents, BsonOracleError)


def rejects(fn, exc=ValueError):
    try:
        fn()
    except exc:
        return
    raise AssertionError("expected rejection")


s = S.from_dict("db", {"c":{"x":T.INT}})
for dtype, a, b in [(None, OMITTED, None), (T.INT, OMITTED, 0), (T.DOUBLE, 1, 1.0)]:
    op, sub = [Add("c","v",dtype,v) for v in (a,b)]
    graph = build_dependency_graph([op],s)
    for make in [lambda x:x, lambda x:I.from_operation(0,x)]:
        verify(graph,[make(op)])
        rejects(lambda:verify(graph,[make(sub)]), DependencyAnalysisError)
print("F1 all 12 raw/indexed controls pass")

state = {"A":[{"_id":1}],"B":[{"_id":"b","v":[True]}]}
ls = S.from_dict("db",{"A":{},"B":{"v":T.LIST}})
def full(left=state,right=state,**kw):
    args = dict(left_docs_by_coll=left,right_docs_by_coll=right,initial_docs_by_coll=state,
                touched_fields_by_coll={"A":{"v"}},left_schema=ls,right_schema=ls)
    args.update(kw)
    return strict(**args)
assert full(target_collections=iter(state)).complete_migration_verified
for wrong in [{"A":state["A"]},{**state,"extra":[]},{**state,"B":[]},
              {**state,"B":[{"_id":"new","v":[True]}]},
              {**state,"B":[{"_id":"b","v":[1]}]}]:
    rejects(lambda:full(wrong,wrong), AssertionError)
assert not compare(left_docs_by_coll=state,right_docs_by_coll=state).complete_migration_verified
rejects(lambda:full(left_schema=None),AssertionError)
assert compare_logical_schemas(ls,ls,target_collections=iter(["absent"]))
other=S.from_dict("db",{"A":{},"B":{"v":T.STRING}})
rejects(lambda:full(right_schema=other),AssertionError)
print("F7 strict with skipped B schema mismatch",full(right_schema=other,target_collections=iter(["A"])))
kwargs = dict(left_docs_by_coll={"A":state["A"]},right_docs_by_coll={"A":state["A"]},
              initial_docs_by_coll={"A":state["A"]},touched_fields_by_coll={},left_schema=ls,right_schema=ls)
print("F7 strict explicitly requested B with all B documents absent",strict(**kwargs,target_collections=["A","B"]))

o=ObjectId()
raw_input={"list":[o]}
occ=V().validate_and_snapshot_sequence(s,[Add("c","v",T.MAP,raw_input)])[0][0]
expected=BSON.encode({"v":raw_input})
raw_input["list"].clear()
occ.operation_snapshot.default_value["list"][0].__init__()
assert BSON.encode({"v":occ.to_operation().default_value})==expected
fields=["x"]
d=I(0,replace(snap(Delete("c","x")),attributes=fields))
kept=V().validate_and_snapshot_sequence(s,[d])[0][0]
fields.clear()
assert kept.to_operation().attributes==("x",)
cycle=[];cycle.append(cycle)
rejects(lambda:replace(snap(Add("c","v",T.LIST,[])),default_value=cycle))
occ.operation_snapshot.default_value["list"].__init__([42])
assert occ.to_operation().default_value=={"list":[42]}
print("F5 previously accepted original changed through accessor to",occ.to_operation().default_value)

control={"v":[{"$ref":"c","$id":1},-0.0,Int64(1),None,True,4,o,Decimal128("2.30"),
              Timestamp(2,7),datetime(1950,1,1,tzinfo=timezone.utc),"s",Binary(b"ab",128),b"z"]}
assert BSON.encode(decode(BSON.encode(control)))==BSON.encode(control)
el=b"\x10k\x00"+pack("<i",4)
for bad in [doc(b"\x06k\x00"),doc(b"\x0ek\x00"+pack("<i",2)+b"a\x00"),
            doc(b"\x03v\x00"+doc(el,el)),doc(b"\x04v\x00"+doc(el)),
            doc(b"\x10z\x00\x01"),doc(b"\x02z\x00"+pack("<i",3)+b"a\x00"),
            doc(b"\x03z\x00"+pack("<i",200)),doc(b"\x08k\x00\x07")]:
    rejects(lambda:decode(bad),BsonOracleError)
malformed=doc(b"\x05b\x00"+pack("<i",5)+b"\x02"+pack("<i",17)+b"x")
print("F4 inconsistent subtype 2 lengths accepted",decode(malformed))
trace=Trace()
with MongoClient("mongodb://127.0.0.1:27017",event_listeners=[trace],serverSelectionTimeoutMS=3000) as client:
    db=client.sco_research_dev
    col=db.create_collection("audit31r_"+uuid4().hex)
    try:
        c=col.name
        col.insert_one({"_id":1,"b":Binary(b"xy",2)})
        b=read_collection_documents(db,c)[0]["b"]
        print("F4 stored subtype 2 expected 7879 actual",bytes(b).hex(),"subtype",b.subtype)
        sc=S.from_dict(db.name,{c:{}})
        given=[Add(c,"out",T.INT,1)]
        wrong=schedule_operations([Add(c,"out",T.INT,2)],sc)
        cfg=C.E_DAG_REORDER_CONSOLIDATION
        p=plan_configuration(cfg,given,sc)
        tampered=replace(p,batches=(replace(p.batches[0],upsert=not p.batches[0].upsert),))
        for method,value in [("schedule_operations",wrong),("plan_configuration",tampered)]:
            trace.commands.clear()
            with patch("src.feasibility_configs."+method,return_value=value):
                rejects(lambda:execute_configuration(db,cfg,given,sc),DependencyAnalysisError)
            assert not trace.writes()
        class SubId(ObjectId): pass
        engines=[lambda ops:SequentialExecutor(db).execute(sc,ops),
                 lambda ops:ExperimentalFusionExecutor(db).execute(ops,initial_schema=sc),
                 lambda ops:ExperimentalFusionExecutor(db).execute(ops)]
        engines.extend(lambda ops,mode=mode:execute_configuration(db,mode,ops,sc) for mode in C)
        for tail in [Add(c,"b1","Bogus",None),Add(c,"b2",T.MAP,{"x":SubId()}),
                     Add(c,"b3",T.IDENTIFIER,SubId()),Add(c,"b4",T.LIST,[Decimal128("1")])]:
            rejects(lambda:gen(tail))
            for engine in engines:
                trace.commands.clear()
                rejects(lambda:engine(given+[tail]))
                assert not trace.writes()
        assert "out" not in col.find_one()
        col.insert_one({"_id":2,"utc":DatetimeMS(253402300800000)})
        rejects(lambda:read_collection_documents(db,c),BsonOracleError)
        print("F4 stored year 10000 BSON datetime rejected; F2 two faults and F6 32 invalid tails zero writes")
    finally:
        col.drop()
    assert col.name not in db.list_collection_names()

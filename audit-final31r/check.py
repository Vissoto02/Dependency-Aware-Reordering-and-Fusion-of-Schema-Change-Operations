"""Release checks for the four counterexamples only."""
from datetime import datetime, timezone
from struct import pack
from uuid import uuid4
from pymongo import MongoClient
from bson import Binary, BSON
from bson.datetime_ms import DatetimeMS
from foundation import S, V, Add, T, doc
from src.bson_equivalence import (
    compare_complete_migration_states as complete, compare_bson_values as compare,
    read_collection_documents, decode_raw_bson_document, BsonOracleError,
)

state = {"A":[{"_id":1}], "B":[{"_id":"b","v":[True]}]}
schema = S.from_dict("db",{"A":{},"B":{"v":T.LIST}})
different = S.from_dict("db",{"A":{},"B":{"v":T.STRING}})
for docs, right, targets, expected in [
    (state,schema,["A","B"],True), (state,schema,None,True),
    ({"A":state["A"]},schema,["A","B"],False), (state,different,["A"],False),
]:
    r = complete(left_docs_by_coll=docs,right_docs_by_coll=docs,initial_docs_by_coll=docs,
                 left_schema=schema,right_schema=right,touched_fields_by_coll={},
                 target_collections=iter(targets) if targets else None)
    assert (r.equivalent,r.complete_migration_verified)==(expected,expected)
print("completeness: 2 positive, 2 negative")

def rejected(fn, expected):
    try: fn()
    except expected: return
    raise AssertionError("operation should have failed")

for outer, data in [(5,pack("<i",17)+b"x"),(5,pack("<i",0)+b"x"),(4,pack("<i",-1)),(2,b"ab")]:
    raw=doc(b"\x05b\x00"+pack("<i",outer)+b"\x02"+data)
    rejected(lambda:decode_raw_bson_document(raw),BsonOracleError)
ms=[253402300800000,-2**63,2**63-1,2**53+1]
with MongoClient(serverSelectionTimeoutMS=3000) as client:
    db=client.sco_research_dev
    col=db.create_collection("audit_final_"+uuid4().hex)
    try:
        col.insert_one({"_id":1,"v":[DatetimeMS(n) for n in ms],"b":[Binary(b"xy",2),Binary(b"",2)]})
        [stored]=read_collection_documents(db,col.name)
        assert [int(x) for x in stored["v"]]==ms
        assert [(b.subtype,bytes(b).hex()) for b in stored["b"]]==[(2,"7879"),(2,"")]
        for n in ms:
            assert compare(DatetimeMS(n),DatetimeMS(n-1 if n>0 else n+1))
        assert not compare(datetime(1969,12,31,23,59,59,999000,tzinfo=timezone.utc),DatetimeMS(-1))
    finally:
        col.drop()
    assert col.name not in db.list_collection_names()
print("wire payloads, exact dates, one-ms differences and cleanup passed")

value={"outer":[{"inner":[3,4]}]}
occ=V().validate_and_snapshot_sequence(schema,[Add("A","cfg",T.MAP,value)])[0][0]
snap=occ.operation_snapshot
def check():
    for op in (occ.to_operation(),occ.to_execution_operation()):
        assert BSON.encode({"cfg":op.default_value})==BSON.encode({"cfg":value})
for root in (snap.default_value,occ.resolved_default_value):
    for obj,arg,slot in [(root["outer"][0]["inner"],[42],"_items"),(root["outer"][0],[("bad",1)],"_entries")]:
        rejected(lambda:obj.__init__(arg),AttributeError)
        rejected(lambda:delattr(obj,slot),AttributeError)
        check()
for fn in [lambda:snap.__init__("DELETE","A",attributes=("cfg",)),lambda:occ.__init__(1,snap),
           lambda:delattr(snap,"default_value"),lambda:delattr(occ,"resolved_default_value")]:
    rejected(fn,AttributeError)
    check()
print("all 12 container/dataclass mutations blocked; original and resolved BSON intact")

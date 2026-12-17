"""Independent small observations of the typed snapshot, validation and BSON contracts."""
from datetime import datetime, timedelta, timezone
from dataclasses import replace
from struct import pack
from bson import BSON, ObjectId, Binary, Timestamp, Decimal128, Int64
from src.bson_equivalence import (compare_bson_values as cmp, canonical_id_key as ik,
    compare_collections, compare_final_states, compare_logical_schemas, scan_raw_bson_no_duplicate_keys,
    BsonOracleError)
from src.operations import AddAttrOp as Add, DeleteFeatureOp as Delete, OMITTED
from src.types import DataType as T, resolve_add_default, thaw_bson_value
from src.schema import LogicalSchema as S, LogicalSchemaValidator as V
from src.occurrences import IndexedOccurrence as I, capture_operation_snapshot as snap
from src.dependency import (build_dependency_graph, verify_dependency_order_preserved as verify,
    DependencyAnalysisError)
from src.feasibility_configs import FeasibilityConfig as C, plan_configuration
from src.generator import generate_mongodb_operation as gen
from src.fusion_feasibility import build_fused_pipeline


def outcome(fn):
    try: fn()
    except Exception as exc: return type(exc).__name__
    return "accepted"


def doc(*elems):
    body=b"".join(elems)
    return pack("<i",5+len(body))+body+b"\x00"


def run():
    s=S.from_dict("audit",{"c":{"x":T.INT}})
    add=lambda decl,val: Add("c","v",decl,val)
    typed=[(add(T.INT,True),add(T.INT,1)),(add(T.INT,1),add(T.INT,Int64(1))),
           (add(T.DOUBLE,1),add(T.DOUBLE,1.0)),(add(T.DOUBLE,0.),add(T.DOUBLE,-0.)),
           (add(T.MAP,{"z":0,"a":1}),add(T.MAP,{"a":1,"z":0})),(add(None,OMITTED),add(None,None)),
           (add(T.INTEGER,1),add(T.INT,1)),(Add("c","v"),Add("d","v")),
           (Add("c","v"),Add("c","v",for_all=True)),(Add("c","v"),Add("c","v",selector_variations=("1",)))]
    assert all(snap(a)!=snap(b) for a,b in typed)
    for decl,original,substitute in [(None,OMITTED,None),(T.DOUBLE,1,1.0),(T.INT,OMITTED,0)]:
        op,sub=add(decl,original),add(decl,substitute)
        g=build_dependency_graph([op],s)
        print("raw input / changed input verification",decl,outcome(lambda:verify(g,[op])),
              outcome(lambda:verify(g,[sub])), "indexed changed",outcome(lambda:verify(g,[I.from_operation(0,sub)])))
    objs={"a":[{"v":1}]}
    original=add(T.MAP,objs)
    captured=V().validate_and_snapshot_sequence(s,[original])[0][0]
    p=plan_configuration(C.E_DAG_REORDER_CONSOLIDATION,[original],s)
    objs["a"][0]["v"]=4
    detached=captured.to_operation(); detached.default_value["a"][0]["v"]=3
    thaw=thaw_bson_value(captured.operation_snapshot.default_value); thaw["a"].clear()
    assert captured.to_operation().default_value=={"a":[{"v":1}]}
    cmd=p.batches[0].update_spec[0]["$addFields"]["v"]["$literal"]
    assert cmd=={"a":[{"v":1}]}
    cmd["a"].clear()
    verify(p.graph,p.planned_occurrences)
    print("mutated command passes occurrence check",cmd, p.planned_occurrences[0].to_operation().default_value)
    frozen=captured.operation_snapshot.default_value
    print("mapping/array accessor assignment",outcome(lambda:frozen.__setitem__("a",1)),
          outcome(lambda:frozen["a"].__setitem__(0,1)))
    # Preconstructed typed occurrences are also accepted by the public validator.
    fields=["x"]
    pre=I(0,replace(snap(Delete("c","x")),attributes=fields))
    kept,_=V().validate_and_snapshot_sequence(s,[pre])
    fields[0]="changed"
    print("preindexed metadata alias",kept[0].to_operation().attributes)
    oid=ObjectId("1234567890abcdef12345678")
    oidocc=V().validate_and_snapshot_sequence(s,[add(T.LIST,[oid])])[0][0]
    exposed=oidocc.operation_snapshot.default_value[0]
    print("accessor ObjectId reinitialization",outcome(lambda:exposed.__init__("abcdef1234567890abcdef12")),
          str(oidocc.to_operation().default_value[0]),"caller object",str(oid))

    class MyInt(int): pass
    class MyOid(ObjectId): pass
    for v in [-(2**31),2**31-1]:
        assert BSON.encode({"v":resolve_add_default(T.INT,v)})[4]==0x10
    for v in [-(2**31)-1,2**31,True,Int64(1),MyInt(1)]:
        assert outcome(lambda:resolve_add_default(T.INT,v))=="ValueError"
    for v in [1.25,0,-0.0]:
        assert BSON.encode({"v":resolve_add_default(T.DOUBLE,v)})==BSON.encode({"v":float(v)})
    for v in [float("nan"),float("-inf"),float("inf"),10**400,10**5000]:
        print("double rejection",type(v).__name__,outcome(lambda:V().validate_and_snapshot_sequence(s,[add(T.DOUBLE,v)])))
    shared=[{"a":1}]
    allowed=[2**40,-2**63,2**63-1,Int64(1),shared,shared]
    result=V().validate_and_snapshot_sequence(s,[add(T.LIST,allowed)])[0][0].to_operation().default_value
    assert BSON.encode({"v":result})==BSON.encode({"v":allowed}) and result[-2] is not result[-1]
    direct=[];direct.append(direct)
    indirect={};indirect["again"]=[indirect]
    for bad in [[2**63],[-2**63-1],[object()],["\ud800"],[{"a\0b":1}],[{"\ud800":1}],direct,[indirect]]:
        assert outcome(lambda:V().validate_and_snapshot_sequence(s,[add(T.LIST,bad)])) in ("ValueError","SchemaValidationError")
    deep=0
    for _ in range(32):deep=[deep]
    assert outcome(lambda:V().validate_and_snapshot_sequence(s,[add(T.LIST,deep)]))=="accepted"
    for bad in [direct,[indirect],[deep]]:
        assert outcome(lambda:snap(add(T.LIST,bad)))=="ValueError"
    for decl in [T.LIST,T.SET,T.TUPLE]:
        assert resolve_add_default(decl,["b","a"])==["b","a"]
        for invalid in [{"a"},("a",)]:assert outcome(lambda:resolve_add_default(decl,invalid))=="ValueError"
    for v in [None, OMITTED, Timestamp(1,1)]:
        print("timestamp ADD",repr(v),outcome(lambda:V().validate_and_snapshot_sequence(s,[add(T.TIMESTAMP,v)])))
    for decl,v in [(T.IDENTIFIER,MyOid()),(T.MAP,{"id":MyOid()}),(T.MAP,{"d":Decimal128("1.00")}),
                   ("Bogus",None),("Int",1)]:
        op=add(decl,v)
        print("domain",decl,type(v).__name__,"native",outcome(lambda:gen(op)),"validated",
              outcome(lambda:V().validate_and_snapshot_sequence(s,[op])),"A",outcome(lambda:plan_configuration(C.A_B1_SEQUENTIAL,[op],s)))

    dt=datetime(1960,1,1,0,0,0,123456,tzinfo=timezone.utc)
    for a,b in [(True,1),(1,Int64(1)),(Int64(1),1.),(+0.,-0.),(oid,str(oid)),
                (Decimal128("1.0"),Decimal128("1.00")),(Binary(b"x",1),Binary(b"x",2)),
                (Binary(b"x",0),b"y"),(Timestamp(2,3),Timestamp(2,4)),(Timestamp(2,3),Timestamp(1,3)),
                (dt,dt+timedelta(milliseconds=1)),([1,2],[2,1]),([{"a":[True]}],[{"a":[1]}]),
                ({"x":None},{}),({"x":{"a":1,"b":2}},{"x":{"b":2,"a":1}})]:
        assert cmp(a,b,embedded=False)
    for a,b in [(Binary(b"x",0),b"x"),(dt,dt.astimezone(timezone(timedelta(hours=8)))),
                (dt,dt.replace(microsecond=123000)),({"q":1,"z":2},{"z":2,"q":1})]:
        assert not cmp(a,b,embedded=False)
    for v in [oid,"id",1,Int64(1),{"b":0,"a":[1]}]:assert ik(v)==BSON.encode({"_id":v})
    assert ik(1)!=ik(Int64(1)) and ik({"b":1,"a":2})!=ik({"a":2,"b":1})
    assert outcome(lambda:ik([1]))=="BsonOracleError"
    elem=b"\x10q\0"+pack("<i",1)
    for wrap in [lambda x:x,lambda x:doc(b"\x03n\0"+x),lambda x:doc(b"\x04l\0"+doc(b"\x030\0"+x))]:
        assert outcome(lambda:scan_raw_bson_no_duplicate_keys(wrap(doc(elem,elem))))=="BsonOracleError"
    for kind,payload,decoded in [(b"\x06",b"",None),(b"\x0e",pack("<i",2)+b"s\0","s")]:
        raw=doc(kind+b"k\0"+payload)
        scan_raw_bson_no_duplicate_keys(raw)
        assert not cmp(BSON(raw).decode(),{"k":decoded})
        print("excluded wire tag accepted after scan + decode",kind.hex())
    assert outcome(lambda:cmp(float("nan"),float("nan")))=="BsonOracleError"
    state={"A":[{"_id":1,"x":0}],"B":[{"_id":2,"x":{"a":True,"b":2}}]}
    for corruption in [{},{"x":None},{"x":{"a":1,"b":2}},{"x":{"b":2,"a":True}},{"x":{"a":True,"b":2},"new":1}]:
        wrong={"A":state["A"],"B":[{"_id":2,**corruption}]}
        def rep(touches):
            return compare_final_states(left_docs_by_coll=wrong,right_docs_by_coll=wrong,
                                        initial_docs_by_coll=state,touched_fields_by_coll=touches).equivalent
        assert not rep({"A":{"x"},"B":set()})
        assert rep({"A":{"x"}})
    for wrong in [{"A":state["A"]},{**state,"Z":[] }]:
        print("both finals changed collection set vs initial",compare_final_states(
            left_docs_by_coll=wrong,right_docs_by_coll=wrong,initial_docs_by_coll=state,touched_fields_by_coll={"A":{"x"},"B":set()}).equivalent)
    wrong=S.from_dict("audit",{"c":{"x":T.DOUBLE}})
    print("generator targets, identical schemas",compare_logical_schemas(s,s,target_collections=iter(["c"])))
    print("target absent both, diff schemas",compare_logical_schemas(s,wrong,target_collections=("absent",)))
    print("only one schema supplied",compare_final_states(left_docs_by_coll=state,right_docs_by_coll=state,left_schema=s).equivalent)
    assert compare_collections([{"_id":1}],[{"_id":Int64(1)}],collection_name="c")
    assert compare_collections([{"_id":1}],[],collection_name="c")
    assert compare_logical_schemas(s,wrong)
    print("foundation checks completed")


if __name__=="__main__":run()

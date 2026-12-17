"""Local MongoDB correctness checks. Explicitly create and drop only UUID-named audit collections."""
from contextlib import ExitStack
from dataclasses import replace
from uuid import uuid4
from unittest.mock import patch
from bson import BSON, Binary, Int64, ObjectId, Timestamp, Decimal128
from pymongo import MongoClient, monitoring
from pymongo.errors import PyMongoError
from bson.codec_options import CodecOptions
from bson.raw_bson import RawBSONDocument
from src.operations import AddAttrOp as Add, DeleteFeatureOp as Delete, CastAttrOp as Cast, RenameFeatureOp as Rename
from src.types import DataType as T
from src.occurrences import IndexedOccurrence as I
from src.schema import LogicalSchema as S
from src.scheduler import schedule_operations
from src.dependency import DependencyAnalysisError
from src.executor import SequentialExecutor
from src.feasibility_configs import FeasibilityConfig as C, execute_configuration, plan_configuration
from src.fusion_feasibility import ExperimentalFusionExecutor
from src.bson_equivalence import read_collection_documents, compare_collections


class Trace(monitoring.CommandListener):
    def __init__(self):
        self.commands=[]
    def started(self,event):
        self.commands.append((event.command_name,event.command))
    def succeeded(self,event): pass
    def failed(self,event): pass
    def writes(self):
        return [command for name,command in self.commands if name in {"update","insert","delete","bulkWrite","findAndModify"}]


def run():
    trace=Trace()
    created=[]
    with MongoClient("mongodb://127.0.0.1:27017",event_listeners=[trace],serverSelectionTimeoutMS=3000) as client:
        db=client.sco_research_dev
        with ExitStack() as stack:
            def create():
                coll=db.create_collection("audit31_"+uuid4().hex)
                created.append(coll.name)
                stack.callback(coll.drop)
                return coll

            base=[{"_id":{"k":"A","n":1},"dst":"keep"},{"_id":"missing"},
                  {"_id":Int64(13),"src":None},{"_id":ObjectId(),"src":"new","dst":"old"}]
            carried={"one":Int64(1),"one32":1,"a.b":Binary(b"p",0),
                     "$stray":{"z":-0.0,"a":[False,Timestamp(1,2),Decimal128("2.00")]}}
            literal={"z":[2**40,Int64(3),1,True,"$value"],"a":{}}
            for cfg in C:
                col,aux=create(),create()
                init=[{**d,**carried,"i":"3","j":"4","trash1":2,"trash2":3} for d in base]
                col.insert_many(init);aux.insert_one({"_id":1})
                s=S.from_dict(db.name,{col.name:dict.fromkeys(["src","i","j","trash1","trash2","repeat"],T.STRING),aux.name:{}})
                same=Cast(col.name,("i","j"),T.INT)
                same_del=Delete(col.name,"repeat")
                ops=[same,Add(aux.name,"tag",T.STRING,"$v"),same,Rename(col.name,"src","dst"),
                     Delete(col.name,("trash1","trash2")),same_del,Add(col.name,"repeat"),same_del,
                     Add(col.name,"literal",T.MAP,literal)]
                trace.commands.clear()
                res=execute_configuration(db,cfg,ops,s)
                wire=[(cmd["update"],u["u"],u.get("upsert",False)) for cmd in trace.writes() for u in cmd["updates"]]
                planned=[(b.collection,b.update_spec,b.upsert) for b in res.plan.batches]
                assert BSON.encode({"p":wire})==BSON.encode({"p":planned})
                assert sorted(o.original_index for o in res.plan.planned_occurrences)==list(range(len(ops)))
                expected=[]
                for d,dst in zip(base,["keep",None,None,"new"]):
                    out={"_id":d["_id"],**carried,"i":3,"j":4,"literal":literal}
                    if d["_id"]!="missing":out["dst"]=dst
                    expected.append(out)
                actual=read_collection_documents(db,col.name)
                # Independent per-element BSON bytes: normalize root field order only.
                def root(doc):
                    return BSON.encode({k:doc[k] for k in sorted(doc)})
                assert sorted(map(root,actual))==sorted(map(root,expected))
                assert not compare_collections(actual,expected,collection_name=col.name)
                assert aux.find_one()=={"_id":1,"tag":"$v"}
                assert {k:v.data_type for k,v in res.plan.final_schema.collections[col.name].fields.items()}=={
                    "dst":T.STRING,"i":T.INT,"j":T.INT,"literal":T.MAP}
                print("native/plan wire match, independent BSON final",cfg.name,len(wire))
                trace.commands.clear()
                empty=execute_configuration(db,cfg,[],s)
                assert empty.plan.final_schema==s and not empty.plan.batches and not trace.writes()
            col=create()
            col.insert_one({"_id":1,"a":"5"})
            c=col.name
            s=S.from_dict(db.name,{c:{"a":T.STRING}})
            engines={cfg.name:(lambda ops,cfg=cfg:execute_configuration(db,cfg,ops,s)) for cfg in C}
            engines["direct B1"]=lambda ops:SequentialExecutor(db).execute(s,ops)
            engines["direct fusion"]=lambda ops:ExperimentalFusionExecutor(db).execute(ops,initial_schema=s)
            bad=[Add(c,n,T.INT,1) for n in [""," "," a","a ","x\0","\ud800","_id","a.b","$a"]]
            bad += [Add(n,"attr",T.INT,1) for n in [""," "," z","z ","x\0","\ud800","*"]]
            bad += [Add(c,"x",for_all=True),Add(c,"x",selector_variations=("v",)),object(),
                    Add(c,"x",T.DOUBLE,10**400),Add(c,"x",T.LIST,[2**63]),
                    Add(c,"x",T.MAP,{"key":object()}),Cast(c,"a",T.TIMESTAMP)]
            cnt=0
            for run_one in engines.values():
                for op in bad:
                    trace.commands.clear()
                    try:run_one([Add(c,"prefix",T.INT,1),op])
                    except (ValueError,TypeError): pass
                    else: raise AssertionError("invalid tail accepted")
                    assert not trace.writes()
                    cnt+=1
            print("invalid-tail zero write trials",cnt)
            empty_coll=create()
            se=S.from_dict(db.name,{empty_coll.name:{}})
            trace.commands.clear()
            try:execute_configuration(db,C.C_G2_GROUPING_FUSION,[Add(empty_coll.name,"x")],se)
            except ValueError:pass
            else:raise AssertionError("empty target admitted")
            print("empty-target preflight", [k for k,_ in trace.commands],len(trace.writes()))
            # Feed a corrupt returned candidate into the E planner's ordinary final guard.
            # Use two independent ADDs and one mandatory ADD/CAST edge.
            op=[Add(c,"k",T.INT,1),Add(c,"m",T.INT,2),Cast(c,"k",T.STRING)]
            reference=schedule_operations(op,s)
            a,b,z=reference.original_occurrences
            bads=[[a,b],[a,b,b],[a,b,I(7,z.operation_snapshot)],
                  [I(0,b.operation_snapshot),I(1,a.operation_snapshot),z],
                  [I.from_operation(0,Add(c,"k",T.INT,7)),b,z],[z,b,a]]
            for badset in bads:
                trace.commands.clear()
                with patch("src.feasibility_configs.schedule_operations",return_value=replace(reference,scheduled_occurrences=tuple(badset))):
                    try:execute_configuration(db,C.E_DAG_REORDER_CONSOLIDATION,op,s)
                    except ValueError:pass
                    else:raise AssertionError("invalid candidate accepted")
                assert not trace.writes()
            for guard in ["verify_dependency_order_preserved","verify_dependency_order_graph_free"]:
                trace.commands.clear()
                with patch("src.scheduler."+guard,side_effect=DependencyAnalysisError("audit injected guard failure")):
                    try:execute_configuration(db,C.E_DAG_REORDER_CONSOLIDATION,op,s)
                    except DependencyAnalysisError as exc: assert "audit injected" in str(exc)
                    else:raise AssertionError("guard swallowed")
                assert not trace.writes()
            print("6 invalid candidate outputs, 2 injected scheduler guards: zero writes")
            # Check a legal ordered embedded-document literal with BSON DBRef-shaped keys.
            ref={"$ref":"names","$id":"a"}
            execute_configuration(db,C.A_B1_SEQUENTIAL,[Add(c,"v",T.MAP,ref)],s)
            raw=db.get_collection(c,codec_options=CodecOptions(document_class=RawBSONDocument)).find_one().raw
            print("MAP exact BSON value present",BSON.encode(ref) in raw)
            actual=read_collection_documents(db,c)
            try: compare_collections(actual,[{"_id":1,"a":"5","v":ref}],collection_name=c)
            except ValueError as exc:print("MAP oracle result",type(actual[0]["v"]).__name__,str(exc))
            else:print("MAP oracle completed")
        assert not set(db.list_collection_names()).intersection(created)
        print("owned collections removed",len(created))


if __name__=="__main__":run()

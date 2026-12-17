from bson import BSON
from benchmarks import runner as r,workload_generator as g
sch=g.LogicalSchema.from_dict("audit",{"a":{"old":g.DataType.STRING,"keep":g.DataType.STRING}})
docs=[{"_id":i,"old":"d"*800,"keep":"x"} for i in range(64)]
docs.append({"_id":64,"old":"d","keep":"x"*640})
ops=[g.DeleteFeatureOp("a","old"),g.AddAttrOp("a","new",g.DataType.STRING,"q"*440)]
b=r.measure_plan_build(r.MigrationConfig.C2,ops,sch)
print("65 docs, bound 1024, projected",g._evaluate_plan_persistence_boundaries({"a":docs},b.plan,max_bson_size=1024,pipeline_intermediate_warn_bytes=10000),"actual persisted bytes",len(BSON.encode({"_id":64,"keep":"x"*640,"new":"q"*440})))
assert g._evaluate_plan_persistence_boundaries({"a":docs},b.plan,max_bson_size=1024,pipeline_intermediate_warn_bytes=10000)[0]=="uncertain"

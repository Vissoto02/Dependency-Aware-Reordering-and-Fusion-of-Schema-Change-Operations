"""Audit-only compatibility adapter. Uses the prior audit's fixtures and reference policies."""
from collections import Counter
from itertools import permutations
from random import Random
import schedule_probe as prev
from bson import BSON
from src.dependency import (analyze_pair_dependency, compute_footprint, verify_dependency_order_graph_free,
                            verify_dependency_order_preserved, DependencyAnalysisError)
from src.feasibility_configs import FeasibilityConfig, plan_configuration
from src.schema import LogicalSchema, LogicalSchemaValidator
from src.scheduler import schedule_operations
from src.operations import AddAttrOp as Add, CastAttrOp as Cast, RenameFeatureOp as Rename, DeleteFeatureOp as Delete
from src.types import DataType as T


def check(schema, ops):
    result = schedule_operations(ops, schema)
    assert not result.fell_back_to_original
    g = result.graph
    touched, families = [prev.touches(op) for op in ops], [prev.family(op) for op in ops]
    expected_edges = {(i,j) for j, y in enumerate(ops) for i,x in enumerate(ops[:j])
                      if x.collection == y.collection and touched[i] & touched[j]}
    assert expected_edges == {(e.source_index, e.target_index) for e in g.edges}
    assert all(fp.read_set <= fp.write_set == fp.touched_fields for fp in g.footprints)
    buckets = {}
    for i, op in enumerate(ops):
        buckets.setdefault(op.collection, []).append(i)
    order, c4 = [], []
    for bucket in buckets.values():
        c4 += prev.roll(bucket, families, touched)
        work, last = list(bucket), None
        while work:
            ready = prev.prefix_ready(work, touched)
            assert ready == {j for j in work if not any((i,j) in expected_edges for i in work)}
            pick = min(ready) if last is None else min(ready, key=lambda i:(families[i]!=last,families[i]=="rename",i))
            order.append(pick)
            last = families[pick]
            work.remove(pick)
    assert order == [x.original_index for x in result.scheduled_occurrences]
    assert result.reordered_op_count == sum(i!=v for i,v in enumerate(order))
    final = LogicalSchemaValidator().validate_and_apply_sequence(schema, ops)
    for indices in [order,c4]:
        candidate = tuple(g.occurrences[i] for i in indices)
        verify_dependency_order_preserved(g,candidate)
        verify_dependency_order_graph_free(g.occurrences,candidate)
        assert LogicalSchemaValidator().validate_and_apply_sequence(schema,candidate) == final
    p1 = plan_configuration(FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION,ops,schema)
    emitted = [(b.collection,b.upsert,b.update_spec) for b in p1.batches]
    assert BSON.encode({"p":emitted}) == BSON.encode({"p":prev.pipelines(order,ops)})
    return sum(len(s) for _,_,s in emitted), sum(len(s) for _,_,s in prev.pipelines(c4,ops))


def matrix():
    rows = ["WX WU WRU WRX WRU", "WN WX WRX WRN WR", "WAN WAX WRAX WRAN WRA",
            "WAX WAU WRAU WRAX WRAU", "WA WAX WRAX WRA WRA"]
    symbols=dict(RAW="R",WAR="A",WAW="W",SCHEMA_CREATE_USE="U",SCHEMA_REMOVE_CREATE="N",SCHEMA_COLLISION="X")
    def roles(i):
        other=f"z{i}"
        return [compute_footprint(i,op) for op in [Add("C","x"),Delete("C","x"),Rename("C","x",other),
                                                     Rename("C",other,"x"),Cast("C","x",T.INT)]]
    for i,a in enumerate(roles(0)):
        for j,b in enumerate(roles(1)):
            edge=analyze_pair_dependency(a,b)
            assert {symbols[k.value] for k in edge.categories}==set(rows[i].split()[j])
    print("25 exact role classifications")


if __name__ == "__main__":
    matrix()
    schema=LogicalSchema.from_dict("audit",{"C":dict.fromkeys(("a","c","d1"),T.INT),"U":{}})
    rn,add=Rename("C","a","b"), Add("C","x",T.INT,1)
    k1=[Delete("C","d1"),rn,add,Cast("C","b",T.INT)]
    k2=[rn,add,Cast("C","b",T.INT),Rename("C","c","d"),Add("C","y"),Cast("C","d",T.INT)]
    for name,ops in [("empty",[]),("K1",k1),("K2",k2)]:
        print(name,check(schema,ops))
    for name,spec,ops in prev.fixture_cases():
        print(name,check(LogicalSchema.from_dict("audit",spec),ops))
    counts=Counter()
    for seed in range(20):
        rnd=Random(seed)
        for _ in range(40):
            p,c=check(*prev.random_case(rnd))
            counts["tie" if p==c else "p1 fewer" if p<c else "c4 fewer"]+=1
    print("800",counts)
    cast=Cast("C","a",T.INT)
    delete=Delete("C","a")
    for ops in [[cast,cast],[cast,Add("U","x"),cast],[delete,Add("C","a"),delete]]:
        check(schema,ops)
        res=schedule_operations(ops,schema)
        print("alias", [x.original_index for x in res.scheduled_occurrences], res.reordered_op_count)
    # Blocked-middle chain plus independent occurrence. Explicit and graph-free checkers
    # must accept exactly the four interleavings with the three dependent indices ordered.
    chain=[Cast("C","a",T.INT),Cast("C",("a","c"),T.INT),Cast("C","c",T.INT),Add("U","x")]
    g=schedule_operations(chain,schema).graph
    valid=0
    for p in permutations(range(4)):
        candidate=[g.occurrences[i] for i in p]
        expected=p.index(0)<p.index(1)<p.index(2)
        for verify in [lambda:verify_dependency_order_preserved(g,candidate),
                       lambda:verify_dependency_order_graph_free(g.occurrences,candidate)]:
            try: verify()
            except DependencyAnalysisError: assert not expected
            else: assert expected
        valid+=expected
    print("blocked-middle",valid,"of 24")

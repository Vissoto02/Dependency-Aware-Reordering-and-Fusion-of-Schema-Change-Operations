"""Disposable, in-memory differential check. Run with mongodb-optimizer on PYTHONPATH."""
from itertools import groupby
from random import Random
from collections import Counter
from dataclasses import replace
import ast
from pathlib import Path

from bson import BSON, Int64
from bson.errors import InvalidDocument
from src.operations import AddAttrOp as Add, DeleteFeatureOp as Delete, CastAttrOp as Cast, RenameFeatureOp as Rename
from src.schema import LogicalSchema, LogicalSchemaValidator
from src.types import DataType as T, resolve_add_default
from src.scheduler import schedule_operations
from src.dependency import analyze_pair_dependency, compute_footprint, verify_dependency_order_preserved
from src.fusion_feasibility import build_fused_pipeline
from src.stage_consolidation import consolidate_pipeline_stages
from src.grouping import stable_group_by_collection


def touches(op):
    if isinstance(op, Add):
        return {op.attribute}
    if isinstance(op, Rename):
        return {op.source_attribute, op.target_attribute}
    return set(op.attributes)


def family(op):
    return "rename" if isinstance(op, Rename) else "unset" if isinstance(op, Delete) else "set"


def prefix_ready(work, fields):
    prefix, ready = set(), set()
    for i in work:
        if fields[i].isdisjoint(prefix):
            ready.add(i)
        prefix.update(fields[i])
    return ready


def sparse_preds(ops, fields):
    last, preds = {}, []
    for i, op in enumerate(ops):
        keys = [(op.collection, f) for f in fields[i]]
        preds.append({last[k] for k in keys if k in last})
        for k in keys:
            last[k] = i
    return preds


def roll(work, fam, fields):
    out = []
    while work:
        seed, *tail = work
        out.append(seed)
        if fam[seed] == "rename":
            work = tail
            continue
        blocked, deferred = set(), []
        for i in tail:
            if fam[i] == fam[seed] and fields[i].isdisjoint(blocked):
                out.append(i)
            else:
                deferred.append(i)
                blocked.update(fields[i])
        work = deferred
    return out


def pipelines(order, ops):
    result = []
    for c, indexes in groupby(order, key=lambda i: ops[i].collection):
        plan, _ = build_fused_pipeline([ops[i] for i in indexes])
        stages = consolidate_pipeline_stages(plan.per_operation_translations).stages_after
        result.append((c, plan.upsert, stages))
    return result


def compare(schema, ops):
    actual = schedule_operations(ops, schema)
    assert not actual.fell_back_to_original
    by_id = {id(op): i for i, op in enumerate(ops)}
    oracle = [by_id[id(op)] for op in actual.scheduled_operations]
    fields = [touches(op) for op in ops]
    fam = [family(op) for op in ops]
    sparse = sparse_preds(ops, fields)
    full = [set() for _ in ops]
    for edge in actual.graph.edges:
        full[edge.target_index].add(edge.source_index)
    buckets = {}
    for i, op in enumerate(ops):
        buckets.setdefault(op.collection, []).append(i)
    output, c4 = [], []
    for bucket in buckets.values():
        c4.extend(roll(bucket, fam, fields))
        work, active = list(bucket), None
        while work:
            remaining = set(work)
            ready = prefix_ready(work, fields)
            assert ready == {i for i in work if full[i].isdisjoint(remaining)}
            assert ready == {i for i in work if sparse[i].isdisjoint(remaining)}
            chosen = min(ready) if active is None else min(
                ready, key=lambda i: (fam[i] != active, fam[i] == "rename", i))
            output.append(chosen)
            work.remove(chosen)
            active = fam[chosen]
    assert output == oracle
    for indexes in [output, c4]:
        reordered = [ops[i] for i in indexes]
        assert LogicalSchemaValidator().validate_and_apply_sequence(schema, reordered) == actual.final_schema
        verify_dependency_order_preserved(actual.graph, reordered)
    p1_plan, c4_plan = pipelines(output, ops), pipelines(c4, ops)
    assert BSON.encode({"p": p1_plan}) == BSON.encode({"p": pipelines(oracle, ops)})
    return output, c4, sum(len(x[2]) for x in p1_plan), sum(len(x[2]) for x in c4_plan)


def random_case(rng):
    all_fields = list("abcdefgh")
    cols = list("ABC")[:rng.randint(1, 3)]
    spec = {c: {f: T.INT for f in rng.sample(all_fields, rng.randint(0, 8))} for c in cols}
    schema = LogicalSchema.from_dict("audit", spec)
    ops = []
    for _ in range(rng.randint(1, 24)):
        c = rng.choice(cols)
        used, free = sorted(spec[c]), sorted(set(all_fields) - spec[c].keys())
        choices = ([Add] if free else []) + ([Delete, Cast] if used else []) + ([Rename] if used and free else [])
        kind = rng.choice(choices)
        if kind is Add:
            f = rng.choice(free)
            op = Add(c, f, T.INT, 1)
            spec[c][f] = T.INT
        elif kind is Rename:
            src, dst = rng.choice(used), rng.choice(free)
            op = Rename(c, src, dst)
            spec[c][dst] = spec[c].pop(src)
        else:
            fs = tuple(rng.sample(used, rng.randint(1, min(3, len(used)))))
            if kind is Delete:
                op = Delete(c, fs)
                for f in fs:
                    del spec[c][f]
            else:
                target = rng.choice([T.INT, T.STRING, T.DOUBLE])
                op = Cast(c, fs, target)
                spec[c].update(dict.fromkeys(fs, target))
        ops.append(op)
    return schema, ops


def fixture_cases():
    # Read the literal fixture expressions from the reviewed repository, without
    # invoking test fixtures, opening MongoDB, or replacing any production paths.
    root = Path(__file__).resolve().parents[1] / "mongodb-optimizer"
    scope = {"__builtins__": {}, "DataType": T, **{cls.__name__: cls for cls in (Add, Delete, Cast, Rename)}}

    def value(expr):
        return eval(compile(ast.Expression(expr), "<reviewed fixture literal>", "eval"), scope)

    tests = ast.parse((root / "tests/test_reordering_integration.py").read_text(encoding="utf-8"))
    for call in ast.walk(tests):
        if isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == "run_all_five_configs":
            yield f"integration line {call.lineno}", value(call.args[3]), value(call.args[4])
    demo = ast.parse((root / "scripts/demo_reordering_feasibility.py").read_text(encoding="utf-8"))
    body = next(n.body for n in demo.body if isinstance(n, ast.FunctionDef) and n.name == "main")
    schema = next(n.value for n in body if isinstance(n, ast.Assign) and isinstance(n.targets[0], ast.Name)
                  and n.targets[0].id == "schema_spec")
    ops = next(n.value for n in body if isinstance(n, ast.AnnAssign) and n.target.id == "ops_tpl")
    yield "demo", value(schema), value(ops)


def check_matrix():
    # One common field x, with independent names for the two other rename ends.
    # Rows/columns A, D, rename-source, rename-destination, CAST.
    expected = [
        ["WX", "WU", "WRU", "WRX", "WRU"],
        ["WN", "WX", "WRX", "WRN", "WR"],
        ["WAN", "WAX", "WRAX", "WRAN", "WRA"],
        ["WAX", "WAU", "WRAU", "WRAX", "WRAU"],
        ["WA", "WAX", "WRAX", "WRA", "WRA"],
    ]
    abbrev = dict(RAW="R", WAR="A", WAW="W", SCHEMA_CREATE_USE="U",
                  SCHEMA_REMOVE_CREATE="N", SCHEMA_COLLISION="X")

    def footprints(index):
        other = f"other{index}"
        ops = [Add("C", "x"), Delete("C", "x"), Rename("C", "x", other),
               Rename("C", other, "x"), Cast("C", "x", T.INT)]
        return [compute_footprint(index, op) for op in ops]

    for i, left in enumerate(footprints(0)):
        for j, right in enumerate(footprints(1)):
            for corrected in [False, True]:
                a, b = left, right
                wanted = set(expected[i][j])
                if corrected:
                    if isinstance(a.operation, Rename):
                        a = replace(a, read_set=a.write_set)
                    if isinstance(b.operation, Rename):
                        b = replace(b, read_set=b.write_set)
                else:
                    if i == 3:
                        wanted.discard("A")
                    if j == 3:
                        wanted.discard("R")
                edge = analyze_pair_dependency(a, b)
                assert {abbrev[k.value] for k in edge.categories} == wanted
    print("25 single-field role overlaps x 2 footprint conventions match matrix")


if __name__ == "__main__":
    check_matrix()
    base = LogicalSchema.from_dict("audit", {"C": dict.fromkeys(["a", "c", "d1"], T.INT), "U": {}})
    rn, add = Rename("C", "a", "b"), Add("C", "x", T.INT, 1)
    k1 = [Delete("C", "d1"), rn, add, Cast("C", "b", T.INT)]
    k2 = [rn, add, Cast("C", "b", T.INT), Rename("C", "c", "d"), Add("C", "y"), Cast("C", "d", T.INT)]
    for name, ops in [("empty", []), ("K1", k1), ("K2", k2)]:
        print(name, compare(base, ops))
    for name, spec, ops in fixture_cases():
        print(name, "P1/C4 stages", compare(LogicalSchema.from_dict("audit", spec), ops)[2:])
    counts = Counter()
    for seed in range(20):
        rng = Random(seed)
        for case in range(40):
            schema, ops = random_case(rng)
            _, _, p1, c4 = compare(schema, ops)
            counts["p1 fewer" if p1 < c4 else "c4 fewer" if c4 < p1 else "tie"] += 1
    print("800 valid random cases, seeds 0..19", dict(counts))
    reused = Cast("C", "a", T.INT)
    alias = [reused, Add("U", "x"), reused]
    print("aliased fallback", schedule_operations(alias, base).fell_back_to_original)
    print("two occurrences, unchanged grouping displacement", stable_group_by_collection([reused, reused], base).reordered_op_count)
    graph = schedule_operations([reused], base).graph
    verify_dependency_order_preserved(graph, [reused, reused])
    print("verifier accepts doubled output for singleton")
    for dtype, default in [(T.LIST, [2**40]), (T.LIST, [2**63]), (T.MAP, {"nested": object()}), (T.INT, Int64(1))]:
        value = resolve_add_default(dtype, default)
        try:
            doc = BSON(BSON.encode({"a": value})).decode()
            print(dtype, str(doc), type(doc["a"][0] if isinstance(doc["a"], list) else doc["a"]).__name__)
        except (InvalidDocument, OverflowError) as exc:
            print(dtype, type(exc).__name__)

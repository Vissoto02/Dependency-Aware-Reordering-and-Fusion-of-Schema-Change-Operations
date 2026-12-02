"""Focused Phase 3.1 foundation unit tests (Tasks B, C, D, E, F; G1–G4)."""

from __future__ import annotations

import math
import struct
from datetime import datetime, timezone

import pytest
from bson import BSON, Binary, Decimal128, Int64, ObjectId, Timestamp

from src.bson_equivalence import (
    BsonOracleError,
    assert_equivalent_states,
    compare_bson_values,
    compare_collections,
    compare_final_states,
    compare_logical_schemas,
    scan_raw_bson_no_duplicate_keys,
)
from src.dependency import (
    DependencyAnalysisError,
    DependencyKind,
    _verify_acyclic,
    analyze_pair_dependency,
    build_dependency_graph,
    compute_footprint,
    verify_dependency_order_graph_free,
    verify_dependency_order_preserved,
    verify_occurrence_sequence,
)
from src.feasibility_configs import FeasibilityConfig, plan_configuration
from src.fusion_feasibility import (
    FusionRejectionError,
    build_fused_pipeline,
    translate_sco_to_pipeline_stages,
)
from src.generator import generate_mongodb_operation
from src.grouping import stable_group_by_collection
from src.occurrences import (
    IndexedOccurrence,
    build_indexed_occurrences,
    capture_operation_snapshot,
    operation_snapshots_equal,
)
from src.operations import (
    OMITTED,
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
)
from src.scheduler import schedule_operations
from src.schema import (
    LogicalSchema,
    LogicalSchemaValidator,
    SchemaValidationError,
    UnsupportedOperationError,
    validate_collection_name,
    validate_top_level_field_name,
)
from src.types import (
    INT32_MAX,
    INT32_MIN,
    INT64_MAX,
    INT64_MIN,
    MAX_DEFAULT_DEPTH,
    DataType,
    FrozenBsonArray,
    FrozenBsonMap,
    resolve_add_default,
)


# ---------------------------------------------------------------------------
# G1 — Occurrence Identity & Exact Operation Snapshot Verification
# ---------------------------------------------------------------------------


def test_g1_repeated_cast_and_interleaved_occurrence_aliasing() -> None:
    schema = LogicalSchema.from_dict(
        "db", {"C": {"a": DataType.STRING}, "U": {"keep": DataType.INT}}
    )
    reused_cast = CastAttrOp("C", ("a",), DataType.INT)
    add_u = AddAttrOp("U", "x", DataType.INT, 1)

    # Identical object repeated identically in same collection
    res_same = stable_group_by_collection([reused_cast, reused_cast], schema)
    assert res_same.reordered_op_count == 0
    assert [o.original_index for o in res_same.grouped_occurrences] == [0, 1]

    # Interleaved reused object across collections: K10 regression test
    alias_ops = [reused_cast, add_u, reused_cast]
    sched = schedule_operations(alias_ops, schema)
    assert sched.fell_back_to_original is False
    assert [o.original_index for o in sched.scheduled_occurrences] == [0, 2, 1]
    assert sched.reordered_op_count == 2  # occurrences 2->pos 1 and 1->pos 2
    verify_dependency_order_preserved(sched.graph, sched.scheduled_occurrences)
    verify_dependency_order_graph_free(
        sched.original_occurrences, sched.scheduled_occurrences
    )

    plan_e = plan_configuration(
        FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION, alias_ops, schema
    )
    assert plan_e.reordered_op_count == 2
    assert [o.original_index for o in plan_e.planned_occurrences] == [0, 2, 1]


def test_g1_occurrence_permutation_and_snapshot_mismatch_rejections() -> None:
    schema = LogicalSchema.from_dict("db", {"u": {"a": DataType.STRING, "b": DataType.STRING}})
    ops = [
        CastAttrOp("u", ("a",), DataType.INT),
        AddAttrOp("u", "c", DataType.INT, 1),
        DeleteFeatureOp("u", ("b",)),
    ]
    graph = build_dependency_graph(ops, schema)
    orig = graph.occurrences

    # Duplicate occurrence index
    with pytest.raises(DependencyAnalysisError, match="Duplicate occurrence index"):
        verify_dependency_order_preserved(graph, [orig[0], orig[0], orig[2]])

    # Missing occurrence index (wrong length & missing index inside bounds)
    with pytest.raises(DependencyAnalysisError, match="length mismatch"):
        verify_dependency_order_preserved(graph, [orig[0], orig[1]])

    with pytest.raises(DependencyAnalysisError, match="Unexpected occurrence index"):
        verify_dependency_order_preserved(
            graph,
            [orig[0], orig[1], IndexedOccurrence(5, orig[2].operation_snapshot)],
        )

    # Swapped contents under unchanged indices 0, 1, 2 (index bijection alone MUST FAIL)
    swapped_snap = IndexedOccurrence(1, orig[0].operation_snapshot)
    with pytest.raises(DependencyAnalysisError, match="snapshot mismatch"):
        verify_dependency_order_preserved(graph, [orig[0], swapped_snap, orig[2]])
    with pytest.raises(DependencyAnalysisError, match="snapshot mismatch"):
        verify_dependency_order_graph_free(orig, [orig[0], swapped_snap, orig[2]])

    # Unindexed doubled raw list against singleton graph must fail (cannot pass id() shortcut)
    reused = CastAttrOp("u", ("a",), DataType.INT)
    singleton_graph = build_dependency_graph([reused], schema)
    with pytest.raises(DependencyAnalysisError, match="expected 1, got 2"):
        verify_dependency_order_preserved(singleton_graph, [reused, reused])

    # Empty migration scripts handled cleanly
    empty_graph = build_dependency_graph([], schema)
    assert empty_graph.node_count == 0
    verify_dependency_order_preserved(empty_graph, [])
    verify_dependency_order_graph_free([], [])
    assert stable_group_by_collection([], schema).reordered_op_count == 0
    assert schedule_operations([], schema).reordered_op_count == 0


def test_g1_operation_snapshot_exact_bson_equality_and_invariant_visibility() -> None:
    # Python == considers these equal, snapshots MUST distinguish all of them
    assert capture_operation_snapshot(AddAttrOp("u", "x", DataType.INT, True)) != (
        capture_operation_snapshot(AddAttrOp("u", "x", DataType.INT, 1))
    )
    assert capture_operation_snapshot(AddAttrOp("u", "x", DataType.DOUBLE, 1)) != (
        capture_operation_snapshot(AddAttrOp("u", "x", DataType.DOUBLE, 1.0))
    )
    assert capture_operation_snapshot(AddAttrOp("u", "x", DataType.INT, 1)) != (
        capture_operation_snapshot(AddAttrOp("u", "x", DataType.INT, Int64(1)))
    )
    assert capture_operation_snapshot(AddAttrOp("u", "x", DataType.DOUBLE, 0.0)) != (
        capture_operation_snapshot(AddAttrOp("u", "x", DataType.DOUBLE, -0.0))
    )
    assert capture_operation_snapshot(
        AddAttrOp("u", "m", DataType.MAP, {"a": 1, "b": 2})
    ) != capture_operation_snapshot(
        AddAttrOp("u", "m", DataType.MAP, {"b": 2, "a": 1})
    )
    assert capture_operation_snapshot(AddAttrOp("u", "s", DataType.STRING, OMITTED)) != (
        capture_operation_snapshot(AddAttrOp("u", "s", DataType.STRING, None))
    )

    # Substituted Bool vs 1 snapshot at same index must be caught
    schema = LogicalSchema.from_dict("db", {"u": {}})
    occ_orig = build_indexed_occurrences([AddAttrOp("u", "x", DataType.INT, 1)])
    occ_bool = (
        IndexedOccurrence.from_operation(0, AddAttrOp("u", "x", DataType.INT, True)),
    )
    with pytest.raises(DependencyAnalysisError, match="snapshot mismatch"):
        verify_occurrence_sequence(occ_orig, occ_bool)

    # Task C5: Invariant failures in verify_dependency_order_preserved MUST NOT fallback silently
    with pytest.raises(DependencyAnalysisError, match="Dependency violation"):
        verify_dependency_order_graph_free(
            build_indexed_occurrences(
                [
                    AddAttrOp("u", "k", DataType.INT, 1),
                    CastAttrOp("u", ("k",), DataType.STRING),
                ]
            ),
            build_indexed_occurrences(
                [
                    AddAttrOp("u", "k", DataType.INT, 1),
                    CastAttrOp("u", ("k",), DataType.STRING),
                ]
            )[::-1],
        )


# ---------------------------------------------------------------------------
# G2 — Dependency Analysis, 25-Role Matrix, and Identifier Validation
# ---------------------------------------------------------------------------


def test_g2_rename_read_set_hazards_and_chains() -> None:
    ren_fp = compute_footprint(0, RenameFeatureOp("u", "src", "dst"))
    assert ren_fp.read_set == frozenset({"src", "dst"})
    assert ren_fp.write_set == frozenset({"src", "dst"})

    # DELETE dst -> RENAME src->dst must include RAW (since RENAME reads dst)
    schema = LogicalSchema.from_dict("db", {"u": {"src": DataType.INT, "dst": DataType.INT}})
    g1 = build_dependency_graph(
        [DeleteFeatureOp("u", ("dst",)), RenameFeatureOp("u", "src", "dst")],
        schema,
    )
    assert len(g1.edges) == 1
    assert DependencyKind.RAW in g1.edges[0].categories
    assert DependencyKind.WAW in g1.edges[0].categories
    assert DependencyKind.SCHEMA_REMOVE_CREATE in g1.edges[0].categories

    # Multi-field overlaps and blocked-middle chain op0(x) -> op1(x,y) -> op2(y)
    schema2 = LogicalSchema.from_dict(
        "db", {"u": {"x": DataType.STRING, "y": DataType.STRING}, "o": {"z": DataType.INT}}
    )
    ops_chain = [
        CastAttrOp("u", ("x",), DataType.INT),
        RenameFeatureOp("u", "x", "x2"),
        AddAttrOp("u", "x", DataType.INT, 0),
        AddAttrOp("o", "k", DataType.INT, 5),  # independent collection
        AddAttrOp("u", "indep", DataType.BOOL, True),  # independent same-collection field
    ]
    g2 = build_dependency_graph(ops_chain, schema2)
    edge_pairs = {(e.source_index, e.target_index) for e in g2.edges}
    assert (0, 1) in edge_pairs and (1, 2) in edge_pairs and (0, 2) in edge_pairs
    # Independent same-coll (4) & diff-coll (3) share zero edges
    assert all(3 not in p and 4 not in p for p in edge_pairs)


def test_g2_all_25_single_shared_field_role_overlaps() -> None:
    # Roles on shared field x (distinct helper names for the other rename endpoints):
    # 0: Add(x), 1: Delete(x), 2: Rename(x -> otherA), 3: Rename(otherB -> x), 4: Cast(x)
    # R=RAW, A=WAR, W=WAW, U=SCHEMA_CREATE_USE, N=SCHEMA_REMOVE_CREATE, X=SCHEMA_COLLISION
    expected = [
        ["WX", "WU", "WRU", "WRX", "WRU"],
        ["WN", "WX", "WRX", "WRN", "WR"],
        ["WAN", "WAX", "WRAX", "WRAN", "WRA"],
        ["WAX", "WAU", "WRAU", "WRAX", "WRAU"],
        ["WA", "WAX", "WRAX", "WRA", "WRA"],
    ]
    # Note: logical adjacency validity differs from edge existence:
    expected_adj_valid = [
        [False, True, True, False, True],
        [True, False, False, True, False],
        [True, False, False, True, False],
        [False, True, True, False, True],
        [False, True, True, False, True],
    ]
    abbrev = {
        "RAW": "R",
        "WAR": "A",
        "WAW": "W",
        "SCHEMA_CREATE_USE": "U",
        "SCHEMA_REMOVE_CREATE": "N",
        "SCHEMA_COLLISION": "X",
    }

    def role_ops(idx: int):
        other = f"other{idx}"
        return [
            AddAttrOp("C", "x", DataType.INT, 1),
            DeleteFeatureOp("C", ("x",)),
            RenameFeatureOp("C", "x", other),
            RenameFeatureOp("C", other, "x"),
            CastAttrOp("C", ("x",), DataType.INT),
        ]

    left_fps = [compute_footprint(0, op) for op in role_ops(0)]
    right_fps = [compute_footprint(1, op) for op in role_ops(1)]
    for i, left in enumerate(left_fps):
        for j, right in enumerate(right_fps):
            edge = analyze_pair_dependency(left, right)
            assert edge is not None
            got_codes = {abbrev[k.value] for k in edge.categories}
            assert got_codes == set(expected[i][j]), f"Mismatch at ({i}, {j})"

            # Separately check logical schema adjacency vs conservative dependency edge
            base_fields: dict[str, DataType] = {}
            if i in (1, 2, 4):
                base_fields["x"] = DataType.STRING
            if i == 3:
                base_fields["other0"] = DataType.STRING
            if j == 3:
                base_fields["other1"] = DataType.STRING
            s = LogicalSchema.from_dict("db", {"C": base_fields})
            validator = LogicalSchemaValidator()
            if expected_adj_valid[i][j]:
                validator.validate_and_apply_sequence(s, [left.operation, right.operation])
            else:
                with pytest.raises(SchemaValidationError):
                    validator.validate_and_apply_sequence(
                        s, [left.operation, right.operation]
                    )


def test_g2_unified_identifier_and_scope_validation() -> None:
    for bad_name in ("", "   ", " lead", "trail ", "a\x00b", "bad\ud800", "$prefix"):
        with pytest.raises(SchemaValidationError):
            validate_top_level_field_name(bad_name)
        with pytest.raises(SchemaValidationError):
            generate_mongodb_operation(AddAttrOp("users", bad_name, DataType.INT, 1))
        with pytest.raises(FusionRejectionError):
            translate_sco_to_pipeline_stages(AddAttrOp("users", bad_name, DataType.INT, 1))

    for bad_coll in ("", "  ", " users", "users ", "c\x00x", "bad\ud800"):
        with pytest.raises(SchemaValidationError):
            validate_collection_name(bad_coll)

    with pytest.raises(UnsupportedOperationError):
        validate_top_level_field_name("_id")
    with pytest.raises(UnsupportedOperationError):
        validate_top_level_field_name("a.b")


# ---------------------------------------------------------------------------
# G3 — Recursive BSON Default Validation & Immutable Snapshots
# ---------------------------------------------------------------------------


def test_g3_int32_double_timestamp_and_nested_int64_policies() -> None:
    # Int32 exact bounds
    assert resolve_add_default(DataType.INTEGER, INT32_MIN) == INT32_MIN
    assert resolve_add_default(DataType.INT, INT32_MAX) == INT32_MAX
    with pytest.raises(ValueError, match="32-bit"):
        resolve_add_default(DataType.INTEGER, INT32_MIN - 1)
    with pytest.raises(ValueError, match="32-bit"):
        resolve_add_default(DataType.INTEGER, INT32_MAX + 1)

    # Reject bool and bson.Int64 on top-level declared Int32
    with pytest.raises(ValueError, match="not bool"):
        resolve_add_default(DataType.INTEGER, True)
    with pytest.raises(ValueError, match="Int64"):
        resolve_add_default(DataType.INT, Int64(1))
    with pytest.raises(ValueError, match="Int64"):
        resolve_add_default(DataType.NUMBER, Int64(42))

    # Float/Double signed-zero & non-finite rejection
    pos_zero = resolve_add_default(DataType.DOUBLE, 0.0)
    neg_zero = resolve_add_default(DataType.DOUBLE, -0.0)
    assert math.copysign(1.0, pos_zero) == 1.0
    assert math.copysign(1.0, neg_zero) == -1.0
    assert type(resolve_add_default(DataType.DOUBLE, 7)) is float
    for bad_dbl in (float("nan"), float("inf"), float("-inf"), True, Int64(1)):
        with pytest.raises(ValueError):
            resolve_add_default(DataType.DOUBLE, bad_dbl)

    # Timestamp policy: explicit None allowed; OMITTED & non-None rejected; CAST rejected
    assert resolve_add_default(DataType.TIMESTAMP, None) is None
    with pytest.raises(ValueError, match="Timestamp"):
        resolve_add_default(DataType.TIMESTAMP, OMITTED)
    with pytest.raises(ValueError, match="Timestamp"):
        resolve_add_default(DataType.TIMESTAMP, Timestamp(10, 1))
    with pytest.raises(UnsupportedOperationError, match="Timestamp"):
        LogicalSchemaValidator().validate_and_apply(
            LogicalSchema.from_dict("db", {"u": {"t": DataType.STRING}}),
            CastAttrOp("u", ("t",), DataType.TIMESTAMP),
        )

    # Nested Int64 accepted; overflow rejected
    res_nested = resolve_add_default(DataType.LIST, [2**40, Int64(-(2**62)), INT64_MAX])
    assert res_nested == [2**40, Int64(-(2**62)), INT64_MAX]
    with pytest.raises(ValueError, match="64-bit"):
        resolve_add_default(DataType.LIST, [2**63])
    with pytest.raises(ValueError, match="64-bit"):
        resolve_add_default(DataType.LIST, [INT64_MIN - 1])


def test_g3_recursive_containers_cycles_depth_set_and_snapshot_isolation() -> None:
    # NUL keys, invalid UTF-8 strings/keys, unsupported nested objects
    with pytest.raises(ValueError, match="NUL"):
        resolve_add_default(DataType.MAP, {"a\x00b": 1})
    with pytest.raises(ValueError, match="UTF-8"):
        resolve_add_default(DataType.MAP, {"k\ud800": 1})
    with pytest.raises(ValueError, match="UTF-8"):
        resolve_add_default(DataType.LIST, ["bad\ud800"])
    with pytest.raises(ValueError, match="UTF-8"):
        resolve_add_default(DataType.STRING, "bad\ud800")
    with pytest.raises(ValueError, match="Unsupported value type"):
        resolve_add_default(DataType.MAP, {"obj": object()})

    # Cycles rejected
    cyc_list: list = []
    cyc_list.append(cyc_list)
    with pytest.raises(ValueError, match="Cyclic"):
        resolve_add_default(DataType.LIST, cyc_list)

    cyc_dict: dict = {}
    cyc_dict["self"] = cyc_dict
    with pytest.raises(ValueError, match="Cyclic"):
        resolve_add_default(DataType.MAP, cyc_dict)

    # Valid repeated non-cyclic child references allowed and isolated cleanly
    child = [1, 2]
    dag_val = resolve_add_default(DataType.MAP, {"first": child, "second": child})
    assert dag_val == {"first": [1, 2], "second": [1, 2]}
    assert dag_val["first"] is not dag_val["second"]
    child.append(999)
    assert dag_val["first"] == [1, 2]

    # Nesting depth limit 32 accepted, 33 rejected
    val_32: object = 1
    for _ in range(MAX_DEFAULT_DEPTH):
        val_32 = [val_32]
    assert isinstance(resolve_add_default(DataType.LIST, val_32), list)
    val_33 = [val_32]
    with pytest.raises(ValueError, match="nesting depth"):
        resolve_add_default(DataType.LIST, val_33)

    # Deterministic SET policy: ordered list allowed, unordered Python set/tuple rejected
    assert resolve_add_default(DataType.SET, ["b", "a"]) == ["b", "a"]
    with pytest.raises(ValueError, match="ordered list"):
        resolve_add_default(DataType.SET, {"a", "b"})
    with pytest.raises(ValueError, match="ordered list"):
        resolve_add_default(DataType.TUPLE, (1, 2))

    # Task E7 caller mutation after validation / snapshot / plan construction
    default = {"items": [1, 2]}
    op = AddAttrOp("u", "meta", DataType.MAP, default)
    schema = LogicalSchema.from_dict("db", {"u": {}})
    validated_occurrences, _ = LogicalSchemaValidator().validate_and_snapshot_sequence(
        schema, [op]
    )
    cmd = generate_mongodb_operation(op)
    fused_plan, _ = build_fused_pipeline([op], initial_schema=schema)

    default["items"].append(3)
    snap_default = validated_occurrences[0].operation_snapshot.default_value
    assert isinstance(snap_default, FrozenBsonMap)
    assert isinstance(snap_default["items"], FrozenBsonArray)
    assert list(snap_default["items"]) == [1, 2]
    assert cmd.update_spec == [{"$addFields": {"meta": {"$literal": {"items": [1, 2]}}}}]
    assert fused_plan.pipeline_stages == [
        {"$addFields": {"meta": {"$literal": {"items": [1, 2]}}}}
    ]


# ---------------------------------------------------------------------------
# G4 — Recursive BSON Correctness Oracle
# ---------------------------------------------------------------------------


def test_g4_bson_oracle_scalar_and_structural_distinctions() -> None:
    oid = ObjectId("650000000000000000000101")
    dt1 = datetime(2026, 5, 1, 12, 0, 0, 123000, tzinfo=timezone.utc)
    dt2 = datetime(2026, 5, 1, 12, 0, 0, 124000, tzinfo=timezone.utc)

    # True vs 1, Int32 vs Int64, Integer vs Double, +0.0 vs -0.0, missing vs null
    assert compare_bson_values(True, 1)
    assert compare_bson_values(5, Int64(5))
    assert compare_bson_values(5, 5.0)
    mm_z = compare_bson_values(0.0, -0.0)
    assert len(mm_z) == 1 and mm_z[0].reason == "signed_zero_mismatch"
    mm_null = compare_bson_values({"_id": 1, "x": None}, {"_id": 1}, embedded=False)
    assert len(mm_null) == 1 and mm_null[0].reason == "missing_vs_null_mismatch"

    # Arrays preserve order; embedded docs preserve key order; outer root ignores key order
    assert compare_bson_values([1, 2], [2, 1])
    assert compare_bson_values({"a": 1, "b": 2}, {"b": 2, "a": 1}, embedded=True)
    assert compare_bson_values(
        {"_id": 1, "a": 1, "b": 2}, {"b": 2, "_id": 1, "a": 1}, embedded=False
    ) == []
    # Embedded doc inside root must still enforce key order
    assert compare_bson_values(
        {"_id": 1, "sub": {"a": 1, "b": 2}},
        {"sub": {"b": 2, "a": 1}, "_id": 1},
        embedded=False,
    )

    # Binary subtypes, Decimal128 precision/BID, Timestamp components, Datetime ms
    assert compare_bson_values(Binary(b"abc", 1), Binary(b"abc", 4))
    assert compare_bson_values(Decimal128("1.0"), Decimal128("1.00"))
    assert compare_bson_values(Timestamp(10, 1), Timestamp(10, 2))
    assert compare_bson_values(dt1, dt2)
    assert compare_bson_values(dt1, dt1) == []
    assert compare_bson_values(oid, str(oid))


def test_g4_ids_untouched_fields_counts_schemas_and_raw_dup_keys() -> None:
    # Embedded document _id alignment & key-order strictness without dict[_id]
    emb_doc_left = [{"_id": {"k1": 1, "k2": 2}, "v": "ok"}]
    emb_doc_right_same = [{"v": "ok", "_id": {"k1": 1, "k2": 2}}]
    emb_doc_right_reord = [{"_id": {"k2": 2, "k1": 1}, "v": "ok"}]
    assert compare_collections(emb_doc_left, emb_doc_right_same, collection_name="c") == []
    assert compare_collections(emb_doc_left, emb_doc_right_reord, collection_name="c")

    # Array _id rejected cleanly
    with pytest.raises(BsonOracleError, match="array"):
        compare_collections([{"_id": [1, 2]}], [{"_id": [1, 2]}], collection_name="c")

    # Different document counts & untouched field symmetric corruption caught
    init = [{"_id": 1, "touched": "1", "untouched": {"a": 1, "b": 2}}]
    corrupted_both = [{"_id": 1, "touched": 1, "untouched": {"b": 2, "a": 1}}]
    mm_untouched = compare_collections(
        corrupted_both,
        corrupted_both,
        collection_name="c",
        initial_docs=init,
        touched_fields={"touched"},
    )
    assert any("untouched_field_mutated" in m.reason for m in mm_untouched)

    # Logical schema difference caught
    s1 = LogicalSchema.from_dict("db", {"c": {"x": DataType.INT}})
    s2 = LogicalSchema.from_dict("db", {"c": {"x": DataType.DOUBLE}})
    assert compare_logical_schemas(s1, s2)
    rep = compare_final_states(
        left_docs_by_coll={"c": [{"_id": 1, "x": 1}]},
        right_docs_by_coll={"c": [{"_id": 1, "x": 1}]},
        left_schema=s1,
        right_schema=s2,
    )
    assert not rep.equivalent

    # Raw BSON duplicate-key scanner detects hand-crafted duplicate keys before decoding
    elem = b"\x10a\x00" + struct.pack("<i", 1) + b"\x10a\x00" + struct.pack("<i", 2)
    dup_raw = struct.pack("<i", 4 + len(elem) + 1) + elem + b"\x00"
    with pytest.raises(BsonOracleError, match="Duplicate BSON key"):
        scan_raw_bson_no_duplicate_keys(dup_raw)
    clean_raw = bytes(BSON.encode({"_id": 1, "sub": {"k": 2}}))
    scan_raw_bson_no_duplicate_keys(clean_raw)

"""Phase 3.1R targeted correctness remediation unit regression tests (F1–F7)."""

from __future__ import annotations

import math
import struct
from dataclasses import replace
from datetime import datetime, timezone
from unittest.mock import patch

import pytest
from bson import BSON, Binary, Decimal128, Int64, ObjectId, Timestamp
from bson.datetime_ms import DatetimeMS

from src.bson_equivalence import (
    BsonOracleError,
    assert_complete_migration_states,
    assert_equivalent_states,
    compare_bson_values,
    compare_collections,
    compare_complete_migration_states,
    compare_final_states,
    compare_logical_schemas,
    decode_raw_bson_document,
    scan_raw_bson_no_duplicate_keys,
)
from src.dependency import (
    DependencyAnalysisError,
    build_dependency_graph,
    verify_dependency_order_preserved,
    verify_occurrence_sequence,
)
from src.feasibility_configs import FeasibilityConfig, plan_configuration
from src.fusion_feasibility import FusionRejectionError, build_fused_pipeline
from src.generator import generate_mongodb_operation
from src.occurrences import (
    IndexedOccurrence,
    OperationSnapshot,
    build_indexed_occurrences,
    capture_operation_snapshot,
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
)
from src.types import (
    INT64_MAX,
    INT64_MIN,
    MAX_DEFAULT_DEPTH,
    DataType,
    FrozenBsonArray,
    FrozenBsonMap,
    resolve_add_default,
    thaw_bson_value,
)


def _wire_doc(*raw_elements: bytes) -> bytes:
    body = b"".join(raw_elements)
    return struct.pack("<i", 5 + len(body)) + body + b"\x00"


# ---------------------------------------------------------------------------
# F1 — Original Typed Provenance vs Resolved Execution Data
# ---------------------------------------------------------------------------


def test_f1_original_provenance_preserved_and_substitutions_rejected() -> None:
    schema = LogicalSchema.from_dict("db", {"c": {"x": DataType.INT}})
    validator = LogicalSchemaValidator()

    pairs = [
        (None, OMITTED, None, None),
        (DataType.INT, OMITTED, 0, 0),
        (DataType.DOUBLE, 1, 1.0, 1.0),
        (DataType.INT, 1, Int64(1), 1),
        (DataType.DOUBLE, 0.0, -0.0, 0.0),
        (DataType.MAP, {"z": 1, "a": 2}, {"a": 2, "z": 1}, {"z": 1, "a": 2}),
        (DataType.INTEGER, 1, 1, 1),  # paired below with distinct DataType check
    ]

    for decl, orig_val, sub_val, expected_resolved in pairs[:-1]:
        op = AddAttrOp("c", "v", decl, orig_val)
        sub = AddAttrOp("c", "v", decl, sub_val)

        validated, _ = validator.validate_and_snapshot_sequence(schema, [op])
        occ = validated[0]
        assert occ.has_resolved_execution_data is True
        # Original raw provenance is preserved verbatim on operation_snapshot / to_operation()
        assert occ.to_operation() == op
        assert occ.operation_snapshot == capture_operation_snapshot(op)
        # Execution operation / resolved_default_value matches deterministic normalization
        exec_op = occ.to_execution_operation()
        assert isinstance(exec_op, AddAttrOp)
        assert exec_op.default_value == expected_resolved
        if type(expected_resolved) is float:
            assert type(exec_op.default_value) is float
            assert math.copysign(1.0, exec_op.default_value) == math.copysign(
                1.0, float(orig_val)
            )

        graph = build_dependency_graph([op], schema, validator=validator)
        # Positive controls: raw original op and derived indexed op both pass
        verify_dependency_order_preserved(graph, [op])
        verify_dependency_order_preserved(graph, [IndexedOccurrence.from_operation(0, op)])

        # Negative controls: substituted values fail even when resolved output matches
        # (Int64(1) is invalid for top-level Int32 and still fails raw snapshot verification)
        with pytest.raises(DependencyAnalysisError):
            verify_dependency_order_preserved(graph, [sub])
        with pytest.raises(DependencyAnalysisError):
            verify_dependency_order_preserved(
                graph, [IndexedOccurrence.from_operation(0, sub)]
            )

    # Exact DataType identity check (DataType.INTEGER vs DataType.INT)
    op_integer = AddAttrOp("c", "v", DataType.INTEGER, 1)
    op_int = AddAttrOp("c", "v", DataType.INT, 1)
    g_int = build_dependency_graph([op_integer], schema, validator=validator)
    verify_dependency_order_preserved(g_int, [op_integer])
    with pytest.raises(DependencyAnalysisError):
        verify_dependency_order_preserved(g_int, [op_int])


def test_f1_caller_supplied_mismatched_resolved_execution_data_rejected() -> None:
    snap = capture_operation_snapshot(AddAttrOp("c", "v", DataType.DOUBLE, 1))
    # Tampered resolved value (e.g. wrong number or wrong Python type int instead of float)
    with pytest.raises(ValueError, match="does not match original"):
        IndexedOccurrence(
            original_index=0,
            operation_snapshot=snap,
            resolved_default_value=2.0,
            has_resolved_execution_data=True,
        )
    with pytest.raises(ValueError, match="does not match original"):
        IndexedOccurrence(
            original_index=0,
            operation_snapshot=snap,
            resolved_default_value=1,  # int instead of resolved float 1.0
            has_resolved_execution_data=True,
        )
    with pytest.raises(ValueError, match="OMITTED"):
        IndexedOccurrence(
            original_index=0,
            operation_snapshot=snap,
            resolved_default_value=1.0,
            has_resolved_execution_data=False,
        )

    # Non-ADD operation cannot carry resolved_default_value
    del_snap = capture_operation_snapshot(DeleteFeatureOp("c", ("x",)))
    with pytest.raises(ValueError, match="does not match original"):
        IndexedOccurrence(
            original_index=0,
            operation_snapshot=del_snap,
            resolved_default_value=None,
            has_resolved_execution_data=True,
        )


# ---------------------------------------------------------------------------
# F2 — Independent Scheduler Verification in feasibility_configs
# ---------------------------------------------------------------------------


def test_f2_plan_configuration_rejects_injected_coherent_wrong_scheduler_result() -> None:
    schema = LogicalSchema.from_dict("db", {"c": {"old": DataType.STRING}})
    original = [AddAttrOp("c", "out", DataType.INT, 1)]
    wrong_sched = schedule_operations([AddAttrOp("c", "out", DataType.INT, 2)], schema)

    with patch("src.feasibility_configs.schedule_operations", return_value=wrong_sched):
        with pytest.raises(DependencyAnalysisError, match="snapshot mismatch"):
            plan_configuration(
                FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION, original, schema
            )


def test_f2_plan_configuration_retains_authoritative_graph_on_graph_swap() -> None:
    schema = LogicalSchema.from_dict(
        "db", {"c": {"a": DataType.STRING, "b": DataType.STRING}}
    )
    ops = [CastAttrOp("c", ("a",), DataType.INT), DeleteFeatureOp("c", ("b",))]
    ref = schedule_operations(ops, schema)
    wrong_graph_sched = schedule_operations([AddAttrOp("c", "other", DataType.INT, 9)], schema)
    # Coherent scheduled_occurrences from original, but hijacked sched.graph/original_occurrences
    hijacked = replace(
        ref,
        graph=wrong_graph_sched.graph,
        original_occurrences=wrong_graph_sched.original_occurrences,
    )
    with patch("src.feasibility_configs.schedule_operations", return_value=hijacked):
        with pytest.raises(DependencyAnalysisError):
            plan_configuration(FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION, ops, schema)


# ---------------------------------------------------------------------------
# F3 — Complete-State & Collection-Specific Untouched-Field Verification
# ---------------------------------------------------------------------------


def test_f3_all_nine_symmetric_corruption_cases_rejected_plus_positive_controls() -> None:
    initial_docs = {
        "A": [{"_id": 1, "x": "1", "keep_a": {"k": 1, "m": 2}}],
        "B": [{"_id": 2, "keep_b": {"a": True, "b": 2}, "arr": [1, 2]}],
    }
    schema_a = LogicalSchema.from_dict("db", {"A": {"x": DataType.INT}, "B": {}})

    # Positive control: A.x modified cleanly, B omitted from touched_fields_by_coll (treated as empty set)
    good_final = {
        "A": [{"_id": 1, "x": 1, "keep_a": {"k": 1, "m": 2}}],
        "B": [{"_id": 2, "keep_b": {"a": True, "b": 2}, "arr": [1, 2]}],
    }
    rep_ok = compare_complete_migration_states(
        left_docs_by_coll=good_final,
        right_docs_by_coll=good_final,
        left_schema=schema_a,
        right_schema=schema_a,
        initial_docs_by_coll=initial_docs,
        touched_fields_by_coll={"A": {"x"}},  # "B" omitted -> verified as empty set
    )
    assert rep_ok.equivalent and rep_ok.complete_migration_verified

    def check_fails(corrupted: dict, touched: dict | None = None) -> None:
        touches = {"A": {"x"}} if touched is None else touched
        rep = compare_final_states(
            left_docs_by_coll=corrupted,
            right_docs_by_coll=corrupted,
            left_schema=schema_a,
            right_schema=schema_a,
            initial_docs_by_coll=initial_docs,
            touched_fields_by_coll=touches,
        )
        assert not rep.equivalent

    # 1. Modify untouched field identically (including when B is absent from touched dict or touched_fields is None!)
    corrupt_1 = {
        "A": good_final["A"],
        "B": [{"_id": 2, "keep_b": {"a": True, "b": 999}, "arr": [1, 2]}],
    }
    check_fails(corrupt_1, {"A": {"x"}})
    check_fails(corrupt_1, {"A": {"x"}, "B": set()})
    assert not compare_final_states(
        left_docs_by_coll=corrupt_1,
        right_docs_by_coll=corrupt_1,
        initial_docs_by_coll=initial_docs,
        touched_fields_by_coll=None,
    ).equivalent

    # Also A.x being touched must NOT exempt B.x from verification
    init_shared_name = {
        "A": [{"_id": 1, "x": "1"}],
        "B": [{"_id": 2, "x": "untouched_b"}],
    }
    corrupt_bx = {
        "A": [{"_id": 1, "x": 1}],
        "B": [{"_id": 2, "x": "tampered_b"}],
    }
    assert not compare_final_states(
        left_docs_by_coll=corrupt_bx,
        right_docs_by_coll=corrupt_bx,
        initial_docs_by_coll=init_shared_name,
        touched_fields_by_coll={"A": {"x"}},
    ).equivalent

    # 2. Remove untouched field identically
    check_fails({"A": good_final["A"], "B": [{"_id": 2, "keep_b": {"a": True, "b": 2}}]})

    # 3. Add unexpected untouched field identically
    check_fails(
        {
            "A": good_final["A"],
            "B": [{"_id": 2, "keep_b": {"a": True, "b": 2}, "arr": [1, 2], "stray": 1}],
        }
    )

    # 4. Change untouched field BSON type identically (True -> 1)
    check_fails(
        {
            "A": good_final["A"],
            "B": [{"_id": 2, "keep_b": {"a": 1, "b": 2}, "arr": [1, 2]}],
        }
    )

    # 5. Reorder nested document keys identically on untouched field
    check_fails(
        {
            "A": good_final["A"],
            "B": [{"_id": 2, "keep_b": {"b": 2, "a": True}, "arr": [1, 2]}],
        }
    )

    # 6. Remove initial collection identically
    check_fails({"A": good_final["A"]})

    # 7. Add unexpected collection (even empty) identically
    check_fails({**good_final, "Z": []})

    # 8. Remove initial document identically
    check_fails({"A": good_final["A"], "B": []})

    # 9. Introduce changed document _id identically (int 2 -> Int64(2))
    check_fails(
        {
            "A": good_final["A"],
            "B": [{"_id": Int64(2), "keep_b": {"a": True, "b": 2}, "arr": [1, 2]}],
        }
    )

    # Document-only comparison explicitly sets complete_migration_verified=False and fails require_complete_verification=True
    doc_only = compare_final_states(
        left_docs_by_coll=good_final, right_docs_by_coll=good_final
    )
    assert doc_only.equivalent and not doc_only.complete_migration_verified
    incomplete_strict = compare_final_states(
        left_docs_by_coll=good_final,
        right_docs_by_coll=good_final,
        require_complete_verification=True,
    )
    assert not incomplete_strict.equivalent


# ---------------------------------------------------------------------------
# F4 — Authoritative Raw BSON Types, DBRef-Shaped Docs & Excluded Wire Tags
# ---------------------------------------------------------------------------


def test_f4_raw_bson_dbref_and_excluded_tags_handled_without_lossy_decoding() -> None:
    dbref_doc = {"$ref": "names", "$id": "a"}
    reord_dbref_doc = {"$id": "a", "$ref": "names"}
    payload_doc = {
        "_id": {"k": "id1", "n": 1},
        "ref_field": dbref_doc,
        "nested": {"inner_ref": dbref_doc, "arr": [dbref_doc, 1]},
        "bin0": Binary(b"raw0", 0),
        "neg_z": -0.0,
        "i64": Int64(7),
        "ts": Timestamp(1700000000, 9),
        "dec": Decimal128("12.30"),
    }
    raw_bytes = bytes(BSON.encode(payload_doc))
    decoded = decode_raw_bson_document(raw_bytes)
    assert type(decoded["ref_field"]) is dict
    assert list(decoded["ref_field"].keys()) == ["$ref", "$id"]
    assert compare_bson_values(decoded, payload_doc, embedded=False) == []

    # Binary subtype 0 equivalence between raw bytes and Binary(bytes, 0)
    assert compare_bson_values(b"raw0", Binary(b"raw0", 0)) == []

    # Reordered nested DBRef keys rejected cleanly
    assert compare_bson_values(dbref_doc, reord_dbref_doc, embedded=True)

    # Excluded raw BSON tags rejected BEFORE decoding: Undefined (0x06), Symbol (0x0e),
    # Regex (0x0b), JSCode (0x0d), MaxKey (0x7f), MinKey (0xff)
    excluded_elems = [
        b"\x06k\x00",
        b"\x0ek\x00" + struct.pack("<i", 2) + b"s\x00",
        b"\x0bk\x00a\x00i\x00",
        b"\x0dk\x00" + struct.pack("<i", 2) + b"x\x00",
        b"\x7fk\x00",
        b"\xffk\x00",
    ]
    for elem in excluded_elems:
        raw_bad = _wire_doc(elem)
        with pytest.raises(BsonOracleError, match="Excluded"):
            scan_raw_bson_no_duplicate_keys(raw_bad)
        with pytest.raises(BsonOracleError, match="Excluded"):
            decode_raw_bson_document(raw_bad)

    # Duplicate keys at root, embedded map, and nested array rejected before decoding
    dup_elem = b"\x10a\x00" + struct.pack("<i", 1) + b"\x10a\x00" + struct.pack("<i", 2)
    for bad in [
        _wire_doc(dup_elem),
        _wire_doc(b"\x03sub\x00" + _wire_doc(dup_elem)),
    ]:
        with pytest.raises(BsonOracleError, match="Duplicate BSON key"):
            scan_raw_bson_no_duplicate_keys(bad)


# ---------------------------------------------------------------------------
# F5 — Snapshot Immutability & Indexed-Input Boundary Hardening
# ---------------------------------------------------------------------------


def test_f5_snapshot_immutability_oid_detach_thaw_and_cyclic_preindexed_guards() -> None:
    schema = LogicalSchema.from_dict("db", {"c": {"x": DataType.INT}})
    validator = LogicalSchemaValidator()

    # Mutable attributes list on caller-constructed indexed DELETE
    fields = ["x"]
    pre_del = IndexedOccurrence(
        0,
        replace(capture_operation_snapshot(DeleteFeatureOp("c", "x")), attributes=fields),
    )
    kept, _ = validator.validate_and_snapshot_sequence(schema, [pre_del])
    fields[0] = "changed"
    assert kept[0].to_operation().attributes == ("x",)

    # Mutable selector_variations list copied & frozen
    vars_list = ["v1"]
    with pytest.raises(SchemaValidationError):
        validator.validate_and_snapshot_sequence(
            schema,
            [
                IndexedOccurrence(
                    0,
                    replace(
                        capture_operation_snapshot(AddAttrOp("c", "y", DataType.INT, 1)),
                        selector_variations=vars_list,
                    ),
                )
            ],
        )
    snap_var = replace(
        capture_operation_snapshot(DeleteFeatureOp("c", "x")),
        selector_variations=vars_list,
    )
    vars_list[0] = "mutated"
    assert snap_var.selector_variations == ("v1",)

    # ObjectId reinitialization on container item & scalar accessor leaves snapshot intact
    oid = ObjectId("1234567890abcdef12345678")
    occ_list = validator.validate_and_snapshot_sequence(
        schema, [AddAttrOp("c", "ids", DataType.LIST, [oid])]
    )[0][0]
    exposed_item = occ_list.operation_snapshot.default_value[0]
    exposed_item.__init__("abcdef1234567890abcdef12")
    assert str(occ_list.to_operation().default_value[0]) == "1234567890abcdef12345678"

    occ_scalar = validator.validate_and_snapshot_sequence(
        schema, [AddAttrOp("c", "id_f", DataType.IDENTIFIER, oid)]
    )[0][0]
    exposed_scalar = occ_scalar.operation_snapshot.default_value
    exposed_scalar.__init__("abcdef1234567890abcdef12")
    assert str(occ_scalar.to_operation().default_value) == "1234567890abcdef12345678"
    oid.__init__("000000000000000000000000")
    assert str(occ_scalar.to_execution_operation().default_value) == "1234567890abcdef12345678"

    # Repeated thawing returns independent mutable values with zero shared state
    raw_nested = {"arr": [{"k": oid}]}
    # restore original oid bytes via fresh ObjectId
    fresh_oid = ObjectId("1234567890abcdef12345678")
    occ_nested = validator.validate_and_snapshot_sequence(
        schema, [AddAttrOp("c", "m", DataType.MAP, {"arr": [{"k": fresh_oid}]})]
    )[0][0]
    t1 = thaw_bson_value(occ_nested.operation_snapshot.default_value)
    t2 = thaw_bson_value(occ_nested.operation_snapshot.default_value)
    t1["arr"][0]["k"] = "tampered"
    assert t2["arr"][0]["k"] == fresh_oid

    # Cyclic default & excessive depth on caller-constructed OperationSnapshot / IndexedOccurrence
    cyclic: list = []
    cyclic.append(cyclic)
    base_list_snap = capture_operation_snapshot(AddAttrOp("c", "l", DataType.LIST, []))
    with pytest.raises(ValueError, match="Cyclic"):
        replace(base_list_snap, default_value=cyclic)

    too_deep: object = 1
    for _ in range(MAX_DEFAULT_DEPTH + 1):
        too_deep = [too_deep]
    with pytest.raises(ValueError, match="nesting depth"):
        replace(base_list_snap, default_value=too_deep)

    # Valid shared non-cyclic sibling container references accepted and isolated cleanly
    child = [1, 2]
    occ_shared = validator.validate_and_snapshot_sequence(
        schema, [AddAttrOp("c", "dag", DataType.MAP, {"first": child, "second": child})]
    )[0][0]
    child.append(99)
    resolved_exec = occ_shared.to_execution_operation()
    assert isinstance(resolved_exec, AddAttrOp)
    assert resolved_exec.default_value == {"first": [1, 2], "second": [1, 2]}
    assert resolved_exec.default_value["first"] is not resolved_exec.default_value["second"]


# ---------------------------------------------------------------------------
# F6 — Unified Declared-Type Validation Across All Entry Points
# ---------------------------------------------------------------------------


def test_f6_unified_declared_type_and_domain_validation_offline_entry_points() -> None:
    class MyOid(ObjectId):
        pass

    schema = LogicalSchema.from_dict("db", {"c": {"a": DataType.STRING}})
    validator = LogicalSchemaValidator()

    invalid_ops = [
        AddAttrOp("c", "v", "Bogus", None),  # type: ignore[arg-type]
        AddAttrOp("c", "v", "Int", 1),  # type: ignore[arg-type]
        AddAttrOp("c", "v", "Bogus", OMITTED),  # type: ignore[arg-type]
        AddAttrOp("c", "v", DataType.IDENTIFIER, MyOid()),
        AddAttrOp("c", "v", DataType.MAP, {"id": MyOid()}),
        AddAttrOp("c", "v", DataType.MAP, {"d": Decimal128("1.00")}),
        CastAttrOp("c", ("a",), "Bogus"),  # type: ignore[arg-type]
        CastAttrOp("c", ("a",), "Int"),  # type: ignore[arg-type]
        CastAttrOp("c", ("a",), DataType.TIMESTAMP),
        CastAttrOp("c", ("a",), DataType.LIST),
    ]

    for bad_op in invalid_ops:
        with pytest.raises(ValueError):
            generate_mongodb_operation(bad_op)
        with pytest.raises(FusionRejectionError):
            build_fused_pipeline([bad_op], initial_schema=schema)
        with pytest.raises(SchemaValidationError):
            validator.validate_and_snapshot_sequence(schema, [bad_op])
        with pytest.raises(ValueError):
            capture_operation_snapshot(bad_op, validate_add_default=True)
        for cfg in FeasibilityConfig:
            with pytest.raises(SchemaValidationError):
                plan_configuration(cfg, [bad_op], schema)

    # Specifically verify raw snapshot capture rejects bogus declared types upfront
    with pytest.raises(ValueError, match="Invalid declared"):
        capture_operation_snapshot(AddAttrOp("c", "v", "Bogus", None))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="Invalid CAST ATTR"):
        capture_operation_snapshot(CastAttrOp("c", ("a",), "Int"))  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# F7 — Logical Schema Comparison Contracts
# ---------------------------------------------------------------------------


def test_f7_logical_schema_iterators_coverage_and_pair_contracts() -> None:
    s_int = LogicalSchema.from_dict("db", {"c": {"x": DataType.INT}})
    s_dbl = LogicalSchema.from_dict("db", {"c": {"x": DataType.DOUBLE}})
    docs = {"c": [{"_id": 1, "x": 1}]}

    # Positive list and one-shot iterator target_collections
    assert compare_logical_schemas(s_int, s_int, target_collections=["c"]) == []
    assert compare_logical_schemas(s_int, s_int, target_collections=iter(["c"])) == []

    # Different field types rejected
    assert compare_logical_schemas(s_int, s_dbl, target_collections=iter(["c"]))

    # Missing target collections on one or both schemas rejected cleanly
    assert compare_logical_schemas(s_int, s_int, target_collections=("absent",))
    s_two = LogicalSchema.from_dict("db", {"c": {"x": DataType.INT}, "d": {"y": DataType.BOOL}})
    assert compare_logical_schemas(s_int, s_two, target_collections=["c", "d"])

    # Only one schema supplied MUST fail equivalence in compare_final_states & assert_equivalent_states
    rep_left_only = compare_final_states(
        left_docs_by_coll=docs,
        right_docs_by_coll=docs,
        left_schema=s_int,
    )
    assert not rep_left_only.equivalent
    assert any(m.reason == "incomplete_logical_schema_pair" for m in rep_left_only.mismatches)

    rep_right_only = compare_final_states(
        left_docs_by_coll=docs,
        right_docs_by_coll=docs,
        right_schema=s_int,
    )
    assert not rep_right_only.equivalent
    with pytest.raises(AssertionError):
        assert_equivalent_states(
            left_docs_by_coll=docs, right_docs_by_coll=docs, left_schema=s_int
        )

    # Complete paired schema + initial state check passes
    assert_complete_migration_states(
        left_docs_by_coll=docs,
        right_docs_by_coll=docs,
        left_schema=s_int,
        right_schema=s_int,
        initial_docs_by_coll={"c": [{"_id": 1}]},
        touched_fields_by_coll={"c": {"x"}},
        target_collections=iter(["c"]),
    )


# ---------------------------------------------------------------------------
# Phase 3.1R Final Targeted Patch (Patches 1–4 Regression Suite)
# ---------------------------------------------------------------------------


def _raw_bson_single_field(field_type: int, field_name: str, payload: bytes) -> bytes:
    body = bytes([field_type]) + field_name.encode("utf-8") + b"\x00" + payload
    return struct.pack("<i", 5 + len(body)) + body + b"\x00"


def test_patch1_strict_oracle_domain_coverage_and_no_projection_bypass() -> None:
    ls_two = LogicalSchema.from_dict(
        "db", {"A": {"x": DataType.INT}, "B": {"y": DataType.INT}}
    )
    rs_diff_b = LogicalSchema.from_dict(
        "db", {"A": {"x": DataType.INT}, "B": {"y": DataType.DOUBLE}}
    )
    ls_a = LogicalSchema.from_dict("db", {"A": {"x": DataType.INT}})
    docs_a = {"A": [{"_id": 1, "x": 1}]}
    docs_ab = {"A": [{"_id": 1, "x": 1}], "B": [{"_id": 2, "y": 2}]}

    # Missing collection requested via target_collections must FAIL strict verification
    for left_s, right_s in ((ls_a, ls_a), (ls_two, ls_two)):
        with pytest.raises(AssertionError):
            assert_complete_migration_states(
                left_docs_by_coll=docs_a,
                right_docs_by_coll=docs_a,
                left_schema=left_s,
                right_schema=right_s,
                initial_docs_by_coll=docs_a,
                touched_fields_by_coll={"A": {"x"}},
                target_collections=["A", "B"],
            )
        rep = compare_complete_migration_states(
            left_docs_by_coll=docs_a,
            right_docs_by_coll=docs_a,
            left_schema=left_s,
            right_schema=right_s,
            initial_docs_by_coll=docs_a,
            touched_fields_by_coll={"A": {"x"}},
            target_collections=["A", "B"],
        )
        assert not rep.equivalent
        assert not rep.complete_migration_verified

    # target_collections=["A"] must NOT hide mismatch on collection "B" in strict mode
    for d_set, touch in (
        (docs_a, {"A": {"x"}}),
        (docs_ab, {"A": {"x"}, "B": {"y"}}),
    ):
        with pytest.raises(AssertionError):
            assert_complete_migration_states(
                left_docs_by_coll=d_set,
                right_docs_by_coll=d_set,
                left_schema=ls_two,
                right_schema=rs_diff_b,
                initial_docs_by_coll=d_set,
                touched_fields_by_coll=touch,
                target_collections=iter(["A"]),
            )
        rep_full = compare_complete_migration_states(
            left_docs_by_coll=d_set,
            right_docs_by_coll=d_set,
            left_schema=ls_two,
            right_schema=rs_diff_b,
            initial_docs_by_coll=d_set,
            touched_fields_by_coll=touch,
            target_collections=iter(["A"]),
        )
        assert not rep_full.equivalent
        assert not rep_full.complete_migration_verified

    # Partial/scoped comparison via compare_final_states stays explicitly non-complete
    scoped_rep = compare_final_states(
        left_docs_by_coll=docs_ab,
        right_docs_by_coll=docs_ab,
        left_schema=ls_two,
        right_schema=rs_diff_b,
        initial_docs_by_coll=docs_ab,
        touched_fields_by_coll={"A": {"x"}, "B": {"y"}},
        target_collections=iter(["A"]),
        require_complete_verification=False,
    )
    assert scoped_rep.equivalent
    assert not scoped_rep.complete_migration_verified

    partial_missing_target = compare_final_states(
        left_docs_by_coll=docs_a,
        right_docs_by_coll=docs_a,
        left_schema=ls_two,
        right_schema=ls_two,
        initial_docs_by_coll=docs_a,
        touched_fields_by_coll={"A": {"x"}},
        target_collections=["A", "B"],
        require_complete_verification=False,
    )
    assert not partial_missing_target.complete_migration_verified

    # Positive control: unified complete domain returns equivalent=True & complete=True
    ok_rep = compare_complete_migration_states(
        left_docs_by_coll=docs_ab,
        right_docs_by_coll=docs_ab,
        left_schema=ls_two,
        right_schema=ls_two,
        initial_docs_by_coll=docs_ab,
        touched_fields_by_coll={"A": {"x"}, "B": {"y"}},
        target_collections=iter(["A", "B"]),
    )
    assert ok_rep.equivalent and ok_rep.complete_migration_verified


def test_patch2_raw_bson_binary_subtype_2_decoding_and_validation() -> None:
    # Non-empty & empty Binary subtype 2 roundtrip without inner length header leakage
    for payload in (b"xy", b"hello_subtype_2", b""):
        bin2 = Binary(payload, 2)
        raw = bytes(BSON.encode({"_id": 1, "b": bin2}))
        decoded = decode_raw_bson_document(raw)
        assert isinstance(decoded["b"], Binary)
        assert decoded["b"].subtype == 2
        assert bytes(decoded["b"]) == payload
        assert compare_bson_values(decoded["b"], bin2) == []

    # Distinct subtypes with same bytes must still differ
    assert compare_bson_values(Binary(b"xy", 2), Binary(b"xy", 0))

    # Malformed BSON subtype 2 payloads rejected cleanly with BsonOracleError
    bad_payloads = [
        # Outer length < 4 (truncated inner length prefix)
        struct.pack("<i", 3) + b"\x02abc",
        # Negative inner length (-1)
        struct.pack("<i", 6) + b"\x02" + struct.pack("<i", -1) + b"xy",
        # Inner length < outer - 4 (1 != 6 - 4)
        struct.pack("<i", 6) + b"\x02" + struct.pack("<i", 1) + b"xy",
        # Inner length > outer - 4 (5 != 6 - 4)
        struct.pack("<i", 6) + b"\x02" + struct.pack("<i", 5) + b"xy",
    ]
    for wire_payload in bad_payloads:
        raw_doc = _raw_bson_single_field(0x05, "b", wire_payload)
        with pytest.raises(BsonOracleError, match="subtype 2"):
            decode_raw_bson_document(raw_doc)


def test_patch3_full_signed_int64_bson_datetime_and_datetimems() -> None:
    ms_values = [
        INT64_MIN,
        -62135596800001,  # 1 ms before 0001-01-01
        -2208988800000,   # 1900-01-01
        0,
        2**53,
        2**53 + 1,        # Exceeds IEEE-754 float64 exact integer precision
        253402300799999,  # 9999-12-31T23:59:59.999Z
        253402300800000,  # Year 10000 (10000-01-01T00:00:00Z)
        INT64_MAX,
    ]
    for ms in ms_values:
        dms = DatetimeMS(ms)
        encoded = bytes(BSON.encode({"_id": dms, "dt": dms}))
        decoded = decode_raw_bson_document(encoded)
        assert compare_bson_values(decoded["dt"], dms) == []
        assert compare_bson_values(decoded["_id"], dms) == []
        assert compare_collections(
            [decoded], [{"_id": dms, "dt": dms}], collection_name="c"
        ) == []

    # datetime and DatetimeMS representing the exact same millisecond align cleanly
    dt_epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    assert compare_bson_values(dt_epoch, DatetimeMS(0)) == []
    assert compare_collections(
        [{"_id": dt_epoch, "v": DatetimeMS(0)}],
        [{"_id": DatetimeMS(0), "v": dt_epoch}],
        collection_name="c",
    ) == []

    # 1 ms difference at extreme precision (> 2**53) must be detected without float loss
    mm_prec = compare_bson_values(DatetimeMS(2**53), DatetimeMS(2**53 + 1))
    assert mm_prec and mm_prec[0].reason == "datetime_ms_mismatch"

    mm_y10k = compare_bson_values(DatetimeMS(253402300800000), dt_epoch)
    assert mm_y10k and mm_y10k[0].reason == "datetime_ms_mismatch"

    # ADD ATTR default value domain (V_adm) remains unchanged and still rejects DatetimeMS
    with pytest.raises(ValueError):
        resolve_add_default(DataType.TIMESTAMP, DatetimeMS(0))


def test_patch4_nested_snapshot_and_dataclass_reinit_immutability() -> None:
    schema = LogicalSchema.from_dict("db", {"c": {"x": DataType.INT}})
    validator = LogicalSchemaValidator()
    oid = ObjectId("1234567890abcdef12345678")
    occ = validator.validate_and_snapshot_sequence(
        schema,
        [AddAttrOp("c", "cfg", DataType.MAP, {"list": [1, 2, {"id": oid}], "tag": "ok"})],
    )[0][0]

    # Exact Codex counterexample: nested FrozenBsonArray.__init__ / FrozenBsonMap.__init__
    with pytest.raises(AttributeError):
        occ.operation_snapshot.default_value["list"].__init__([42])  # type: ignore[misc]
    with pytest.raises(AttributeError):
        occ.operation_snapshot.default_value.__init__([("tampered", 99)])  # type: ignore[misc]
    with pytest.raises(AttributeError):
        occ.resolved_default_value["list"].__init__([42])  # type: ignore[misc]
    with pytest.raises(AttributeError):
        occ.resolved_default_value.__init__([("tampered", 99)])  # type: ignore[misc]

    # Attribute deletion & dataclass __init__ re-entry also blocked cleanly
    with pytest.raises(AttributeError):
        del occ.operation_snapshot.default_value["list"]._items  # type: ignore[attr-defined]
    with pytest.raises(AttributeError):
        del occ.operation_snapshot.default_value._entries  # type: ignore[attr-defined]
    with pytest.raises(AttributeError):
        occ.operation_snapshot.__init__(  # type: ignore[misc]
            operation_kind="DELETE",
            collection="c",
            attributes=("x",),
        )
    with pytest.raises(AttributeError):
        occ.__init__(original_index=9, operation_snapshot=occ.operation_snapshot)  # type: ignore[misc]

    # Original provenance and derived execution data remain completely intact
    assert thaw_bson_value(occ.operation_snapshot.default_value) == {
        "list": [1, 2, {"id": oid}],
        "tag": "ok",
    }
    exec_op = occ.to_execution_operation()
    assert isinstance(exec_op, AddAttrOp)
    assert exec_op.default_value == {"list": [1, 2, {"id": oid}], "tag": "ok"}

    # DatetimeMS inside raw snapshot provenance cannot be mutated via caller handle._value
    dms = DatetimeMS(253402300800000)
    raw_snap = capture_operation_snapshot(AddAttrOp("c", "ts_raw", DataType.TIMESTAMP, dms))
    dms._value = 7
    assert int(raw_snap.default_value) == 253402300800000

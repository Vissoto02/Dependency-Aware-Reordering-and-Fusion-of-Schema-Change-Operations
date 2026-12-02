"""Phase 3.2A unit tests: immutable reusable execution plans (Task A) & B2 baseline (Task B)."""

from __future__ import annotations

import math
from dataclasses import replace

import pytest
from bson import Int64, ObjectId

from src.bson_equivalence import decode_raw_bson_document
from src.dependency import DependencyAnalysisError
from src.execution_plans import (
    ClientCallGroup,
    DispatchMode,
    FrozenLogicalCollection,
    FrozenLogicalField,
    FrozenLogicalSchema,
    FrozenUpdateEntry,
    MigrationConfig,
    OrderedBulkExecutor,
    PlanAccounting,
    PlanIntegrityError,
    ReusableExecutionPlan,
    _encode_bson_wrapper,
    build_b2_execution_plan,
    build_execution_plan,
    partition_contiguous_runs,
    verify_execution_plan,
)
from src.generator import generate_mongodb_operation
from src.operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from src.schema import LogicalSchema, SchemaValidationError
from src.types import DataType


def test_task_a_plan_immutability_detachment_and_schema_isolation() -> None:
    oid = ObjectId("1234567890abcdef12345678")
    nested_default = {"z": -0.0, "arr": [1, Int64(2**40), "$literal_text", oid]}
    ops: list[SchemaChangeOperation] = [
        AddAttrOp("users", "cfg", DataType.MAP, nested_default),
        CastAttrOp("users", ("age",), DataType.INT),
    ]
    schema = LogicalSchema.from_dict("db", {"users": {"age": DataType.STRING}})

    plan = build_execution_plan(MigrationConfig.B2, ops, schema)

    # Mutate caller-owned inputs AFTER planning
    nested_default["z"] = 99.0
    nested_default["arr"].append("corrupted")  # type: ignore[union-attr]
    ops.clear()
    schema.collections["users"].fields["age"].data_type = DataType.DOUBLE
    schema.collections.pop("users")

    # Mutate returned detached views & schemas on every public accessor
    call0 = plan.client_calls[0]
    flt = call0.entries[0].filter_doc
    flt["injected"] = 1
    upd = call0.entries[0].update_spec
    assert isinstance(upd, list)
    upd[0]["$addFields"]["cfg"]["$literal"]["z"] = 42.0
    upd[0]["$addFields"]["cfg"]["$literal"]["arr"].append("evil")
    bulk_reqs = call0.to_bulk_operations()
    bulk_reqs.clear()

    returned_final = plan.final_schema
    returned_final.collections["users"].fields["age"].data_type = DataType.STRING
    returned_final.collections.clear()
    returned_initial = plan.initial_schema
    returned_initial.collections.clear()

    # Subsequent reads & dispatches remain pristine and BSON-exact
    fresh_upd = plan.client_calls[0].entries[0].update_spec
    assert isinstance(fresh_upd, list)
    fresh_lit = fresh_upd[0]["$addFields"]["cfg"]["$literal"]
    assert list(fresh_lit.keys()) == ["z", "arr"]
    assert math.copysign(1.0, fresh_lit["z"]) == -1.0
    assert fresh_lit["arr"] == [1, Int64(2**40), "$literal_text", oid]
    assert type(fresh_lit["arr"][1]) is Int64
    assert plan.client_calls[0].entries[0].filter_doc == {}
    assert len(plan.client_calls[0].to_bulk_operations()) == 2
    assert plan.initial_schema.collections["users"].fields["age"].data_type == DataType.STRING
    assert plan.final_schema.collections["users"].fields["age"].data_type == DataType.INT
    assert plan.final_schema.collections["users"].fields["cfg"].data_type == DataType.MAP
    plan.verify()

    # In-place attribute mutation, deletion, or __init__ re-entry blocked everywhere
    frozen_entry = plan.client_calls[0].entries[0]
    with pytest.raises(AttributeError):
        plan.__init__(  # type: ignore[misc]
            requested_config=MigrationConfig.B1,
            actual_config=MigrationConfig.B1,
            frozen_initial_schema=plan.frozen_initial_schema,
            original_occurrences=plan.original_occurrences,
            scheduled_occurrences=plan.scheduled_occurrences,
            frozen_final_schema=plan.frozen_final_schema,
            client_calls=plan.client_calls,
            accounting=plan.accounting,
        )
    with pytest.raises(AttributeError):
        call0.__init__(  # type: ignore[misc]
            call_index=0,
            collection="users",
            dispatch_mode=DispatchMode.UPDATE_MANY,
            ordered=False,
            entries=(frozen_entry,),
        )
    with pytest.raises(AttributeError):
        frozen_entry.__init__(  # type: ignore[misc]
            collection="users",
            occurrence_indices=(0,),
            is_native_modifier=False,
            upsert=False,
            filter_bson=_encode_bson_wrapper({}),
            update_bson=frozen_entry.update_bson,
            logical_op_count=1,
            stages_before_consolidation=1,
            stages_after_consolidation=1,
        )
    with pytest.raises(AttributeError):
        plan.frozen_final_schema.__init__(name="evil", collection_specs=())  # type: ignore[misc]
    with pytest.raises(TypeError):
        plan.frozen_final_schema.collections["evil"] = None  # type: ignore[index]
    with pytest.raises(TypeError):
        plan.frozen_final_schema.collections["users"].fields["evil"] = None  # type: ignore[index]
    with pytest.raises(AttributeError):
        plan.frozen_final_schema.collections["users"].fields["age"].data_type = DataType.STRING  # type: ignore[misc]


def test_task_a_tampered_and_inconsistent_candidate_plans_rejected() -> None:
    schema = LogicalSchema.from_dict(
        "db", {"users": {"age": DataType.STRING, "old": DataType.BOOL}}
    )
    ops: list[SchemaChangeOperation] = [
        AddAttrOp("users", "score", DataType.DOUBLE, -0.0),
        DeleteFeatureOp("users", "old"),
        CastAttrOp("users", ("age",), DataType.INT),
    ]
    plan = build_execution_plan(MigrationConfig.B2, ops, schema)
    good_call = plan.client_calls[0]
    add_entry, del_entry, cast_entry = good_call.entries

    bad_candidates: list[ReusableExecutionPlan] = [
        # 1. Tampered non-empty filter
        replace(
            plan,
            client_calls=(
                replace(
                    good_call,
                    entries=(
                        replace(add_entry, filter_bson=_encode_bson_wrapper({"x": 1})),
                        del_entry,
                        cast_entry,
                    ),
                ),
            ),
        ),
        # 2. Signed-zero flip in BSON update (-0.0 -> +0.0, equal in Python ==)
        replace(
            plan,
            client_calls=(
                replace(
                    good_call,
                    entries=(
                        replace(
                            add_entry,
                            update_bson=_encode_bson_wrapper(
                                [{"$addFields": {"score": {"$literal": 0.0}}}]
                            ),
                        ),
                        del_entry,
                        cast_entry,
                    ),
                ),
            ),
        ),
        # 3. Swapped native DELETE ($unset dict) -> pipeline stage list
        replace(
            plan,
            client_calls=(
                replace(
                    good_call,
                    entries=(
                        add_entry,
                        FrozenUpdateEntry.from_command(
                            collection="users",
                            occurrence_indices=(1,),
                            filter_doc={},
                            update_spec=[{"$unset": ["old"]}],
                            upsert=False,
                            is_native_modifier=False,
                            stages_before_consolidation=1,
                            stages_after_consolidation=1,
                        ),
                        cast_entry,
                    ),
                ),
            ),
        ),
        # 4. Flipped upsert flag on CAST
        replace(
            plan,
            client_calls=(
                replace(
                    good_call,
                    entries=(add_entry, del_entry, replace(cast_entry, upsert=True)),
                ),
            ),
        ),
        # 5. Swapped B2 ordered bulk -> UPDATE_MANY calls
        replace(
            plan,
            client_calls=tuple(
                ClientCallGroup(
                    call_index=i,
                    collection="users",
                    dispatch_mode=DispatchMode.UPDATE_MANY,
                    ordered=False,
                    entries=(e,),
                )
                for i, e in enumerate(good_call.entries)
            ),
        ),
        # 6. Tampered accounting
        replace(
            plan,
            accounting=replace(plan.accounting, aggregation_stage_count=99),
        ),
        # 7. Tampered final schema
        replace(
            plan,
            frozen_final_schema=FrozenLogicalSchema.from_logical_schema(schema),
        ),
        # 8. Out-of-order occurrences within B2
        replace(
            plan,
            scheduled_occurrences=(
                plan.scheduled_occurrences[0],
                plan.scheduled_occurrences[2],
                plan.scheduled_occurrences[1],
            ),
            actual_emitted_occurrence_indices=(0, 2, 1),
        ),
        # 9. Reordered nested map keys inside $literal (same Python dict ==, different BSON bytes)
        replace(
            plan,
            client_calls=(
                replace(
                    build_execution_plan(
                        MigrationConfig.B2,
                        [
                            AddAttrOp("users", "cfg", DataType.MAP, {"a": 1, "b": 2}),
                        ],
                        schema,
                    ).client_calls[0],
                    collection="users",
                ),
            ),
        ),
        # 10. Swapped entry collection mismatch check via different collection plan
        replace(
            build_execution_plan(
                MigrationConfig.B2,
                [
                    AddAttrOp("users", "score", DataType.DOUBLE, -0.0),
                    DeleteFeatureOp("users", "old"),
                    CastAttrOp("users", ("age",), DataType.INT),
                ],
                LogicalSchema.from_dict(
                    "db",
                    {"users": {"age": DataType.STRING, "old": DataType.BOOL}},
                ),
            ),
            frozen_initial_schema=FrozenLogicalSchema.from_logical_schema(
                LogicalSchema.from_dict(
                    "db",
                    {
                        "users": {"age": DataType.STRING, "old": DataType.BOOL},
                        "extra": {"x": DataType.INT},
                    },
                )
            ),
        ),
    ]

    for bad in bad_candidates:
        with pytest.raises((PlanIntegrityError, DependencyAnalysisError)):
            verify_execution_plan(bad)

    # Embedded map key order tamper on identical plan schema/ops also rejected
    map_schema = LogicalSchema.from_dict("db", {"users": {}})
    map_plan = build_execution_plan(
        MigrationConfig.B2,
        [AddAttrOp("users", "cfg", DataType.MAP, {"first": 1, "second": 2})],
        map_schema,
    )
    reordered_map_call = replace(
        map_plan.client_calls[0],
        entries=(
            replace(
                map_plan.client_calls[0].entries[0],
                update_bson=_encode_bson_wrapper(
                    [{"$addFields": {"cfg": {"$literal": {"second": 2, "first": 1}}}}]
                ),
            ),
        ),
    )
    with pytest.raises(PlanIntegrityError):
        verify_execution_plan(replace(map_plan, client_calls=(reordered_map_call,)))

    # ClientCallGroup enforces ordered=True for BULK_WRITE_ORDERED directly
    with pytest.raises(PlanIntegrityError, match="Inconsistent ordered"):
        ClientCallGroup(
            call_index=0,
            collection="users",
            dispatch_mode=DispatchMode.BULK_WRITE_ORDERED,
            ordered=False,
            entries=(add_entry,),
        )

    # P1 tampered schedule without matching P1 calls rejected
    p1_plan = build_execution_plan(MigrationConfig.P1, ops, schema)
    with pytest.raises((PlanIntegrityError, DependencyAnalysisError)):
        verify_execution_plan(
            replace(
                p1_plan,
                scheduled_occurrences=plan.scheduled_occurrences,
                actual_emitted_occurrence_indices=plan.actual_emitted_occurrence_indices,
            )
        )

    # Coherently built plan for OTHER operations cannot authenticate against expected_operations
    evil_plan = build_execution_plan(
        MigrationConfig.B2,
        [AddAttrOp("users", "score", DataType.DOUBLE, 999.0)],
        schema,
    )
    evil_plan.verify()  # valid for evil_ops itself
    with pytest.raises((PlanIntegrityError, DependencyAnalysisError)):
        verify_execution_plan(evil_plan, expected_initial_schema=schema, expected_operations=ops)

    # C4 implemented cleanly in Phase 3.2B; non-P1 p1_representation rejected cleanly
    c4_plan = build_execution_plan(MigrationConfig.C4, ops, schema)
    assert c4_plan.actual_config == MigrationConfig.C4
    with pytest.raises(ValueError, match="p1_representation"):
        build_execution_plan(
            MigrationConfig.B2, ops, schema, p1_representation="prefix_ready"
        )


def test_task_c_b2_unit_contiguous_runs_commands_accounting_and_edge_cases() -> None:
    schema = LogicalSchema.from_dict(
        "db",
        {
            "A": {"x": DataType.STRING, "y": DataType.STRING, "d1": DataType.INT, "d2": DataType.INT, "r": DataType.STRING},
            "B": {"b1": DataType.STRING, "b2": DataType.STRING},
        },
    )

    # 1. Empty input
    for cfg in (
        MigrationConfig.B1,
        MigrationConfig.B2,
        MigrationConfig.C1,
        MigrationConfig.C2,
        MigrationConfig.C3,
        MigrationConfig.P1,
    ):
        empty_plan = build_execution_plan(cfg, [], schema)
        assert empty_plan.client_calls == ()
        assert empty_plan.accounting.logical_sco_count == 0
        assert empty_plan.accounting.planned_client_call_count == 0
        assert empty_plan.accounting.planned_update_entry_count == 0
        assert empty_plan.accounting.aggregation_stage_count == 0

    # 2. Single operation in B2 STILL uses ordered bulk_write
    single_op = [AddAttrOp("A", "solo", DataType.INT, 5)]
    single_plan = build_b2_execution_plan(single_op, schema)
    assert len(single_plan.client_calls) == 1
    assert single_plan.client_calls[0].dispatch_mode == DispatchMode.BULK_WRITE_ORDERED
    assert single_plan.client_calls[0].ordered is True
    assert single_plan.accounting.contiguous_run_count == 1
    assert single_plan.accounting.planned_client_call_count == 1
    assert single_plan.accounting.planned_update_entry_count == 1
    assert single_plan.accounting.native_modifier_entry_count == 0
    assert single_plan.accounting.pipeline_update_entry_count == 1
    assert single_plan.accounting.aggregation_stage_count == 1

    # 3. Several consecutive ops on one collection -> 1 bulk call
    consec_ops: list[SchemaChangeOperation] = [
        AddAttrOp("A", "n1", DataType.INT, 1),
        DeleteFeatureOp("A", ("d1", "d2")),  # multi-attr DELETE
        CastAttrOp("A", ("x", "y"), DataType.INT),  # multi-attr CAST
        RenameFeatureOp("A", "r", "r2"),
    ]
    consec_plan = build_b2_execution_plan(consec_ops, schema)
    assert len(consec_plan.client_calls) == 1
    assert consec_plan.accounting.planned_client_call_count == 1
    assert consec_plan.accounting.planned_update_entry_count == 4
    assert consec_plan.accounting.native_modifier_entry_count == 2  # DELETE, RENAME
    assert consec_plan.accounting.pipeline_update_entry_count == 2  # ADD, CAST
    assert consec_plan.accounting.aggregation_stage_count == 2  # 1+0+1+0 (native = 0 stages!)
    assert consec_plan.accounting.displaced_occurrence_count == 0
    assert consec_plan.accounting.fused_operation_count == 0

    # 4. Interleaved sequence A0, A1, B2, A3, A4 + repeated op instance
    reused_cast = CastAttrOp("A", ("x",), DataType.INT)
    interleaved: list[SchemaChangeOperation] = [
        AddAttrOp("A", "n1", DataType.INT, 10),         # A0: ADD (upsert=True, 1 stage)
        DeleteFeatureOp("A", "d1"),                     # A1: DEL (upsert=False, native, 0 stages)
        RenameFeatureOp("B", "b1", "b1_new"),           # B2: REN (upsert=False, native, 0 stages)
        reused_cast,                                    # A3: CAST (upsert=False, 1 stage)
        AddAttrOp("A", "n2", DataType.STRING, "hi"),    # A4: ADD (upsert=True, 1 stage)
        CastAttrOp("A", ("x",), DataType.DOUBLE),       # A5: repeated target CAST
    ]
    # Test strict 5-op A0, A1, B2, A3, A4 run partitioning + repeated instance separately
    b2_five = build_b2_execution_plan(interleaved[:5], schema)
    b1_five = build_execution_plan(MigrationConfig.B1, interleaved[:5], schema)

    runs = partition_contiguous_runs(b2_five.original_occurrences)
    assert [tuple(o.original_index for o in r) for r in runs] == [(0, 1), (2,), (3, 4)]

    # Verify calls NOT combined for A across B2
    assert [c.collection for c in b2_five.client_calls] == ["A", "B", "A"]
    assert [c.occurrence_indices for c in b2_five.client_calls] == [(0, 1), (2,), (3, 4)]
    assert all(
        c.dispatch_mode == DispatchMode.BULK_WRITE_ORDERED and c.ordered is True
        for c in b2_five.client_calls
    )

    # Exact native/command correspondence with B1 & direct generator output
    b2_entries = [e for c in b2_five.client_calls for e in c.entries]
    b1_entries = [e for c in b1_five.client_calls for e in c.entries]
    assert len(b2_entries) == len(b1_entries) == 5
    for idx, (e2, e1, occ) in enumerate(
        zip(b2_entries, b1_entries, b2_five.original_occurrences)
    ):
        assert e2.occurrence_indices == (idx,)
        assert e2.collection == e1.collection == occ.collection
        assert e2.filter_bson == e1.filter_bson
        assert e2.update_bson == e1.update_bson
        assert e2.upsert == e1.upsert
        assert e2.is_native_modifier == e1.is_native_modifier
        direct = generate_mongodb_operation(occ.to_execution_operation())
        assert e2.update_bson == _encode_bson_wrapper(direct.update_spec)

    assert [e.upsert for e in b2_entries] == [True, False, False, False, True]
    assert [e.is_native_modifier for e in b2_entries] == [False, True, True, False, False]

    acc = b2_five.accounting
    assert acc.logical_sco_count == 5
    assert acc.target_collection_count == 2
    assert acc.contiguous_run_count == 3
    assert acc.planned_client_call_count == 3
    assert acc.planned_update_entry_count == 5
    assert acc.native_modifier_entry_count == 2
    assert acc.pipeline_update_entry_count == 3
    assert acc.aggregation_stage_count == 3
    assert acc.displaced_occurrence_count == 0
    assert acc.fused_operation_count == 0

    # Repeated exact same op instance object -> distinct original occurrences preserved
    dup_ops = [reused_cast, DeleteFeatureOp("B", "b2"), reused_cast]
    assert dup_ops[0] is dup_ops[2]
    dup_plan = build_b2_execution_plan(dup_ops, schema)
    assert [c.occurrence_indices for c in dup_plan.client_calls] == [(0,), (1,), (2,)]
    assert dup_plan.accounting.planned_client_call_count == 3
    assert dup_plan.accounting.planned_update_entry_count == 3

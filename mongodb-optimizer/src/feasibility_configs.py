"""Phase 2.4 experimental feasibility configurations A through E."""

from __future__ import annotations

import time
from dataclasses import dataclass
from enum import Enum
from typing import Any, Sequence

from bson import BSON
from pymongo.database import Database

from .dependency import (
    DependencyAnalysisError,
    DependencyGraph,
    build_dependency_graph,
    verify_dependency_order_graph_free,
    verify_dependency_order_preserved,
    verify_occurrence_sequence,
)
from .executor import SequentialExecutor
from .fusion_feasibility import FusionPlan, build_fused_pipeline
from .generator import generate_mongodb_operation
from .grouping import count_occurrence_displacements, stable_group_by_collection
from .occurrences import IndexedOccurrence
from .operations import SchemaChangeOperation
from .scheduler import schedule_operations
from .schema import LogicalSchema, LogicalSchemaValidator, SchemaValidationError
from .stage_consolidation import ConsolidatedPipeline, consolidate_pipeline_stages


class FeasibilityConfig(str, Enum):
    """Five experimental configurations defined in Phase 2.4 Task 6."""

    A_B1_SEQUENTIAL = "A_B1_sequential"
    B_ORIG_ORDER_FUSION = "B_orig_order_fusion"
    C_G2_GROUPING_FUSION = "C_G2_grouping_fusion"
    D_G2_ADJACENT_CONSOLIDATION = "D_G2_adjacent_consolidation"
    E_DAG_REORDER_CONSOLIDATION = "E_dag_reorder_consolidation"


@dataclass(frozen=True)
class CollectionUpdateBatch:
    """One planned update_many command (either B1 single op or fused pipeline)."""

    collection: str
    update_spec: dict[str, Any] | list[dict[str, Any]]
    upsert: bool
    logical_op_count: int
    stages_before_consolidation: int
    stages_after_consolidation: int
    consolidated_info: ConsolidatedPipeline | None = None


@dataclass(frozen=True)
class PlannedConfiguration:
    """Complete deterministic plan and structural measurements for a configuration."""

    config: FeasibilityConfig
    original_operations: tuple[SchemaChangeOperation, ...]
    planned_operations: tuple[SchemaChangeOperation, ...]
    batches: tuple[CollectionUpdateBatch, ...]
    final_schema: LogicalSchema
    logical_sco_count: int
    target_collection_count: int
    dag_node_count: int
    dag_edge_count: int
    reordered_op_count: int
    update_operation_count: int
    stages_before_consolidation: int
    stages_after_consolidation: int
    stages_eliminated: int
    planning_time_ms: float
    graph: DependencyGraph | None = None
    original_occurrences: tuple[IndexedOccurrence, ...] = ()
    planned_occurrences: tuple[IndexedOccurrence, ...] = ()


@dataclass(frozen=True)
class ExecutedConfiguration:
    """Result of executing a planned Phase 2.4 configuration against MongoDB."""

    plan: PlannedConfiguration
    matched_counts: tuple[int, ...]
    modified_counts: tuple[int, ...]
    upserted_counts: tuple[int, ...]


def _split_contiguous_runs(
    occurrences: Sequence[IndexedOccurrence],
) -> list[list[IndexedOccurrence]]:
    runs: list[list[IndexedOccurrence]] = []
    for occ in occurrences:
        if not runs or runs[-1][0].collection != occ.collection:
            runs.append([occ])
        else:
            runs[-1].append(occ)
    return runs


def _build_batches_from_sequence(
    ordered_occurrences: Sequence[IndexedOccurrence],
    initial_schema: LogicalSchema,
    validator: LogicalSchemaValidator,
    *,
    consolidate: bool,
) -> tuple[list[CollectionUpdateBatch], LogicalSchema]:
    """Fuse contiguous same-collection runs, optionally consolidating stages."""
    runs = _split_contiguous_runs(ordered_occurrences)
    working_schema = initial_schema.copy()
    batches: list[CollectionUpdateBatch] = []

    for run in runs:
        fusion_plan, next_schema = build_fused_pipeline(
            [occ.to_operation() for occ in run],
            initial_schema=working_schema,
            validator=validator,
        )
        assert next_schema is not None
        working_schema = next_schema

        if consolidate:
            cons = consolidate_pipeline_stages(fusion_plan.per_operation_translations)
            batches.append(
                CollectionUpdateBatch(
                    collection=fusion_plan.collection,
                    update_spec=cons.stages_after,
                    upsert=fusion_plan.upsert,
                    logical_op_count=fusion_plan.logical_op_count,
                    stages_before_consolidation=cons.stages_before_count,
                    stages_after_consolidation=cons.stages_after_count,
                    consolidated_info=cons,
                )
            )
        else:
            batches.append(
                CollectionUpdateBatch(
                    collection=fusion_plan.collection,
                    update_spec=fusion_plan.pipeline_stages,
                    upsert=fusion_plan.upsert,
                    logical_op_count=fusion_plan.logical_op_count,
                    stages_before_consolidation=fusion_plan.pipeline_stage_count,
                    stages_after_consolidation=fusion_plan.pipeline_stage_count,
                    consolidated_info=None,
                )
            )

    return batches, working_schema


def _verify_exact_schema_match(
    actual: LogicalSchema,
    expected: LogicalSchema,
    *,
    context: str,
) -> None:
    """Ensure candidate final logical schema matches expected schema on collections/types."""
    if sorted(actual.collections.keys()) != sorted(expected.collections.keys()):
        raise SchemaValidationError(
            f"{context}: final schema collection set mismatch "
            f"({sorted(actual.collections)} != {sorted(expected.collections)})."
        )
    for cname, ecoll in expected.collections.items():
        acoll = actual.collections[cname]
        if sorted(acoll.fields.keys()) != sorted(ecoll.fields.keys()):
            raise SchemaValidationError(
                f"{context}: final schema field mismatch on {cname!r} "
                f"({sorted(acoll.fields)} != {sorted(ecoll.fields)})."
            )
        for fname, efield in ecoll.fields.items():
            if acoll.fields[fname].data_type is not efield.data_type:
                raise SchemaValidationError(
                    f"{context}: final schema type mismatch on {cname}.{fname} "
                    f"({acoll.fields[fname].data_type!r} != {efield.data_type!r})."
                )


def _batches_wire_signature(batches: Sequence[CollectionUpdateBatch]) -> bytes:
    """Canonical BSON byte serialization of planned update commands for tamper checks."""
    return bytes(
        BSON.encode(
            {
                "batches": [
                    {
                        "c": b.collection,
                        "u": b.update_spec,
                        "ups": b.upsert,
                        "ops": b.logical_op_count,
                    }
                    for b in batches
                ]
            }
        )
    )


def plan_configuration(
    config: FeasibilityConfig,
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
) -> PlannedConfiguration:
    """Build deterministic execution plan and structural metrics for A..E."""
    schema_validator = validator or LogicalSchemaValidator()
    t0 = time.perf_counter()

    trusted_occurrences, expected_final_schema = (
        schema_validator.validate_and_snapshot_sequence(initial_schema, operations)
    )
    original_ops = tuple(occ.to_operation() for occ in trusted_occurrences)

    # Retain authoritative dependency graph over trusted original occurrences.
    trusted_graph = build_dependency_graph(
        trusted_occurrences, initial_schema, validator=schema_validator
    )
    target_colls = {occ.collection for occ in trusted_occurrences}

    if config == FeasibilityConfig.A_B1_SEQUENTIAL:
        final_schema = schema_validator.validate_and_apply_sequence(
            initial_schema, trusted_occurrences
        )
        batches: list[CollectionUpdateBatch] = []
        for occ in trusted_occurrences:
            cmd = generate_mongodb_operation(occ.to_execution_operation())
            stage_count = len(cmd.update_spec) if isinstance(cmd.update_spec, list) else 1
            batches.append(
                CollectionUpdateBatch(
                    collection=cmd.collection,
                    update_spec=cmd.update_spec,
                    upsert=cmd.upsert,
                    logical_op_count=1,
                    stages_before_consolidation=stage_count,
                    stages_after_consolidation=stage_count,
                )
            )
        planned_occurrences = trusted_occurrences
        planned_ops = original_ops
        reordered_count = 0

    elif config == FeasibilityConfig.B_ORIG_ORDER_FUSION:
        batches, final_schema = _build_batches_from_sequence(
            trusted_occurrences, initial_schema, schema_validator, consolidate=False
        )
        planned_occurrences = trusted_occurrences
        planned_ops = original_ops
        reordered_count = 0

    elif config in (
        FeasibilityConfig.C_G2_GROUPING_FUSION,
        FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION,
    ):
        grouped = stable_group_by_collection(
            trusted_occurrences, initial_schema, validator=schema_validator
        )
        verify_occurrence_sequence(trusted_occurrences, grouped.grouped_occurrences)
        verify_dependency_order_preserved(trusted_graph, grouped.grouped_occurrences)
        verify_dependency_order_graph_free(
            trusted_occurrences, grouped.grouped_occurrences
        )
        consolidate = config == FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION
        batches, final_schema = _build_batches_from_sequence(
            grouped.grouped_occurrences,
            initial_schema,
            schema_validator,
            consolidate=consolidate,
        )
        planned_occurrences = grouped.grouped_occurrences
        planned_ops = tuple(occ.to_operation() for occ in planned_occurrences)
        reordered_count = count_occurrence_displacements(planned_occurrences)

    elif config == FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION:
        sched = schedule_operations(
            trusted_occurrences, initial_schema, validator=schema_validator
        )
        # Never trust scheduler-returned graph/metadata over trusted original occurrences.
        verify_occurrence_sequence(trusted_occurrences, sched.scheduled_occurrences)
        verify_dependency_order_preserved(trusted_graph, sched.scheduled_occurrences)
        verify_dependency_order_graph_free(
            trusted_occurrences, sched.scheduled_occurrences
        )
        if sched.original_occurrences:
            verify_occurrence_sequence(trusted_occurrences, sched.original_occurrences)

        batches, final_schema = _build_batches_from_sequence(
            sched.scheduled_occurrences,
            initial_schema,
            schema_validator,
            consolidate=True,
        )
        planned_occurrences = sched.scheduled_occurrences
        planned_ops = tuple(occ.to_operation() for occ in planned_occurrences)
        reordered_count = count_occurrence_displacements(planned_occurrences)

    else:  # pragma: no cover
        raise ValueError(f"Unsupported configuration: {config!r}")

    verify_occurrence_sequence(trusted_occurrences, planned_occurrences)
    verify_dependency_order_preserved(trusted_graph, planned_occurrences)
    verify_dependency_order_graph_free(trusted_occurrences, planned_occurrences)
    _verify_exact_schema_match(
        final_schema, expected_final_schema, context=f"plan_configuration({config.value})"
    )

    planning_ms = (time.perf_counter() - t0) * 1000.0
    stages_before = sum(b.stages_before_consolidation for b in batches)
    stages_after = sum(b.stages_after_consolidation for b in batches)

    return PlannedConfiguration(
        config=config,
        original_operations=original_ops,
        planned_operations=planned_ops,
        batches=tuple(batches),
        final_schema=final_schema,
        logical_sco_count=len(trusted_occurrences),
        target_collection_count=len(target_colls),
        dag_node_count=trusted_graph.node_count,
        dag_edge_count=trusted_graph.edge_count,
        reordered_op_count=reordered_count,
        update_operation_count=len(batches),
        stages_before_consolidation=stages_before,
        stages_after_consolidation=stages_after,
        stages_eliminated=stages_before - stages_after,
        planning_time_ms=planning_ms,
        graph=trusted_graph,
        original_occurrences=trusted_occurrences,
        planned_occurrences=planned_occurrences,
    )


def execute_configuration(
    db: Database[Any],
    config: FeasibilityConfig,
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
    require_non_empty_collections: bool = True,
) -> ExecutedConfiguration:
    """Plan and execute a Phase 2.4 configuration against MongoDB."""
    schema_validator = validator or LogicalSchemaValidator()
    trusted_occurrences, expected_final_schema = (
        schema_validator.validate_and_snapshot_sequence(initial_schema, operations)
    )
    plan = plan_configuration(
        config, trusted_occurrences, initial_schema, validator=schema_validator
    )

    # Mandatory pre-dispatch verification against freshly captured trusted inputs
    verify_occurrence_sequence(trusted_occurrences, plan.original_occurrences)
    verify_occurrence_sequence(trusted_occurrences, plan.planned_occurrences)
    verify_dependency_order_graph_free(trusted_occurrences, plan.planned_occurrences)
    if plan.graph is not None:
        verify_occurrence_sequence(trusted_occurrences, plan.graph.occurrences)
        verify_dependency_order_preserved(plan.graph, plan.planned_occurrences)
    _verify_exact_schema_match(
        plan.final_schema,
        expected_final_schema,
        context=f"execute_configuration({config.value})",
    )

    if config == FeasibilityConfig.A_B1_SEQUENTIAL:
        b1_res = SequentialExecutor(
            db,
            validator=schema_validator,
            require_non_empty_collections=require_non_empty_collections,
        ).execute(initial_schema, trusted_occurrences)
        return ExecutedConfiguration(
            plan=plan,
            matched_counts=tuple(r.matched_count for r in b1_res.records),
            modified_counts=tuple(r.modified_count for r in b1_res.records),
            upserted_counts=tuple(r.upserted_count for r in b1_res.records),
        )

    # Derive executable batches directly from verified planned_occurrences so
    # an unverified or tampered batch payload can never be dispatched.
    consolidate = config in (
        FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION,
        FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION,
    )
    verified_batches, verified_schema = _build_batches_from_sequence(
        plan.planned_occurrences,
        initial_schema,
        schema_validator,
        consolidate=consolidate,
    )
    _verify_exact_schema_match(
        verified_schema,
        expected_final_schema,
        context=f"execute_configuration_rebuild({config.value})",
    )
    if _batches_wire_signature(verified_batches) != _batches_wire_signature(plan.batches):
        raise DependencyAnalysisError(
            "Planned command batches do not match verified planned occurrences."
        )

    if require_non_empty_collections and trusted_occurrences:
        existing = set(db.list_collection_names())
        for cname in dict.fromkeys(occ.collection for occ in trusted_occurrences):
            if cname not in existing:
                raise SchemaValidationError(
                    f"Target collection {cname!r} does not exist in MongoDB "
                    f"database {db.name!r}."
                )
            if db[cname].count_documents({}, limit=1) == 0:
                raise SchemaValidationError(
                    f"Target collection {cname!r} is empty (0 documents) in "
                    f"database {db.name!r}."
                )

    matched: list[int] = []
    modified: list[int] = []
    upserted: list[int] = []
    for batch in verified_batches:
        res = db[batch.collection].update_many(
            {}, batch.update_spec, upsert=batch.upsert
        )
        matched.append(res.matched_count)
        modified.append(res.modified_count)
        upserted.append(1 if res.upserted_id is not None else 0)

    return ExecutedConfiguration(
        plan=plan,
        matched_counts=tuple(matched),
        modified_counts=tuple(modified),
        upserted_counts=tuple(upserted),
    )

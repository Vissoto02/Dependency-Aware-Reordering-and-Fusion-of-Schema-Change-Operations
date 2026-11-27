"""Phase 2.4 experimental feasibility configurations A through E."""

from __future__ import annotations

import time
from dataclasses import dataclass
from enum import Enum
from typing import Any, Sequence

from pymongo.database import Database

from .dependency import DependencyGraph, build_dependency_graph
from .executor import SequentialExecutor
from .fusion_feasibility import FusionPlan, build_fused_pipeline
from .generator import generate_mongodb_operation
from .grouping import stable_group_by_collection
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


@dataclass(frozen=True)
class ExecutedConfiguration:
    """Result of executing a planned Phase 2.4 configuration against MongoDB."""

    plan: PlannedConfiguration
    matched_counts: tuple[int, ...]
    modified_counts: tuple[int, ...]
    upserted_counts: tuple[int, ...]


def _split_contiguous_runs(
    operations: Sequence[SchemaChangeOperation],
) -> list[list[SchemaChangeOperation]]:
    runs: list[list[SchemaChangeOperation]] = []
    for op in operations:
        if not runs or runs[-1][0].collection != op.collection:
            runs.append([op])
        else:
            runs[-1].append(op)
    return runs


def _build_batches_from_sequence(
    ordered_ops: Sequence[SchemaChangeOperation],
    initial_schema: LogicalSchema,
    validator: LogicalSchemaValidator,
    *,
    consolidate: bool,
) -> tuple[list[CollectionUpdateBatch], LogicalSchema]:
    """Fuse contiguous same-collection runs, optionally consolidating stages."""
    runs = _split_contiguous_runs(ordered_ops)
    working_schema = initial_schema.copy()
    batches: list[CollectionUpdateBatch] = []

    for run in runs:
        fusion_plan, next_schema = build_fused_pipeline(
            run, initial_schema=working_schema, validator=validator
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


def plan_configuration(
    config: FeasibilityConfig,
    operations: Sequence[SchemaChangeOperation],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
) -> PlannedConfiguration:
    """Build deterministic execution plan and structural metrics for A..E."""
    schema_validator = validator or LogicalSchemaValidator()
    t0 = time.perf_counter()

    # Always compute DAG stats on the validated original sequence for consistent reporting
    graph = build_dependency_graph(
        operations, initial_schema, validator=schema_validator
    )
    target_colls = {op.collection for op in operations}

    if config == FeasibilityConfig.A_B1_SEQUENTIAL:
        final_schema = schema_validator.validate_and_apply_sequence(
            initial_schema, operations
        )
        batches: list[CollectionUpdateBatch] = []
        for op in operations:
            cmd = generate_mongodb_operation(op)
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
        planned_ops = tuple(operations)
        reordered_count = 0

    elif config == FeasibilityConfig.B_ORIG_ORDER_FUSION:
        batches, final_schema = _build_batches_from_sequence(
            operations, initial_schema, schema_validator, consolidate=False
        )
        planned_ops = tuple(operations)
        reordered_count = 0

    elif config in (
        FeasibilityConfig.C_G2_GROUPING_FUSION,
        FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION,
    ):
        grouped = stable_group_by_collection(
            operations, initial_schema, validator=schema_validator
        )
        consolidate = config == FeasibilityConfig.D_G2_ADJACENT_CONSOLIDATION
        batches, final_schema = _build_batches_from_sequence(
            grouped.grouped_operations,
            initial_schema,
            schema_validator,
            consolidate=consolidate,
        )
        planned_ops = grouped.grouped_operations
        reordered_count = grouped.reordered_op_count

    elif config == FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION:
        sched = schedule_operations(
            operations, initial_schema, validator=schema_validator
        )
        batches, final_schema = _build_batches_from_sequence(
            sched.scheduled_operations,
            initial_schema,
            schema_validator,
            consolidate=True,
        )
        planned_ops = sched.scheduled_operations
        reordered_count = sched.reordered_op_count
        graph = sched.graph

    else:  # pragma: no cover
        raise ValueError(f"Unsupported configuration: {config!r}")

    planning_ms = (time.perf_counter() - t0) * 1000.0
    stages_before = sum(b.stages_before_consolidation for b in batches)
    stages_after = sum(b.stages_after_consolidation for b in batches)

    return PlannedConfiguration(
        config=config,
        original_operations=tuple(operations),
        planned_operations=planned_ops,
        batches=tuple(batches),
        final_schema=final_schema,
        logical_sco_count=len(operations),
        target_collection_count=len(target_colls),
        dag_node_count=graph.node_count,
        dag_edge_count=graph.edge_count,
        reordered_op_count=reordered_count,
        update_operation_count=len(batches),
        stages_before_consolidation=stages_before,
        stages_after_consolidation=stages_after,
        stages_eliminated=stages_before - stages_after,
        planning_time_ms=planning_ms,
        graph=graph,
    )


def execute_configuration(
    db: Database[Any],
    config: FeasibilityConfig,
    operations: Sequence[SchemaChangeOperation],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
    require_non_empty_collections: bool = True,
) -> ExecutedConfiguration:
    """Plan and execute a Phase 2.4 configuration against MongoDB."""
    schema_validator = validator or LogicalSchemaValidator()
    plan = plan_configuration(
        config, operations, initial_schema, validator=schema_validator
    )

    if config == FeasibilityConfig.A_B1_SEQUENTIAL:
        b1_res = SequentialExecutor(
            db,
            validator=schema_validator,
            require_non_empty_collections=require_non_empty_collections,
        ).execute(initial_schema, operations)
        return ExecutedConfiguration(
            plan=plan,
            matched_counts=tuple(r.matched_count for r in b1_res.records),
            modified_counts=tuple(r.modified_count for r in b1_res.records),
            upserted_counts=tuple(r.upserted_count for r in b1_res.records),
        )

    if require_non_empty_collections and operations:
        existing = set(db.list_collection_names())
        for cname in dict.fromkeys(op.collection for op in operations):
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
    for batch in plan.batches:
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

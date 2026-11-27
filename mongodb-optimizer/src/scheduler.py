"""Phase 2.4 deterministic dependency-aware topological scheduler."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

from .dependency import (
    DependencyAnalysisError,
    DependencyGraph,
    build_dependency_graph,
    verify_dependency_order_preserved,
)
from .grouping import count_position_displacements
from .operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from .schema import (
    LogicalSchema,
    LogicalSchemaValidator,
    SchemaValidationError,
    UnsupportedOperationError,
)


@dataclass(frozen=True)
class ScheduleResult:
    """Output of dependency-aware topological scheduling."""

    original_operations: tuple[SchemaChangeOperation, ...]
    scheduled_operations: tuple[SchemaChangeOperation, ...]
    graph: DependencyGraph
    final_schema: LogicalSchema
    reordered_op_count: int
    fell_back_to_original: bool = False
    fallback_reason: str | None = None


def _consolidation_family(op: SchemaChangeOperation) -> str:
    """Map an SCO to its pipeline stage family for locality/consolidation tie-breaking."""
    if isinstance(op, (AddAttrOp, CastAttrOp)):
        return "SET_ADD"
    if isinstance(op, DeleteFeatureOp):
        return "UNSET"
    if isinstance(op, RenameFeatureOp):
        return "RENAME"
    return "OTHER"


def schedule_operations(
    operations: Sequence[SchemaChangeOperation],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
) -> ScheduleResult:
    """Deterministically reorder operations via DAG topological sort.

    Priority rules among ready (in_degree == 0) operations:
    1. Collection locality: stay on the current collection while ready ops exist.
    2. Stage-family affinity: within the same collection, prefer matching the
       active stage family (SET_ADD vs UNSET) to promote stage consolidation.
    3. Original script order: break ties by smallest original index.

    Falls back to the original sequence if post-schedule validation fails.
    """
    schema_validator = validator or LogicalSchemaValidator()
    original_final = schema_validator.validate_and_apply_sequence(
        initial_schema, operations
    )
    graph = build_dependency_graph(
        operations, initial_schema, validator=schema_validator
    )

    if graph.node_count == 0:
        return ScheduleResult(
            original_operations=(),
            scheduled_operations=(),
            graph=graph,
            final_schema=original_final,
            reordered_op_count=0,
        )

    in_deg = dict(graph.in_degrees)
    ready: list[int] = sorted(i for i in range(graph.node_count) if in_deg[i] == 0)
    scheduled_indices: list[int] = []
    current_collection: str | None = None
    last_family_by_coll: dict[str, str] = {}

    while ready:
        # 1. Prefer operations targeting current_collection
        same_coll_ready = [
            idx
            for idx in ready
            if current_collection is not None
            and graph.footprints[idx].collection == current_collection
        ]

        if same_coll_ready:
            active_family = last_family_by_coll.get(current_collection or "")
            same_family_ready = [
                idx
                for idx in same_coll_ready
                if active_family is not None
                and _consolidation_family(graph.footprints[idx].operation)
                == active_family
            ]
            if same_family_ready:
                chosen = min(same_family_ready)
            else:
                # Among non-matching families on current collection, prefer
                # SET_ADD or UNSET (putting RENAME barriers last if ready) then index
                chosen = min(
                    same_coll_ready,
                    key=lambda idx: (
                        1
                        if _consolidation_family(graph.footprints[idx].operation)
                        == "RENAME"
                        else 0,
                        idx,
                    ),
                )
        else:
            # Switching collections (or initial pick): deterministic earliest ready op
            chosen = min(ready)

        ready.remove(chosen)
        scheduled_indices.append(chosen)

        chosen_fp = graph.footprints[chosen]
        current_collection = chosen_fp.collection
        last_family_by_coll[current_collection] = _consolidation_family(
            chosen_fp.operation
        )

        for nxt in graph.adjacency[chosen]:
            in_deg[nxt] -= 1
            if in_deg[nxt] == 0:
                ready.append(nxt)
        ready.sort()

    if len(scheduled_indices) != graph.node_count:
        raise DependencyAnalysisError(
            "Topological scheduler failed to schedule all nodes."
        )

    scheduled_ops = tuple(operations[i] for i in scheduled_indices)

    try:
        verify_dependency_order_preserved(graph, scheduled_ops)
        revalidated_final = schema_validator.validate_and_apply_sequence(
            initial_schema, scheduled_ops
        )
    except (DependencyAnalysisError, SchemaValidationError, UnsupportedOperationError) as exc:
        # Conservative fallback to original valid sequence
        return ScheduleResult(
            original_operations=tuple(operations),
            scheduled_operations=tuple(operations),
            graph=graph,
            final_schema=original_final,
            reordered_op_count=0,
            fell_back_to_original=True,
            fallback_reason=str(exc),
        )

    return ScheduleResult(
        original_operations=tuple(operations),
        scheduled_operations=scheduled_ops,
        graph=graph,
        final_schema=revalidated_final,
        reordered_op_count=count_position_displacements(operations, scheduled_ops),
    )

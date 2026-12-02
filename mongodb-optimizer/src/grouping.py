"""Phase 2.4/3.1 stable collection grouping (C2/G2 control) for restricted SCO scripts."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

from .dependency import (
    DependencyAnalysisError,
    verify_dependency_order_graph_free,
)
from .occurrences import IndexedOccurrence
from .operations import SchemaChangeOperation
from .schema import (
    LogicalSchema,
    LogicalSchemaValidator,
    SchemaValidationError,
    UnsupportedOperationError,
)


class GroupingRejectionError(ValueError):
    """Raised when an operation sequence cannot be safely grouped by collection."""


@dataclass(frozen=True)
class GroupedSequenceResult:
    """Output of deterministic stable collection grouping (C2 / G2 control)."""

    original_operations: tuple[SchemaChangeOperation, ...]
    grouped_operations: tuple[SchemaChangeOperation, ...]
    per_collection_groups: dict[str, tuple[SchemaChangeOperation, ...]]
    collection_order: tuple[str, ...]
    original_final_schema: LogicalSchema
    grouped_final_schema: LogicalSchema
    reordered_op_count: int
    original_occurrences: tuple[IndexedOccurrence, ...] = ()
    grouped_occurrences: tuple[IndexedOccurrence, ...] = ()


def count_occurrence_displacements(
    transformed_occurrences: Sequence[IndexedOccurrence],
) -> int:
    """Count occurrences whose scheduled position differs from original_index."""
    return sum(
        1
        for new_pos, occ in enumerate(transformed_occurrences)
        if occ.original_index != new_pos
    )


def count_position_displacements(
    original: Sequence[SchemaChangeOperation | IndexedOccurrence],
    transformed: Sequence[SchemaChangeOperation | IndexedOccurrence],
) -> int:
    """Count position displacements using occurrence identity (never id(op))."""
    if not transformed:
        return 0
    if all(isinstance(item, IndexedOccurrence) for item in transformed):
        typed = [item for item in transformed if isinstance(item, IndexedOccurrence)]
        return count_occurrence_displacements(typed)
    # Match unindexed sequences cleanly via snapshot multiset position without id(op)
    from collections import deque
    from .occurrences import capture_operation_snapshot

    buckets: dict[object, deque[int]] = {}
    for idx, op in enumerate(original):
        snap = (
            op.operation_snapshot
            if isinstance(op, IndexedOccurrence)
            else capture_operation_snapshot(op)
        )
        buckets.setdefault(snap, deque()).append(idx)

    displaced = 0
    for new_idx, op in enumerate(transformed):
        snap = (
            op.operation_snapshot
            if isinstance(op, IndexedOccurrence)
            else capture_operation_snapshot(op)
        )
        orig_idx = buckets[snap].popleft()
        if orig_idx != new_idx:
            displaced += 1
    return displaced


def stable_group_by_collection(
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
    order_mode: str = "first_seen",
) -> GroupedSequenceResult:
    """Group operations stably by target collection (C2 / G2 control).

    Uses graph-free per-field occurrence verification rather than building an
    unnecessary full O(n^2) dependency graph.
    """
    if order_mode not in ("first_seen", "lexicographical"):
        raise ValueError(f"Unsupported collection order_mode: {order_mode!r}")

    schema_validator = validator or LogicalSchemaValidator()
    try:
        original_occurrences, original_final = schema_validator.validate_and_snapshot_sequence(
            initial_schema, operations
        )
    except (SchemaValidationError, UnsupportedOperationError, ValueError) as exc:
        raise GroupingRejectionError(
            f"Original sequence failed logical schema validation: {exc}"
        ) from exc

    buckets: dict[str, list[IndexedOccurrence]] = {}
    for occ in original_occurrences:
        buckets.setdefault(occ.collection, []).append(occ)

    if order_mode == "first_seen":
        collection_order = tuple(buckets.keys())
    else:
        collection_order = tuple(sorted(buckets.keys()))

    grouped_occurrences = tuple(
        occ for coll in collection_order for occ in buckets[coll]
    )
    per_collection_groups = {
        coll: tuple(occ.to_operation() for occ in buckets[coll])
        for coll in collection_order
    }
    original_ops = tuple(occ.to_operation() for occ in original_occurrences)
    grouped_ops = tuple(occ.to_operation() for occ in grouped_occurrences)

    # Graph-free occurrence bijection, snapshot equality, and conservative order check
    try:
        verify_dependency_order_graph_free(original_occurrences, grouped_occurrences)
    except DependencyAnalysisError as exc:
        raise GroupingRejectionError(
            f"Grouped sequence failed dependency invariant check: {exc}"
        ) from exc

    # Revalidate the transformed sequence against the original schema
    try:
        grouped_final = schema_validator.validate_and_apply_sequence(
            initial_schema, grouped_occurrences
        )
    except (SchemaValidationError, UnsupportedOperationError) as exc:
        raise GroupingRejectionError(
            f"Grouped sequence failed logical schema revalidation: {exc}"
        ) from exc

    return GroupedSequenceResult(
        original_operations=original_ops,
        grouped_operations=grouped_ops,
        per_collection_groups=per_collection_groups,
        collection_order=collection_order,
        original_final_schema=original_final,
        grouped_final_schema=grouped_final,
        reordered_op_count=count_occurrence_displacements(grouped_occurrences),
        original_occurrences=original_occurrences,
        grouped_occurrences=grouped_occurrences,
    )

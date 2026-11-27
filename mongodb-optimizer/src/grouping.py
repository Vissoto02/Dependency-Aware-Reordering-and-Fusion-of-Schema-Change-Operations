"""Phase 2.4 stable collection grouping (G2 control) for restricted SCO scripts."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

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
    """Output of deterministic stable collection grouping (G2 control)."""

    original_operations: tuple[SchemaChangeOperation, ...]
    grouped_operations: tuple[SchemaChangeOperation, ...]
    per_collection_groups: dict[str, tuple[SchemaChangeOperation, ...]]
    collection_order: tuple[str, ...]
    original_final_schema: LogicalSchema
    grouped_final_schema: LogicalSchema
    reordered_op_count: int


def count_position_displacements(
    original: Sequence[SchemaChangeOperation],
    transformed: Sequence[SchemaChangeOperation],
) -> int:
    """Count operations whose index changed using exact object identity matching."""
    id_to_orig_idx = {id(op): idx for idx, op in enumerate(original)}
    return sum(
        1
        for new_idx, op in enumerate(transformed)
        if id_to_orig_idx.get(id(op)) != new_idx
    )


def stable_group_by_collection(
    operations: Sequence[SchemaChangeOperation],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
    order_mode: str = "first_seen",
) -> GroupedSequenceResult:
    """Group operations stably by target collection (G2 control).

    Safety scope:
    Cross-collection grouping is safe ONLY under Phase 2.4 restricted assumptions:
    only top-level ADD ATTR, DELETE, RENAME, and CAST ATTR on distinct named
    collections, with no wildcard (*) selectors, no cross-collection references,
    and no concurrent writes. It does NOT generalize to unrestricted Orion scripts.
    """
    if order_mode not in ("first_seen", "lexicographical"):
        raise ValueError(f"Unsupported collection order_mode: {order_mode!r}")

    schema_validator = validator or LogicalSchemaValidator()
    try:
        original_final = schema_validator.validate_and_apply_sequence(
            initial_schema, operations
        )
    except (SchemaValidationError, UnsupportedOperationError) as exc:
        raise GroupingRejectionError(
            f"Original sequence failed logical schema validation: {exc}"
        ) from exc

    buckets: dict[str, list[SchemaChangeOperation]] = {}
    for op in operations:
        buckets.setdefault(op.collection, []).append(op)

    if order_mode == "first_seen":
        collection_order = tuple(buckets.keys())
    else:
        collection_order = tuple(sorted(buckets.keys()))

    per_collection_groups = {
        coll: tuple(buckets[coll]) for coll in collection_order
    }
    grouped_ops = tuple(
        op for coll in collection_order for op in per_collection_groups[coll]
    )

    # Revalidate the transformed sequence against the original schema
    try:
        grouped_final = schema_validator.validate_and_apply_sequence(
            initial_schema, grouped_ops
        )
    except (SchemaValidationError, UnsupportedOperationError) as exc:
        raise GroupingRejectionError(
            f"Grouped sequence failed logical schema revalidation: {exc}"
        ) from exc

    if len(grouped_ops) != len(operations):
        raise GroupingRejectionError(
            "Grouped sequence length mismatch against original operations."
        )

    return GroupedSequenceResult(
        original_operations=tuple(operations),
        grouped_operations=grouped_ops,
        per_collection_groups=per_collection_groups,
        collection_order=collection_order,
        original_final_schema=original_final,
        grouped_final_schema=grouped_final,
        reordered_op_count=count_position_displacements(operations, grouped_ops),
    )

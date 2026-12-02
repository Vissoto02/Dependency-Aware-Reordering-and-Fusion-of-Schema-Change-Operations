"""Phase 2.4/3.1 operation dependency analysis, occurrence verification, and DAG construction."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from enum import Enum
from typing import Sequence

from .occurrences import (
    IndexedOccurrence,
    OperationSnapshot,
    _derive_resolved_execution_default,
    capture_operation_snapshot,
    operation_snapshots_equal,
)
from .operations import SchemaChangeOperation
from .schema import (
    LogicalSchema,
    LogicalSchemaValidator,
    SchemaValidationError,
    UnsupportedOperationError,
    validate_sco_scope,
)
from .types import frozen_bson_value_equals


class DependencyKind(str, Enum):
    """Categories of intra-collection SCO ordering dependencies."""

    RAW = "RAW"
    WAR = "WAR"
    WAW = "WAW"
    SCHEMA_CREATE_USE = "SCHEMA_CREATE_USE"
    SCHEMA_REMOVE_CREATE = "SCHEMA_REMOVE_CREATE"
    SCHEMA_COLLISION = "SCHEMA_COLLISION"


class DependencyAnalysisError(ValueError):
    """Raised when dependency analysis rejects an input, invariant, or cycle."""


@dataclass(frozen=True)
class OperationFootprint:
    """Read/write sets and schema pre/postconditions for a single logical SCO occurrence."""

    index: int
    operation: SchemaChangeOperation
    collection: str
    operation_kind: str
    read_set: frozenset[str]
    write_set: frozenset[str]
    created_fields: frozenset[str]
    removed_fields: frozenset[str]
    required_existing_fields: frozenset[str]
    required_absent_fields: frozenset[str]
    precondition_summary: str
    postcondition_summary: str
    operation_snapshot: OperationSnapshot | None = None

    @property
    def original_index(self) -> int:
        return self.index

    @property
    def touched_fields(self) -> frozenset[str]:
        return (
            self.read_set
            | self.write_set
            | self.created_fields
            | self.removed_fields
            | self.required_existing_fields
            | self.required_absent_fields
        )


@dataclass(frozen=True)
class DependencyEdge:
    """Directed ordering constraint source_index -> target_index."""

    source_index: int
    target_index: int
    collection: str
    categories: tuple[DependencyKind, ...]
    shared_fields: tuple[str, ...]


@dataclass(frozen=True)
class DependencyGraph:
    """Directed Acyclic Graph (DAG) of indexed SCO occurrence ordering constraints."""

    footprints: tuple[OperationFootprint, ...]
    edges: tuple[DependencyEdge, ...]
    adjacency: dict[int, tuple[int, ...]]
    in_degrees: dict[int, int]
    occurrences: tuple[IndexedOccurrence, ...] = ()

    def __post_init__(self) -> None:
        if not self.occurrences and self.footprints:
            occ = tuple(
                IndexedOccurrence(
                    original_index=fp.index,
                    operation_snapshot=(
                        fp.operation_snapshot
                        if fp.operation_snapshot is not None
                        else capture_operation_snapshot(fp.operation)
                    ),
                )
                for fp in self.footprints
            )
            object.__setattr__(self, "occurrences", occ)

    @property
    def node_count(self) -> int:
        return len(self.footprints)

    @property
    def edge_count(self) -> int:
        return len(self.edges)


def compute_footprint(
    index: int | IndexedOccurrence,
    op: SchemaChangeOperation | OperationSnapshot | None = None,
) -> OperationFootprint:
    """Extract conservative read/write sets and logical schema pre/postconditions."""
    try:
        if isinstance(index, IndexedOccurrence):
            if op is not None:
                raise TypeError(
                    "Pass either (IndexedOccurrence) or (index, operation), not both."
                )
            occ_idx = index.original_index
            snap = capture_operation_snapshot(index.operation_snapshot)
            materialized = snap.to_operation()
        else:
            occ_idx = index
            if op is None:
                raise TypeError("operation is required when index is an integer.")
            snap = capture_operation_snapshot(op)
            materialized = (
                op if isinstance(op, SchemaChangeOperation) else snap.to_operation()  # type: ignore[assignment]
            )
        validate_sco_scope(materialized)
    except (SchemaValidationError, UnsupportedOperationError, ValueError, TypeError) as exc:
        if isinstance(exc, TypeError) and (op is None and not isinstance(index, IndexedOccurrence) or op is not None and isinstance(index, IndexedOccurrence)):
            raise
        raise DependencyAnalysisError(
            f"Unsupported or invalid SCO for dependency analysis: {exc}"
        ) from exc

    kind = snap.operation_kind
    if kind == "ADD_ATTR":
        assert snap.attribute is not None
        f = snap.attribute
        dtype_label = snap.data_type.value if snap.data_type else "Untyped"
        return OperationFootprint(
            index=occ_idx,
            operation=materialized,
            collection=snap.collection,
            operation_kind="ADD_ATTR",
            read_set=frozenset(),
            write_set=frozenset({f}),
            created_fields=frozenset({f}),
            removed_fields=frozenset(),
            required_existing_fields=frozenset(),
            required_absent_fields=frozenset({f}),
            precondition_summary=f"{snap.collection}.{f} absent",
            postcondition_summary=f"{snap.collection}.{f} added ({dtype_label})",
            operation_snapshot=snap,
        )

    if kind == "DELETE":
        fs = frozenset(snap.attributes)
        joined = ", ".join(snap.attributes)
        return OperationFootprint(
            index=occ_idx,
            operation=materialized,
            collection=snap.collection,
            operation_kind="DELETE",
            read_set=frozenset(),
            write_set=fs,
            created_fields=frozenset(),
            removed_fields=fs,
            required_existing_fields=fs,
            required_absent_fields=frozenset(),
            precondition_summary=f"{snap.collection}.{{{joined}}} exist",
            postcondition_summary=f"{snap.collection}.{{{joined}}} removed",
            operation_snapshot=snap,
        )

    if kind == "RENAME":
        assert snap.source_attribute is not None and snap.target_attribute is not None
        src = snap.source_attribute
        dst = snap.target_attribute
        # Physical read_set includes both src and dst because the pipeline translation
        # inspects $dst to preserve any pre-existing physical target when $src is missing.
        return OperationFootprint(
            index=occ_idx,
            operation=materialized,
            collection=snap.collection,
            operation_kind="RENAME",
            read_set=frozenset({src, dst}),
            write_set=frozenset({src, dst}),
            created_fields=frozenset({dst}),
            removed_fields=frozenset({src}),
            required_existing_fields=frozenset({src}),
            required_absent_fields=frozenset({dst}),
            precondition_summary=f"{snap.collection}.{src} exists and {dst} absent",
            postcondition_summary=f"{snap.collection}.{src} -> {dst} (type preserved)",
            operation_snapshot=snap,
        )

    if kind == "CAST_ATTR":
        assert snap.data_type is not None
        fs = frozenset(snap.attributes)
        joined = ", ".join(snap.attributes)
        return OperationFootprint(
            index=occ_idx,
            operation=materialized,
            collection=snap.collection,
            operation_kind="CAST_ATTR",
            read_set=fs,
            write_set=fs,
            created_fields=frozenset(),
            removed_fields=frozenset(),
            required_existing_fields=fs,
            required_absent_fields=frozenset(),
            precondition_summary=f"{snap.collection}.{{{joined}}} exist",
            postcondition_summary=f"{snap.collection}.{{{joined}}} type -> {snap.data_type.value}",
            operation_snapshot=snap,
        )

    raise DependencyAnalysisError(  # pragma: no cover
        f"Unsupported operation for dependency analysis: {kind!r}"
    )


def analyze_pair_dependency(
    earlier: OperationFootprint,
    later: OperationFootprint,
) -> DependencyEdge | None:
    """Return conservative ordering constraint earlier -> later if dependent."""
    if earlier.collection != later.collection:
        return None

    categories: list[DependencyKind] = []

    if earlier.write_set & later.read_set:
        categories.append(DependencyKind.RAW)
    if earlier.read_set & later.write_set:
        categories.append(DependencyKind.WAR)
    if earlier.write_set & later.write_set:
        categories.append(DependencyKind.WAW)

    # Logical schema validity dependencies
    if earlier.created_fields & later.required_existing_fields:
        categories.append(DependencyKind.SCHEMA_CREATE_USE)
    if earlier.removed_fields & later.required_absent_fields:
        categories.append(DependencyKind.SCHEMA_REMOVE_CREATE)
    if (
        (earlier.required_absent_fields & later.created_fields)
        or (earlier.required_existing_fields & later.removed_fields)
        or (earlier.created_fields & later.created_fields)
    ):
        categories.append(DependencyKind.SCHEMA_COLLISION)

    shared = tuple(sorted(earlier.touched_fields & later.touched_fields))
    if not categories and not shared:
        return None

    # Conservative fallback: if any touched field overlaps without a matched
    # category above, preserve ordering via SCHEMA_COLLISION guard.
    if shared and not categories:
        categories.append(DependencyKind.SCHEMA_COLLISION)

    return DependencyEdge(
        source_index=earlier.index,
        target_index=later.index,
        collection=earlier.collection,
        categories=tuple(categories),
        shared_fields=shared,
    )


def build_dependency_graph(
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
) -> DependencyGraph:
    """Validate sequence against initial_schema and build the dependency DAG."""
    schema_validator = validator or LogicalSchemaValidator()
    try:
        validated_occurrences, _ = schema_validator.validate_and_snapshot_sequence(
            initial_schema, operations
        )
    except (SchemaValidationError, UnsupportedOperationError, ValueError) as exc:
        raise DependencyAnalysisError(
            f"Cannot build dependency graph for invalid operation sequence: {exc}"
        ) from exc

    footprints = tuple(compute_footprint(occ) for occ in validated_occurrences)
    adj_lists: dict[int, list[int]] = {i: [] for i in range(len(footprints))}
    in_degrees: dict[int, int] = {i: 0 for i in range(len(footprints))}
    edges: list[DependencyEdge] = []

    for i in range(len(footprints)):
        for j in range(i + 1, len(footprints)):
            edge = analyze_pair_dependency(footprints[i], footprints[j])
            if edge is not None:
                edges.append(edge)
                adj_lists[i].append(j)
                in_degrees[j] += 1

    graph = DependencyGraph(
        footprints=footprints,
        edges=tuple(edges),
        adjacency={k: tuple(v) for k, v in adj_lists.items()},
        in_degrees=in_degrees,
        occurrences=validated_occurrences,
    )
    _verify_acyclic(graph)
    return graph


def _verify_acyclic(graph: DependencyGraph) -> None:
    """Verify DAG property via Kahn's algorithm using deque.popleft()."""
    in_deg = dict(graph.in_degrees)
    queue: deque[int] = deque(i for i in range(graph.node_count) if in_deg[i] == 0)
    visited = 0
    while queue:
        node = queue.popleft()
        visited += 1
        for nxt in graph.adjacency[node]:
            in_deg[nxt] -= 1
            if in_deg[nxt] == 0:
                queue.append(nxt)
    if visited != graph.node_count:
        raise DependencyAnalysisError(
            f"Unexpected dependency cycle detected ({visited}/{graph.node_count} nodes "
            "resolved); refusing to drop operations."
        )


def verify_occurrence_sequence(
    original_occurrences: Sequence[IndexedOccurrence],
    candidate_occurrences: Sequence[IndexedOccurrence],
) -> dict[int, int]:
    """Verify exact index permutation 0..n-1 AND exact immutable snapshot per index.

    Returns mapping original_index -> scheduled_position.
    """
    n = len(original_occurrences)
    for expected_idx, orig_occ in enumerate(original_occurrences):
        if not isinstance(orig_occ, IndexedOccurrence):
            raise DependencyAnalysisError(
                f"Expected IndexedOccurrence in original_occurrences[{expected_idx}]."
            )
        if orig_occ.original_index != expected_idx:
            raise DependencyAnalysisError(
                f"Original occurrence[{expected_idx}] has inconsistent original_index "
                f"{orig_occ.original_index}."
            )

    if len(candidate_occurrences) != n:
        raise DependencyAnalysisError(
            f"Scheduled sequence length mismatch: expected {n} occurrence(s), "
            f"got {len(candidate_occurrences)}."
        )

    index_to_pos: dict[int, int] = {}
    for pos, occ in enumerate(candidate_occurrences):
        if not isinstance(occ, IndexedOccurrence):
            raise DependencyAnalysisError(
                f"Expected IndexedOccurrence at scheduled position {pos}, "
                f"got {type(occ).__name__}."
            )
        orig_idx = occ.original_index
        if type(orig_idx) is not int or not (0 <= orig_idx < n):
            raise DependencyAnalysisError(
                f"Unexpected occurrence index {orig_idx!r} at position {pos} "
                f"(valid range 0..{n - 1})."
            )
        if orig_idx in index_to_pos:
            raise DependencyAnalysisError(
                f"Duplicate occurrence index {orig_idx} at positions "
                f"{index_to_pos[orig_idx]} and {pos}."
            )
        expected_occ = original_occurrences[orig_idx]
        expected_snap = expected_occ.operation_snapshot
        if not operation_snapshots_equal(occ.operation_snapshot, expected_snap):
            raise DependencyAnalysisError(
                f"Operation snapshot mismatch for occurrence[{orig_idx}] at scheduled "
                f"position {pos}."
            )
        try:
            expected_resolved = _derive_resolved_execution_default(expected_snap)
            if expected_occ.has_resolved_execution_data and not frozen_bson_value_equals(
                expected_occ._raw_resolved_default_value(), expected_resolved
            ):
                raise DependencyAnalysisError(
                    f"Trusted occurrence[{orig_idx}] resolved execution data does not "
                    "correspond to original provenance."
                )
            if occ.has_resolved_execution_data and not frozen_bson_value_equals(
                occ._raw_resolved_default_value(), expected_resolved
            ):
                raise DependencyAnalysisError(
                    f"Scheduled occurrence[{orig_idx}] resolved execution data mismatch "
                    f"at position {pos}."
                )
        except ValueError as exc:
            raise DependencyAnalysisError(
                f"Execution provenance correspondence check failed at occurrence[{orig_idx}]: {exc}"
            ) from exc
        index_to_pos[orig_idx] = pos

    if len(index_to_pos) != n:
        missing = sorted(set(range(n)) - set(index_to_pos.keys()))
        raise DependencyAnalysisError(
            f"Missing occurrence index/indices in scheduled sequence: {missing}."
        )

    return index_to_pos


def verify_dependency_order_graph_free(
    original_occurrences: Sequence[IndexedOccurrence],
    scheduled_occurrences: Sequence[IndexedOccurrence],
) -> None:
    """Verify bijection, snapshots, and conservative per-field order without a full DAG.

    Preserves the exact same invariant as edge verification under the restricted
    4-SCO model (where edge i -> j exists iff same collection and Touch(i) ∩ Touch(j) != ∅)
    by scanning scheduled occurrences once per (collection, touched_field) in O(n + F) time.
    """
    verify_occurrence_sequence(original_occurrences, scheduled_occurrences)
    last_orig_idx_by_field: dict[tuple[str, str], int] = {}
    for occ in scheduled_occurrences:
        fp = compute_footprint(occ)
        for field_name in fp.touched_fields:
            key = (fp.collection, field_name)
            prev_idx = last_orig_idx_by_field.get(key)
            if prev_idx is not None and occ.original_index < prev_idx:
                raise DependencyAnalysisError(
                    f"Dependency violation (graph-free check): op[{occ.original_index}] "
                    f"must follow op[{prev_idx}] on {fp.collection}.{field_name}."
                )
            last_orig_idx_by_field[key] = occ.original_index


def verify_dependency_order_preserved(
    graph: DependencyGraph,
    scheduled_operations: Sequence[IndexedOccurrence | SchemaChangeOperation],
) -> None:
    """Verify exact occurrence permutation, exact snapshots, and every DAG edge u -> v."""
    n = graph.node_count
    if n == 0:
        if len(scheduled_operations) != 0:
            raise DependencyAnalysisError(
                "Scheduled sequence must be empty for empty dependency graph."
            )
        return

    any_indexed = any(isinstance(item, IndexedOccurrence) for item in scheduled_operations)
    all_indexed = all(isinstance(item, IndexedOccurrence) for item in scheduled_operations)
    if any_indexed and not all_indexed:
        raise DependencyAnalysisError(
            "Cannot mix IndexedOccurrence and unindexed operation objects in schedule verification."
        )

    if all_indexed:
        typed_sched = [item for item in scheduled_operations if isinstance(item, IndexedOccurrence)]
        index_to_pos = verify_occurrence_sequence(graph.occurrences, typed_sched)
    else:
        # Backward-compatible unindexed raw operation verification (no id(op) matching):
        # enforces exact length, exact snapshot multiset equality, and dependency ordering.
        if len(scheduled_operations) != n:
            raise DependencyAnalysisError(
                "Scheduled sequence does not preserve exact 1-to-1 logical operations "
                f"(expected {n}, got {len(scheduled_operations)})."
            )
        snapshot_buckets: dict[OperationSnapshot, deque[int]] = {}
        for orig_occ in graph.occurrences:
            snapshot_buckets.setdefault(orig_occ.operation_snapshot, deque()).append(
                orig_occ.original_index
            )

        index_to_pos = {}
        for pos, raw_op in enumerate(scheduled_operations):
            try:
                snap = capture_operation_snapshot(raw_op, validate_add_default=False)  # type: ignore[arg-type]
            except (TypeError, ValueError) as exc:
                raise DependencyAnalysisError(
                    f"Invalid scheduled operation at position {pos}: {exc}"
                ) from exc
            bucket = snapshot_buckets.get(snap)
            if not bucket:
                raise DependencyAnalysisError(
                    f"Scheduled operation at position {pos} does not match any "
                    "unmatched original operation snapshot."
                )
            matched_idx = bucket.popleft()
            try:
                orig_occ = graph.occurrences[matched_idx]
                expected_resolved = _derive_resolved_execution_default(
                    orig_occ.operation_snapshot
                )
                actual_resolved = _derive_resolved_execution_default(snap)
                if not frozen_bson_value_equals(actual_resolved, expected_resolved):
                    raise DependencyAnalysisError(
                        f"Resolved execution default mismatch at position {pos}."
                    )
            except ValueError as exc:
                raise DependencyAnalysisError(
                    f"Execution default validation failed at position {pos}: {exc}"
                ) from exc
            index_to_pos[matched_idx] = pos

    for edge in graph.edges:
        if index_to_pos[edge.source_index] >= index_to_pos[edge.target_index]:
            raise DependencyAnalysisError(
                f"Dependency violation: op[{edge.source_index}] must precede "
                f"op[{edge.target_index}] ({[c.value for c in edge.categories]} on "
                f"{edge.shared_fields})."
            )

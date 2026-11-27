"""Phase 2.4 operation dependency analysis and DAG construction."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Sequence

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


class DependencyKind(str, Enum):
    """Categories of intra-collection SCO ordering dependencies."""

    RAW = "RAW"
    WAR = "WAR"
    WAW = "WAW"
    SCHEMA_CREATE_USE = "SCHEMA_CREATE_USE"
    SCHEMA_REMOVE_CREATE = "SCHEMA_REMOVE_CREATE"
    SCHEMA_COLLISION = "SCHEMA_COLLISION"


class DependencyAnalysisError(ValueError):
    """Raised when dependency analysis rejects an input or detects a cycle."""


@dataclass(frozen=True)
class OperationFootprint:
    """Read/write sets and schema pre/postconditions for a single logical SCO."""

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
    """Directed Acyclic Graph (DAG) of SCO ordering constraints."""

    footprints: tuple[OperationFootprint, ...]
    edges: tuple[DependencyEdge, ...]
    adjacency: dict[int, tuple[int, ...]]
    in_degrees: dict[int, int]

    @property
    def node_count(self) -> int:
        return len(self.footprints)

    @property
    def edge_count(self) -> int:
        return len(self.edges)


def compute_footprint(index: int, op: SchemaChangeOperation) -> OperationFootprint:
    """Extract conservative read/write sets and logical schema pre/postconditions."""
    if isinstance(op, AddAttrOp):
        f = op.attribute
        dtype_label = op.data_type.value if op.data_type else "Untyped"
        return OperationFootprint(
            index=index,
            operation=op,
            collection=op.collection,
            operation_kind="ADD_ATTR",
            read_set=frozenset(),
            write_set=frozenset({f}),
            created_fields=frozenset({f}),
            removed_fields=frozenset(),
            required_existing_fields=frozenset(),
            required_absent_fields=frozenset({f}),
            precondition_summary=f"{op.collection}.{f} absent",
            postcondition_summary=f"{op.collection}.{f} added ({dtype_label})",
        )

    if isinstance(op, DeleteFeatureOp):
        fs = frozenset(op.attributes)
        joined = ", ".join(op.attributes)
        return OperationFootprint(
            index=index,
            operation=op,
            collection=op.collection,
            operation_kind="DELETE",
            read_set=frozenset(),
            write_set=fs,
            created_fields=frozenset(),
            removed_fields=fs,
            required_existing_fields=fs,
            required_absent_fields=frozenset(),
            precondition_summary=f"{op.collection}.{{{joined}}} exist",
            postcondition_summary=f"{op.collection}.{{{joined}}} removed",
        )

    if isinstance(op, RenameFeatureOp):
        src = op.source_attribute
        dst = op.target_attribute
        return OperationFootprint(
            index=index,
            operation=op,
            collection=op.collection,
            operation_kind="RENAME",
            read_set=frozenset({src}),
            write_set=frozenset({src, dst}),
            created_fields=frozenset({dst}),
            removed_fields=frozenset({src}),
            required_existing_fields=frozenset({src}),
            required_absent_fields=frozenset({dst}),
            precondition_summary=f"{op.collection}.{src} exists and {dst} absent",
            postcondition_summary=f"{op.collection}.{src} -> {dst} (type preserved)",
        )

    if isinstance(op, CastAttrOp):
        fs = frozenset(op.attributes)
        joined = ", ".join(op.attributes)
        return OperationFootprint(
            index=index,
            operation=op,
            collection=op.collection,
            operation_kind="CAST_ATTR",
            read_set=fs,
            write_set=fs,
            created_fields=frozenset(),
            removed_fields=frozenset(),
            required_existing_fields=fs,
            required_absent_fields=frozenset(),
            precondition_summary=f"{op.collection}.{{{joined}}} exist",
            postcondition_summary=f"{op.collection}.{{{joined}}} type -> {op.target_type.value}",
        )

    raise DependencyAnalysisError(
        f"Unsupported operation for dependency analysis: {type(op).__name__}"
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
    # category above, preserve ordering via WAW/collision guard.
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
    operations: Sequence[SchemaChangeOperation],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
) -> DependencyGraph:
    """Validate sequence against initial_schema and build the dependency DAG."""
    schema_validator = validator or LogicalSchemaValidator()
    try:
        schema_validator.validate_and_apply_sequence(initial_schema, operations)
    except (SchemaValidationError, UnsupportedOperationError) as exc:
        raise DependencyAnalysisError(
            f"Cannot build dependency graph for invalid operation sequence: {exc}"
        ) from exc

    footprints = tuple(compute_footprint(idx, op) for idx, op in enumerate(operations))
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
    )
    _verify_acyclic(graph)
    return graph


def _verify_acyclic(graph: DependencyGraph) -> None:
    """Verify DAG property via Kahn's algorithm; never delete operations on cycles."""
    in_deg = dict(graph.in_degrees)
    queue = [i for i in range(graph.node_count) if in_deg[i] == 0]
    visited = 0
    while queue:
        node = queue.pop(0)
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


def verify_dependency_order_preserved(
    graph: DependencyGraph,
    scheduled_operations: Sequence[SchemaChangeOperation],
) -> None:
    """Verify every DAG edge u -> v satisfies pos(u) < pos(v) in schedule."""
    op_id_to_pos = {id(op): pos for pos, op in enumerate(scheduled_operations)}
    if len(op_id_to_pos) != graph.node_count:
        raise DependencyAnalysisError(
            "Scheduled sequence does not preserve exact 1-to-1 logical operations."
        )
    for fp in graph.footprints:
        if id(fp.operation) not in op_id_to_pos:
            raise DependencyAnalysisError(
                f"Operation[{fp.index}] missing from scheduled sequence."
            )
    for edge in graph.edges:
        src_op = graph.footprints[edge.source_index].operation
        dst_op = graph.footprints[edge.target_index].operation
        if op_id_to_pos[id(src_op)] >= op_id_to_pos[id(dst_op)]:
            raise DependencyAnalysisError(
                f"Dependency violation: op[{edge.source_index}] must precede "
                f"op[{edge.target_index}] ({[c.value for c in edge.categories]} on "
                f"{edge.shared_fields})."
            )

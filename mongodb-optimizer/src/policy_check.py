"""Independent graph-free C4/P1 policy verification and planning-attempt binding (Phase 3.2R).

Intentionally decoupled from `src/scheduler.py` helpers so off-policy candidates or
corrupted scheduler family/touch classifications are detected before schema-revalidation
fallback authorization and before execution-plan admission, without building extra DAGs.
"""

from __future__ import annotations

from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import itertools
from typing import Any, Iterator, Sequence
import uuid

from .dependency import (
    DependencyAnalysisError,
    compute_footprint,
    verify_dependency_order_graph_free,
    verify_occurrence_sequence,
)
from .occurrences import (
    IndexedOccurrence,
    _guard_frozen_dataclass_reinit,
    operation_snapshots_equal,
)
from .schema import LogicalSchema, SchemaValidationError, UnsupportedOperationError, validate_sco_scope
from .types import DataType, frozen_bson_value_equals

_ALLOWED_POLICY_LABELS = frozenset({"C4", "P1(explicit_dag)", "P1(prefix_ready)"})
_ATTEMPT_COUNTER = itertools.count(1)


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class PolicyVerificationEvidence:
    """Immutable evidence emitted by the independent graph-free policy checker."""

    config_label: str
    original_count: int
    expected_indices: tuple[int, ...]
    families_by_index: tuple[str, ...]
    verified_candidate_indices: tuple[int, ...]


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class PlanningAttemptContext:
    """Unique request-bound identity and authoritative inputs for one planning invocation."""

    attempt_id: str
    requested_config_value: str
    requested_scheduler_representation: str | None
    expected_config_label: str | None
    initial_schema_signature: tuple[Any, ...]
    expected_final_schema_signature: tuple[Any, ...]
    trusted_occurrences: tuple[IndexedOccurrence, ...]


_ACTIVE_PLANNING_ATTEMPT: ContextVar[PlanningAttemptContext | None] = ContextVar(
    "sco_active_planning_attempt",
    default=None,
)


def canonical_schema_signature(schema: LogicalSchema) -> tuple[Any, ...]:
    """Build an immutable exact signature of DB name, collections, fields, and declared types."""
    if not isinstance(schema, LogicalSchema):
        raise TypeError(f"Expected LogicalSchema, got {type(schema).__name__}.")
    return (
        schema.name,
        tuple(
            sorted(
                (
                    coll.name,
                    tuple(
                        sorted(
                            (field.name, field.data_type.value if type(field.data_type) is DataType else field.data_type)
                            for field in coll.fields.values()
                        )
                    ),
                )
                for coll in schema.collections.values()
            )
        ),
    )


def occurrence_tuples_equal(
    left: Sequence[IndexedOccurrence],
    right: Sequence[IndexedOccurrence],
) -> bool:
    """Compare two IndexedOccurrence sequences under exact raw snapshot and resolved BSON equality."""
    if len(left) != len(right):
        return False
    for a, b in zip(left, right):
        if not isinstance(a, IndexedOccurrence) or not isinstance(b, IndexedOccurrence):
            return False
        if a.original_index != b.original_index:
            return False
        if a.has_resolved_execution_data is not b.has_resolved_execution_data:
            return False
        if not operation_snapshots_equal(a.operation_snapshot, b.operation_snapshot):
            return False
        if not frozen_bson_value_equals(
            a._raw_resolved_default_value(), b._raw_resolved_default_value()
        ):
            return False
    return True


def create_planning_attempt(
    *,
    requested_config_value: str,
    requested_scheduler_representation: str | None,
    expected_config_label: str | None,
    initial_schema: LogicalSchema,
    expected_final_schema: LogicalSchema,
    trusted_occurrences: Sequence[IndexedOccurrence],
) -> PlanningAttemptContext:
    """Create a fresh unique request-bound planning-attempt context."""
    attempt_id = f"{next(_ATTEMPT_COUNTER)}:{uuid.uuid4().hex}"
    return PlanningAttemptContext(
        attempt_id=attempt_id,
        requested_config_value=requested_config_value,
        requested_scheduler_representation=requested_scheduler_representation,
        expected_config_label=expected_config_label,
        initial_schema_signature=canonical_schema_signature(initial_schema),
        expected_final_schema_signature=canonical_schema_signature(expected_final_schema),
        trusted_occurrences=tuple(trusted_occurrences),
    )


def get_active_planning_attempt() -> PlanningAttemptContext | None:
    """Return the active ContextVar-scoped PlanningAttemptContext, or None outside planning."""
    return _ACTIVE_PLANNING_ATTEMPT.get()


@contextmanager
def planning_attempt_scope(
    context: PlanningAttemptContext,
) -> Iterator[PlanningAttemptContext]:
    """Activate a PlanningAttemptContext cleanly with guaranteed ContextVar restoration."""
    token = _ACTIVE_PLANNING_ATTEMPT.set(context)
    try:
        yield context
    finally:
        _ACTIVE_PLANNING_ATTEMPT.reset(token)


def independent_stage_family(occ: IndexedOccurrence) -> str:
    """Independently derive consolidation stage family directly from authoritative operation kind."""
    if not isinstance(occ, IndexedOccurrence):
        raise DependencyAnalysisError(
            f"Expected IndexedOccurrence for independent family classification, got {type(occ).__name__}."
        )
    kind = occ.operation_snapshot.operation_kind
    if kind in ("ADD_ATTR", "CAST_ATTR"):
        return "SET_ADD"
    if kind == "DELETE":
        return "UNSET"
    if kind == "RENAME":
        return "RENAME"
    raise DependencyAnalysisError(
        f"Unsupported operation_kind {kind!r} during independent policy verification."
    )


def independent_touched_fields(occ: IndexedOccurrence) -> frozenset[str]:
    """Independently extract touched top-level fields and validate against trusted footprint."""
    if not isinstance(occ, IndexedOccurrence):
        raise DependencyAnalysisError(
            f"Expected IndexedOccurrence for independent touch extraction, got {type(occ).__name__}."
        )
    snap = occ.operation_snapshot
    try:
        validate_sco_scope(snap.to_operation())
    except (SchemaValidationError, UnsupportedOperationError, ValueError, TypeError) as exc:
        raise DependencyAnalysisError(
            f"Occurrence[{occ.original_index}] failed independent scope validation: {exc}"
        ) from exc

    kind = snap.operation_kind
    if kind == "ADD_ATTR":
        if not snap.attribute:
            raise DependencyAnalysisError(f"ADD_ATTR[{occ.original_index}] missing attribute.")
        touches = frozenset({snap.attribute})
    elif kind in ("DELETE", "CAST_ATTR"):
        if not snap.attributes:
            raise DependencyAnalysisError(f"{kind}[{occ.original_index}] missing attributes.")
        touches = frozenset(snap.attributes)
    elif kind == "RENAME":
        if not snap.source_attribute or not snap.target_attribute:
            raise DependencyAnalysisError(f"RENAME[{occ.original_index}] missing source/target.")
        touches = frozenset({snap.source_attribute, snap.target_attribute})
    else:
        raise DependencyAnalysisError(
            f"Unsupported operation_kind {kind!r} at occurrence[{occ.original_index}]."
        )

    fp_touches = compute_footprint(occ).touched_fields
    if touches != fp_touches:
        raise DependencyAnalysisError(
            f"Footprint touch mismatch at occurrence[{occ.original_index}]: "
            f"expected {sorted(touches)}, got {sorted(fp_touches)}."
        )
    return touches


def _expected_c4_indices(
    buckets: dict[str, list[IndexedOccurrence]],
    touches_by_idx: Sequence[frozenset[str]],
    families_by_idx: Sequence[str],
) -> tuple[int, ...]:
    """Compute exact C4 rolling-barrier greedy index order without invoking scheduler helpers."""
    expected: list[int] = []
    for bucket in buckets.values():
        work: deque[IndexedOccurrence] = deque(bucket)
        while work:
            seed = work.popleft()
            seed_idx = seed.original_index
            seed_fam = families_by_idx[seed_idx]
            expected.append(seed_idx)
            if seed_fam == "RENAME":
                continue

            blocked_fields: set[str] = set()
            deferred: deque[IndexedOccurrence] = deque()
            while work:
                cand = work.popleft()
                cand_idx = cand.original_index
                t_cand = touches_by_idx[cand_idx]
                if families_by_idx[cand_idx] == seed_fam and t_cand.isdisjoint(blocked_fields):
                    expected.append(cand_idx)
                else:
                    deferred.append(cand)
                    blocked_fields.update(t_cand)
            work = deferred
    return tuple(expected)


def _expected_p1_indices(
    buckets: dict[str, list[IndexedOccurrence]],
    touches_by_idx: Sequence[frozenset[str]],
    families_by_idx: Sequence[str],
) -> tuple[int, ...]:
    """Compute exact graph-free P1 index order including blocked-middle propagation & RENAME affinity."""
    expected: list[int] = []
    for bucket in buckets.values():
        rem = list(bucket)
        active_family: str | None = None
        while rem:
            prefix_touched: set[str] = set()
            ready_positions: list[int] = []
            for pos, occ in enumerate(rem):
                t_fields = touches_by_idx[occ.original_index]
                if t_fields.isdisjoint(prefix_touched):
                    ready_positions.append(pos)
                prefix_touched.update(t_fields)

            if not ready_positions:  # pragma: no cover
                raise DependencyAnalysisError("Independent P1 policy scan found empty ready frontier.")

            if active_family is None:
                chosen_pos = ready_positions[0]
            else:
                chosen_pos = min(
                    ready_positions,
                    key=lambda pos: (
                        0 if families_by_idx[rem[pos].original_index] == active_family else 1,
                        1 if families_by_idx[rem[pos].original_index] == "RENAME" else 0,
                        rem[pos].original_index,
                    ),
                )
            chosen = rem.pop(chosen_pos)
            chosen_idx = chosen.original_index
            expected.append(chosen_idx)
            active_family = families_by_idx[chosen_idx]
    return tuple(expected)


def verify_candidate_policy_independently(
    trusted_occurrences: Sequence[IndexedOccurrence],
    candidate_occurrences: Sequence[IndexedOccurrence],
    *,
    config_label: str,
) -> PolicyVerificationEvidence:
    """Verify exact bijection, provenance, dependency order, and C4/P1 policy without building DAGs."""
    if config_label not in _ALLOWED_POLICY_LABELS:
        raise ValueError(f"Unsupported policy verification config_label: {config_label!r}.")

    trusted_tuple = tuple(trusted_occurrences)
    candidate_tuple = tuple(candidate_occurrences)
    verify_occurrence_sequence(trusted_tuple, candidate_tuple)
    verify_dependency_order_graph_free(trusted_tuple, candidate_tuple)

    n = len(trusted_tuple)
    touches_by_idx: list[frozenset[str]] = [frozenset()] * n
    families_by_idx: list[str] = [""] * n
    buckets: dict[str, list[IndexedOccurrence]] = {}

    for occ in trusted_tuple:
        idx = occ.original_index
        touches_by_idx[idx] = independent_touched_fields(occ)
        families_by_idx[idx] = independent_stage_family(occ)
        buckets.setdefault(occ.collection, []).append(occ)

    # Secondary independent graph-free intra-collection field order check using independent touches.
    last_seen_by_field: dict[tuple[str, str], int] = {}
    for occ in candidate_tuple:
        idx = occ.original_index
        coll = occ.collection
        for fname in touches_by_idx[idx]:
            prev = last_seen_by_field.get((coll, fname))
            if prev is not None and idx < prev:
                raise DependencyAnalysisError(
                    f"Independent dependency order check failed: op[{idx}] precedes op[{prev}] "
                    f"on {coll}.{fname}."
                )
            last_seen_by_field[(coll, fname)] = idx

    if config_label == "C4":
        expected_indices = _expected_c4_indices(buckets, touches_by_idx, families_by_idx)
    else:
        expected_indices = _expected_p1_indices(buckets, touches_by_idx, families_by_idx)

    actual_indices = tuple(occ.original_index for occ in candidate_tuple)
    if actual_indices != expected_indices:
        raise DependencyAnalysisError(
            f"Candidate schedule violates exact {config_label} policy: "
            f"expected indices {expected_indices}, got {actual_indices}."
        )

    return PolicyVerificationEvidence(
        config_label=config_label,
        original_count=n,
        expected_indices=expected_indices,
        families_by_index=tuple(families_by_idx),
        verified_candidate_indices=actual_indices,
    )

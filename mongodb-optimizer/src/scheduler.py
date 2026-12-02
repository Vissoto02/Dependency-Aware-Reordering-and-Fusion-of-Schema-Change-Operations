"""Phase 2.4/3.1/3.2B deterministic schedulers: explicit-DAG P1, prefix-ready P1, and C4."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from enum import Enum
from typing import Any, Sequence
import weakref

from .dependency import (
    DependencyAnalysisError,
    DependencyGraph,
    build_dependency_graph,
    compute_footprint,
    verify_dependency_order_graph_free,
    verify_dependency_order_preserved,
)
from .grouping import count_occurrence_displacements
from .occurrences import IndexedOccurrence, _guard_frozen_dataclass_reinit
from .operations import SchemaChangeOperation
from .policy_check import (
    PlanningAttemptContext,
    PolicyVerificationEvidence,
    canonical_schema_signature,
    get_active_planning_attempt,
    occurrence_tuples_equal,
    verify_candidate_policy_independently,
)
from .schema import (
    LogicalSchema,
    LogicalSchemaValidator,
    SchemaValidationError,
    UnsupportedOperationError,
)


class P1Representation(str, Enum):
    """Algorithmic implementation variants for the deterministic P1 policy."""

    EXPLICIT_DAG = "explicit_dag"
    PREFIX_READY = "prefix_ready"


class ReorderedScheduleSchemaRejectionError(SchemaValidationError):
    """Expected post-reorder schema revalidation failure (Phase 3.2C fallback hook)."""

    def __init__(
        self,
        *,
        config_label: str,
        reason: str,
        original_error: Exception,
    ) -> None:
        self.config_label = config_label
        self.reason = reason
        self.original_error = original_error
        super().__init__(
            f"{config_label} reordered schedule rejected during post-reorder schema "
            f"revalidation: {reason}"
        )


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class _AuthenticRevalidationRejection:
    """Internal origin record bound strictly to one active planning attempt and policy-verified candidate."""

    attempt_id: str
    requested_config_value: str
    requested_scheduler_representation: str | None
    config_label: str
    initial_schema_signature: tuple[Any, ...]
    expected_final_schema_signature: tuple[Any, ...]
    trusted_occurrences: tuple[IndexedOccurrence, ...]
    rejected_candidate_occurrences: tuple[IndexedOccurrence, ...]
    policy_evidence: PolicyVerificationEvidence
    original_error_type: str
    original_error_message: str


_REVALIDATION_REJECTIONS: dict[
    int,
    tuple[weakref.ref[ReorderedScheduleSchemaRejectionError], _AuthenticRevalidationRejection],
] = {}


def _register_authentic_revalidation_rejection(
    err: ReorderedScheduleSchemaRejectionError,
    evidence: _AuthenticRevalidationRejection,
) -> None:
    err_id = id(err)

    def _cleanup(
        dead_ref: weakref.ref[ReorderedScheduleSchemaRejectionError],
        *,
        key: int = err_id,
    ) -> None:
        slot = _REVALIDATION_REJECTIONS.get(key)
        if slot is not None and slot[0] is dead_ref:
            _REVALIDATION_REJECTIONS.pop(key, None)

    ref = weakref.ref(err, _cleanup)
    _REVALIDATION_REJECTIONS[err_id] = (ref, evidence)


def _purge_attempt_rejections(attempt_id: str) -> None:
    """Discard any unconsumed revalidation rejection tokens bound to an ended planning attempt."""
    stale_keys = [
        key
        for key, (_ref, ev) in _REVALIDATION_REJECTIONS.items()
        if ev.attempt_id == attempt_id
    ]
    for key in stale_keys:
        _REVALIDATION_REJECTIONS.pop(key, None)


def _consume_authentic_revalidation_rejection(
    err: ReorderedScheduleSchemaRejectionError,
    *,
    expected_attempt: PlanningAttemptContext,
    expected_label: str,
) -> _AuthenticRevalidationRejection | None:
    """Verify exact planning-attempt, request, candidate, and policy correspondence and consume once."""
    slot = _REVALIDATION_REJECTIONS.get(id(err))
    if slot is None:
        return None
    ref, evidence = slot
    if ref() is not err:
        return None
    if evidence.attempt_id != expected_attempt.attempt_id:
        return None
    _REVALIDATION_REJECTIONS.pop(id(err), None)

    if (
        evidence.requested_config_value != expected_attempt.requested_config_value
        or evidence.requested_scheduler_representation
        != expected_attempt.requested_scheduler_representation
        or evidence.config_label != expected_label
        or expected_attempt.expected_config_label != expected_label
        or evidence.initial_schema_signature != expected_attempt.initial_schema_signature
        or evidence.expected_final_schema_signature
        != expected_attempt.expected_final_schema_signature
        or not occurrence_tuples_equal(
            evidence.trusted_occurrences, expected_attempt.trusted_occurrences
        )
        or type(err.original_error).__name__ != evidence.original_error_type
        or str(err.original_error) != evidence.original_error_message
    ):
        return None

    try:
        rechecked_policy = verify_candidate_policy_independently(
            expected_attempt.trusted_occurrences,
            evidence.rejected_candidate_occurrences,
            config_label=expected_label,
        )
    except DependencyAnalysisError:
        return None
    if rechecked_policy != evidence.policy_evidence:
        return None
    return evidence


def _revalidate_reordered_candidate(
    *,
    config_label: str,
    original_occurrences: tuple[IndexedOccurrence, ...],
    scheduled_occurrences: tuple[IndexedOccurrence, ...],
    original_final: LogicalSchema,
    initial_schema: LogicalSchema,
    schema_validator: LogicalSchemaValidator,
) -> LogicalSchema:
    """Verify exact policy adherence before entering schema revalidation; bind rejections to active attempt."""
    active_attempt = get_active_planning_attempt()
    if active_attempt is not None:
        if active_attempt.expected_config_label != config_label:
            raise DependencyAnalysisError(
                f"Scheduler revalidation config_label {config_label!r} mismatches active "
                f"planning attempt label {active_attempt.expected_config_label!r}."
            )
        if canonical_schema_signature(initial_schema) != active_attempt.initial_schema_signature:
            raise DependencyAnalysisError(
                "Initial logical schema does not match active planning attempt identity."
            )
        if canonical_schema_signature(original_final) != active_attempt.expected_final_schema_signature:
            raise DependencyAnalysisError(
                "Expected final logical schema does not match active planning attempt."
            )
        if not occurrence_tuples_equal(original_occurrences, active_attempt.trusted_occurrences):
            raise DependencyAnalysisError(
                "Scheduler occurrence provenance does not match active planning attempt."
            )
        authoritative_original = active_attempt.trusted_occurrences
    else:
        authoritative_original = original_occurrences

    policy_evidence = verify_candidate_policy_independently(
        authoritative_original,
        scheduled_occurrences,
        config_label=config_label,
    )

    try:
        revalidated_final = schema_validator.validate_and_apply_sequence(
            initial_schema, scheduled_occurrences
        )
    except SchemaValidationError as exc:
        if isinstance(
            exc, (UnsupportedOperationError, ReorderedScheduleSchemaRejectionError)
        ):
            raise
        err = ReorderedScheduleSchemaRejectionError(
            config_label=config_label,
            reason=str(exc),
            original_error=exc,
        )
        if active_attempt is not None and get_active_planning_attempt() is active_attempt:
            _register_authentic_revalidation_rejection(
                err,
                _AuthenticRevalidationRejection(
                    attempt_id=active_attempt.attempt_id,
                    requested_config_value=active_attempt.requested_config_value,
                    requested_scheduler_representation=(
                        active_attempt.requested_scheduler_representation
                    ),
                    config_label=config_label,
                    initial_schema_signature=active_attempt.initial_schema_signature,
                    expected_final_schema_signature=(
                        active_attempt.expected_final_schema_signature
                    ),
                    trusted_occurrences=active_attempt.trusted_occurrences,
                    rejected_candidate_occurrences=tuple(scheduled_occurrences),
                    policy_evidence=policy_evidence,
                    original_error_type=type(exc).__name__,
                    original_error_message=str(exc),
                ),
            )
        raise err from exc

    _verify_reordered_schema_matches(
        original_final, revalidated_final, config_label=config_label
    )
    return revalidated_final


@dataclass(frozen=True)
class ScheduleResult:
    """Output of dependency-aware topological scheduling (explicit-DAG P1)."""

    original_operations: tuple[SchemaChangeOperation, ...]
    scheduled_operations: tuple[SchemaChangeOperation, ...]
    graph: DependencyGraph
    final_schema: LogicalSchema
    reordered_op_count: int
    fell_back_to_original: bool = False
    fallback_reason: str | None = None
    original_occurrences: tuple[IndexedOccurrence, ...] = ()
    scheduled_occurrences: tuple[IndexedOccurrence, ...] = ()
    step_ready_index_sets: tuple[frozenset[int], ...] = ()


@dataclass(frozen=True)
class C4ScheduleResult:
    """Output of C4 rolling-barrier greedy scheduling (no DAG constructed)."""

    original_operations: tuple[SchemaChangeOperation, ...]
    scheduled_operations: tuple[SchemaChangeOperation, ...]
    final_schema: LogicalSchema
    reordered_op_count: int
    batch_count: int
    original_occurrences: tuple[IndexedOccurrence, ...] = ()
    scheduled_occurrences: tuple[IndexedOccurrence, ...] = ()


@dataclass(frozen=True)
class PrefixReadyScheduleResult:
    """Output of graph-free prefix-ready P1 scheduling (no DAG constructed)."""

    original_operations: tuple[SchemaChangeOperation, ...]
    scheduled_operations: tuple[SchemaChangeOperation, ...]
    final_schema: LogicalSchema
    reordered_op_count: int
    original_occurrences: tuple[IndexedOccurrence, ...] = ()
    scheduled_occurrences: tuple[IndexedOccurrence, ...] = ()
    step_ready_index_sets: tuple[frozenset[int], ...] = ()


def _consolidation_family(operation_kind: str) -> str:
    """Map an SCO operation_kind to its pipeline stage family."""
    if operation_kind in ("ADD_ATTR", "CAST_ATTR"):
        return "SET_ADD"
    if operation_kind == "DELETE":
        return "UNSET"
    if operation_kind == "RENAME":
        return "RENAME"
    return "OTHER"


def schedule_operations(
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
    record_ready_sets: bool = False,
    raise_on_revalidation_failure: bool = False,
) -> ScheduleResult:
    """Deterministically reorder operations via DAG topological sort (P1 policy).

    Priority rules among ready (in_degree == 0) operations:
    1. Collection locality: stay on the current collection while ready ops exist.
    2. Stage-family affinity: within the same collection, prefer matching the
       active stage family (SET_ADD vs UNSET) to promote stage consolidation.
    3. Original occurrence index order: break ties by smallest original_index.

    Occurrence bijection, snapshot equality, and dependency ordering invariants
    fail loudly (DependencyAnalysisError) rather than hiding behind fallback.
    When `raise_on_revalidation_failure=False` (legacy Phase 2.4 compatibility),
    post-schedule logical schema validation failure returns `fell_back_to_original=True`;
    production execution plans pass `raise_on_revalidation_failure=True` so expected
    revalidation failures raise `ReorderedScheduleSchemaRejectionError` cleanly.
    """
    schema_validator = validator or LogicalSchemaValidator()
    original_occurrences, original_final = schema_validator.validate_and_snapshot_sequence(
        initial_schema, operations
    )
    original_ops = tuple(occ.to_operation() for occ in original_occurrences)

    graph = build_dependency_graph(
        original_occurrences, initial_schema, validator=schema_validator
    )

    if graph.node_count == 0:
        return ScheduleResult(
            original_operations=(),
            scheduled_operations=(),
            graph=graph,
            final_schema=original_final,
            reordered_op_count=0,
            original_occurrences=(),
            scheduled_occurrences=(),
        )

    in_deg = dict(graph.in_degrees)
    ready: list[int] = sorted(i for i in range(graph.node_count) if in_deg[i] == 0)
    scheduled_indices: list[int] = []
    ready_history: list[frozenset[int]] = []
    current_collection: str | None = None
    last_family_by_coll: dict[str, str] = {}

    while ready:
        if record_ready_sets:
            ready_history.append(frozenset(ready))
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
                and _consolidation_family(graph.footprints[idx].operation_kind)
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
                        if _consolidation_family(graph.footprints[idx].operation_kind)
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
            chosen_fp.operation_kind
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

    scheduled_occurrences = tuple(original_occurrences[i] for i in scheduled_indices)
    scheduled_ops = tuple(occ.to_operation() for occ in scheduled_occurrences)

    # Invariant errors (missing/duplicate occurrences, corrupted snapshots,
    # broken DAG dependency edges) MUST fail visibly and never mask behind fallback.
    verify_dependency_order_preserved(graph, scheduled_occurrences)
    verify_dependency_order_graph_free(original_occurrences, scheduled_occurrences)

    if raise_on_revalidation_failure:
        revalidated_final = _revalidate_reordered_candidate(
            config_label="P1(explicit_dag)",
            original_occurrences=original_occurrences,
            scheduled_occurrences=scheduled_occurrences,
            original_final=original_final,
            initial_schema=initial_schema,
            schema_validator=schema_validator,
        )
    else:
        try:
            revalidated_final = schema_validator.validate_and_apply_sequence(
                initial_schema, scheduled_occurrences
            )
        except SchemaValidationError as exc:
            if isinstance(
                exc, (UnsupportedOperationError, ReorderedScheduleSchemaRejectionError)
            ):
                raise
            verify_dependency_order_preserved(graph, original_occurrences)
            return ScheduleResult(
                original_operations=original_ops,
                scheduled_operations=original_ops,
                graph=graph,
                final_schema=original_final,
                reordered_op_count=0,
                fell_back_to_original=True,
                fallback_reason=str(exc),
                original_occurrences=original_occurrences,
                scheduled_occurrences=original_occurrences,
            )

        _verify_reordered_schema_matches(
            original_final, revalidated_final, config_label="P1(explicit_dag)"
        )

    return ScheduleResult(
        original_operations=original_ops,
        scheduled_operations=scheduled_ops,
        graph=graph,
        final_schema=revalidated_final,
        reordered_op_count=count_occurrence_displacements(scheduled_occurrences),
        original_occurrences=original_occurrences,
        scheduled_occurrences=scheduled_occurrences,
        step_ready_index_sets=tuple(ready_history) if record_ready_sets else (),
    )


def _prepare_bucketed_occurrences(
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    schema_validator: LogicalSchemaValidator,
) -> tuple[
    tuple[IndexedOccurrence, ...],
    LogicalSchema,
    dict[str, list[IndexedOccurrence]],
    list[frozenset[str]],
    list[str],
]:
    """Validate sequence upfront and precompute per-collection buckets, touches, and families."""
    original_occurrences, original_final = schema_validator.validate_and_snapshot_sequence(
        initial_schema, operations
    )
    buckets: dict[str, list[IndexedOccurrence]] = {}
    touches_by_idx: list[frozenset[str]] = [frozenset()] * len(original_occurrences)
    fam_by_idx: list[str] = [""] * len(original_occurrences)
    for occ in original_occurrences:
        idx = occ.original_index
        touches_by_idx[idx] = compute_footprint(occ).touched_fields
        fam_by_idx[idx] = _consolidation_family(occ.operation_kind)
        buckets.setdefault(occ.collection, []).append(occ)
    return original_occurrences, original_final, buckets, touches_by_idx, fam_by_idx


def _prefix_ready_positions(
    remaining: Sequence[IndexedOccurrence],
    touches_by_idx: Sequence[frozenset[str]],
) -> list[int]:
    """Compute ready positions via left-to-right prefix-touch scan.

    ALWAYS adds touched fields of EVERY scanned occurrence (even blocked ones) to
    `prefix_touched` so transitive blocking chains (e.g. `CAST x; CAST(x,y); CAST y`)
    remain strictly blocked.
    """
    prefix_touched: set[str] = set()
    ready_positions: list[int] = []
    for pos, occ in enumerate(remaining):
        t_fields = touches_by_idx[occ.original_index]
        if t_fields.isdisjoint(prefix_touched):
            ready_positions.append(pos)
        prefix_touched.update(t_fields)
    return ready_positions


def _verify_reordered_schema_matches(
    expected_final: LogicalSchema,
    revalidated_final: LogicalSchema,
    *,
    config_label: str,
) -> None:
    if (
        revalidated_final.name != expected_final.name
        or sorted(revalidated_final.collections) != sorted(expected_final.collections)
    ):
        raise DependencyAnalysisError(
            f"{config_label}: unexpected final schema collection drift after reordering."
        )
    for cname, ecoll in expected_final.collections.items():
        rcoll = revalidated_final.collections[cname]
        if sorted(rcoll.fields) != sorted(ecoll.fields):
            raise DependencyAnalysisError(
                f"{config_label}: unexpected final schema field drift on {cname!r}."
            )
        for fname, efield in ecoll.fields.items():
            if rcoll.fields[fname].data_type is not efield.data_type:
                raise DependencyAnalysisError(
                    f"{config_label}: unexpected final schema type drift on {cname}.{fname}."
                )


def schedule_c4_rolling_barrier(
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
) -> C4ScheduleResult:
    """Schedule SCOs using C4 rolling-barrier greedy batching (Document 10 Section 12).

    Graph-free scheduler: does not construct an explicit dependency DAG or invoke P1.
    Raises `ReorderedScheduleSchemaRejectionError` cleanly on expected post-reorder
    schema validation failure without silently falling back to C2 (Phase 3.2C handles
    full fallback orchestration). Raises `DependencyAnalysisError` loudly on invariants.
    """
    schema_validator = validator or LogicalSchemaValidator()
    original_occurrences, original_final, buckets, touches_by_idx, fam_by_idx = (
        _prepare_bucketed_occurrences(operations, initial_schema, schema_validator)
    )
    original_ops = tuple(occ.to_operation() for occ in original_occurrences)

    if not original_occurrences:
        return C4ScheduleResult(
            original_operations=(),
            scheduled_operations=(),
            final_schema=original_final,
            reordered_op_count=0,
            batch_count=0,
            original_occurrences=(),
            scheduled_occurrences=(),
        )

    scheduled_list: list[IndexedOccurrence] = []
    batch_count = 0

    for bucket in buckets.values():
        work: deque[IndexedOccurrence] = deque(bucket)
        while work:
            seed = work.popleft()
            seed_fam = fam_by_idx[seed.original_index]
            batch_count += 1
            scheduled_list.append(seed)
            if seed_fam == "RENAME":
                continue

            blocked_fields: set[str] = set()
            deferred: deque[IndexedOccurrence] = deque()
            while work:
                cand = work.popleft()
                cand_idx = cand.original_index
                t_cand = touches_by_idx[cand_idx]
                if fam_by_idx[cand_idx] == seed_fam and t_cand.isdisjoint(blocked_fields):
                    scheduled_list.append(cand)
                else:
                    deferred.append(cand)
                    blocked_fields.update(t_cand)
            work = deferred

    scheduled_occurrences = tuple(scheduled_list)
    verify_dependency_order_graph_free(original_occurrences, scheduled_occurrences)

    revalidated_final = _revalidate_reordered_candidate(
        config_label="C4",
        original_occurrences=original_occurrences,
        scheduled_occurrences=scheduled_occurrences,
        original_final=original_final,
        initial_schema=initial_schema,
        schema_validator=schema_validator,
    )
    return C4ScheduleResult(
        original_operations=original_ops,
        scheduled_operations=tuple(occ.to_operation() for occ in scheduled_occurrences),
        final_schema=revalidated_final,
        reordered_op_count=count_occurrence_displacements(scheduled_occurrences),
        batch_count=batch_count,
        original_occurrences=original_occurrences,
        scheduled_occurrences=scheduled_occurrences,
    )


def schedule_operations_prefix_ready(
    operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    initial_schema: LogicalSchema,
    *,
    validator: LogicalSchemaValidator | None = None,
    record_ready_sets: bool = False,
) -> PrefixReadyScheduleResult:
    """Schedule SCOs using graph-free prefix-ready P1 policy (Document 10 Section 11).

    Computes ready operations directly per step without invoking `build_dependency_graph`,
    explicit full-DAG scheduling, or sparse dependency graphs. Produces the exact same
    step-by-step ready sets and schedule as explicit-DAG P1 under the 4-SCO model.
    """
    schema_validator = validator or LogicalSchemaValidator()
    original_occurrences, original_final, buckets, touches_by_idx, fam_by_idx = (
        _prepare_bucketed_occurrences(operations, initial_schema, schema_validator)
    )
    original_ops = tuple(occ.to_operation() for occ in original_occurrences)

    if not original_occurrences:
        return PrefixReadyScheduleResult(
            original_operations=(),
            scheduled_operations=(),
            final_schema=original_final,
            reordered_op_count=0,
            original_occurrences=(),
            scheduled_occurrences=(),
            step_ready_index_sets=(),
        )

    other_coll_ready: dict[str, frozenset[int]] = {}
    if record_ready_sets:
        for coll_name, bucket in buckets.items():
            other_coll_ready[coll_name] = frozenset(
                bucket[pos].original_index
                for pos in _prefix_ready_positions(bucket, touches_by_idx)
            )

    scheduled_list: list[IndexedOccurrence] = []
    ready_history: list[frozenset[int]] = []

    for coll_name, bucket in buckets.items():
        rem = list(bucket)
        active_family: str | None = None
        if record_ready_sets:
            other_coll_ready.pop(coll_name, None)

        while rem:
            ready_positions = _prefix_ready_positions(rem, touches_by_idx)
            if record_ready_sets:
                active_ready = {rem[pos].original_index for pos in ready_positions}
                for rem_set in other_coll_ready.values():
                    active_ready.update(rem_set)
                ready_history.append(frozenset(active_ready))

            if active_family is None:
                # Collection start: earliest ready occurrence with zero family penalty.
                chosen_pos = ready_positions[0]
            else:
                chosen_pos = min(
                    ready_positions,
                    key=lambda pos: (
                        0 if fam_by_idx[rem[pos].original_index] == active_family else 1,
                        1 if fam_by_idx[rem[pos].original_index] == "RENAME" else 0,
                        rem[pos].original_index,
                    ),
                )

            chosen_occ = rem.pop(chosen_pos)
            scheduled_list.append(chosen_occ)
            active_family = fam_by_idx[chosen_occ.original_index]

    scheduled_occurrences = tuple(scheduled_list)
    verify_dependency_order_graph_free(original_occurrences, scheduled_occurrences)

    revalidated_final = _revalidate_reordered_candidate(
        config_label="P1(prefix_ready)",
        original_occurrences=original_occurrences,
        scheduled_occurrences=scheduled_occurrences,
        original_final=original_final,
        initial_schema=initial_schema,
        schema_validator=schema_validator,
    )
    return PrefixReadyScheduleResult(
        original_operations=original_ops,
        scheduled_operations=tuple(occ.to_operation() for occ in scheduled_occurrences),
        final_schema=revalidated_final,
        reordered_op_count=count_occurrence_displacements(scheduled_occurrences),
        original_occurrences=original_occurrences,
        scheduled_occurrences=scheduled_occurrences,
        step_ready_index_sets=tuple(ready_history) if record_ready_sets else (),
    )

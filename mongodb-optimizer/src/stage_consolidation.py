"""Phase 2.4 shared safe aggregation pipeline stage consolidation module."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Sequence

from .fusion_feasibility import OperationTranslation


@dataclass(frozen=True)
class TaggedStage:
    """Pipeline stage paired with provenance and conservative protection flag."""

    source_kind: str
    stage: dict[str, Any]
    is_protected: bool


@dataclass(frozen=True)
class ConsolidationDecision:
    """Audit record explaining why an adjacent stage pair merged or was refused."""

    left_kind: str
    right_kind: str
    merged: bool
    reason: str


@dataclass(frozen=True)
class ConsolidatedPipeline:
    """Result of consolidating adjacent compatible aggregation pipeline stages."""

    stages_before: tuple[dict[str, Any], ...]
    stages_after: list[dict[str, Any]]
    stages_before_count: int
    stages_after_count: int
    stages_eliminated: int
    decisions: tuple[ConsolidationDecision, ...]


def extract_referenced_fields(expr: Any) -> set[str]:
    """Extract top-level field names referenced by a MongoDB aggregation expression.

    Literal values wrapped in `{"$literal": ...}` reference zero fields.
    System variables starting with `$$` (e.g., `$$REMOVE`) are ignored.
    """
    if isinstance(expr, str):
        if expr.startswith("$$"):
            return set()
        if expr.startswith("$") and len(expr) > 1:
            root = expr[1:].split(".", 1)[0]
            return {root}
        return set()

    if isinstance(expr, list):
        refs: set[str] = set()
        for item in expr:
            refs.update(extract_referenced_fields(item))
        return refs

    if isinstance(expr, dict):
        if "$literal" in expr:
            return set()
        refs = set()
        for val in expr.values():
            refs.update(extract_referenced_fields(val))
        return refs

    return set()


def _stage_operator(stage: dict[str, Any]) -> str:
    if len(stage) != 1:
        raise ValueError(f"Expected single-key pipeline stage, got: {stage!r}")
    return next(iter(stage.keys()))


def _try_merge_adjacent(
    left: TaggedStage,
    right: TaggedStage,
) -> tuple[TaggedStage | None, ConsolidationDecision]:
    left_op = _stage_operator(left.stage)
    right_op = _stage_operator(right.stage)

    if left.is_protected or right.is_protected:
        return None, ConsolidationDecision(
            left_kind=left.source_kind,
            right_kind=right.source_kind,
            merged=False,
            reason="Protected stage boundary (two-stage RENAME treated conservatively).",
        )

    if left_op == "$unset" and right_op == "$unset":
        u1 = list(left.stage["$unset"])
        u2 = list(right.stage["$unset"])
        overlap = sorted(set(u1) & set(u2))
        if overlap:
            return None, ConsolidationDecision(
                left_kind=left.source_kind,
                right_kind=right.source_kind,
                merged=False,
                reason=f"Overlapping $unset fields refused conservatively: {overlap}.",
            )
        merged_stage = {"$unset": u1 + u2}
        return (
            TaggedStage(
                source_kind=f"{left.source_kind}+{right.source_kind}",
                stage=merged_stage,
                is_protected=False,
            ),
            ConsolidationDecision(
                left_kind=left.source_kind,
                right_kind=right.source_kind,
                merged=True,
                reason="Merged disjoint adjacent $unset stages.",
            ),
        )

    if left_op in ("$addFields", "$set") and right_op in ("$addFields", "$set"):
        m1: dict[str, Any] = left.stage[left_op]
        m2: dict[str, Any] = right.stage[right_op]
        w1 = set(m1.keys())
        w2 = set(m2.keys())
        r2 = set()
        for expr in m2.values():
            r2.update(extract_referenced_fields(expr))

        write_overlap = sorted(w1 & w2)
        if write_overlap:
            return None, ConsolidationDecision(
                left_kind=left.source_kind,
                right_kind=right.source_kind,
                merged=False,
                reason=f"Conflicting/overlapping field assignments refused: {write_overlap}.",
            )

        raw_conflict = sorted(w1 & r2)
        if raw_conflict:
            return None, ConsolidationDecision(
                left_kind=left.source_kind,
                right_kind=right.source_kind,
                merged=False,
                reason=(
                    f"Right stage reads field(s) {raw_conflict} written by left stage; "
                    "merging would read pre-update values."
                ),
            )

        merged_op = "$addFields" if (left_op == "$addFields" and right_op == "$addFields") else "$set"
        merged_mapping = {**m1, **m2}
        return (
            TaggedStage(
                source_kind=f"{left.source_kind}+{right.source_kind}",
                stage={merged_op: merged_mapping},
                is_protected=False,
            ),
            ConsolidationDecision(
                left_kind=left.source_kind,
                right_kind=right.source_kind,
                merged=True,
                reason=f"Merged independent disjoint {left_op} and {right_op} into {merged_op}.",
            ),
        )

    return None, ConsolidationDecision(
        left_kind=left.source_kind,
        right_kind=right.source_kind,
        merged=False,
        reason=f"Incompatible stage operators: {left_op} vs {right_op}.",
    )


def consolidate_pipeline_stages(
    translations: Sequence[OperationTranslation],
) -> ConsolidatedPipeline:
    """Safely consolidate adjacent compatible pipeline stages.

    Shared identically between Configuration D (G2 + adjacent consolidation)
    and Configuration E (dependency-aware reordering + consolidation).
    """
    tagged: list[TaggedStage] = []
    raw_stages: list[dict[str, Any]] = []
    for trans in translations:
        is_protected = trans.operation_kind == "RENAME"
        for stage in trans.stages:
            raw_stages.append(stage)
            tagged.append(
                TaggedStage(
                    source_kind=trans.operation_kind,
                    stage=stage,
                    is_protected=is_protected,
                )
            )

    if not tagged:
        return ConsolidatedPipeline(
            stages_before=(),
            stages_after=[],
            stages_before_count=0,
            stages_after_count=0,
            stages_eliminated=0,
            decisions=(),
        )

    out: list[TaggedStage] = [tagged[0]]
    decisions: list[ConsolidationDecision] = []

    for nxt in tagged[1:]:
        merged, decision = _try_merge_adjacent(out[-1], nxt)
        decisions.append(decision)
        if merged is not None:
            out[-1] = merged
        else:
            out.append(nxt)

    stages_after = [t.stage for t in out]
    before_count = len(raw_stages)
    after_count = len(stages_after)
    return ConsolidatedPipeline(
        stages_before=tuple(raw_stages),
        stages_after=stages_after,
        stages_before_count=before_count,
        stages_after_count=after_count,
        stages_eliminated=before_count - after_count,
        decisions=tuple(decisions),
    )

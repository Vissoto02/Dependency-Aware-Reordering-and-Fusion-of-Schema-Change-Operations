"""Phase 2.4/3.2B shared safe incremental aggregation pipeline stage consolidation (Audit A6)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Sequence

from .fusion_feasibility import OperationTranslation
from .occurrences import _guard_frozen_dataclass_reinit


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class TaggedStage:
    """Pipeline stage paired with provenance and conservative protection flag."""

    source_kind: str
    stage: dict[str, Any]
    is_protected: bool


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class ConsolidationDecision:
    """Audit record explaining why an adjacent stage pair merged or was refused."""

    left_kind: str
    right_kind: str
    merged: bool
    reason: str

    def __post_init__(self) -> None:
        if type(self.left_kind) is not str or type(self.right_kind) is not str:
            raise TypeError("ConsolidationDecision left_kind and right_kind must be exact str.")
        if type(self.merged) is not bool:
            raise TypeError("ConsolidationDecision.merged must be an exact bool.")
        if type(self.reason) is not str:
            raise TypeError("ConsolidationDecision.reason must be exact str.")


@_guard_frozen_dataclass_reinit
@dataclass(frozen=True)
class ConsolidatedPipeline:
    """Result of consolidating adjacent compatible aggregation pipeline stages."""

    stages_before: tuple[dict[str, Any], ...]
    stages_after: list[dict[str, Any]]
    stages_before_count: int
    stages_after_count: int
    stages_eliminated: int
    decisions: tuple[ConsolidationDecision, ...]
    stage_provenances: tuple[str, ...] = ()


@dataclass
class _StageAccumulator:
    """Incremental mutable buffer finalized once per output pipeline stage.

    Eliminates quadratic `{**m1, **m2}` dict copies, `u1 + u2` list clones, and
    repeated cumulative `source_kind` string concatenation across long merge chains.
    """

    op_kind: str
    is_protected: bool
    written_fields: set[str]
    provenance_parts: list[str]
    content_map: dict[str, Any] | None = None
    unset_fields: list[str] | None = None
    protected_stage: dict[str, Any] | None = None

    @classmethod
    def from_stage(
        cls,
        *,
        source_kind: str,
        stage: dict[str, Any],
        is_protected: bool,
    ) -> _StageAccumulator:
        op_kind = _stage_operator(stage)
        parts = [source_kind]
        if is_protected:
            raw_spec = stage[op_kind]
            written = (
                set(raw_spec.keys())
                if isinstance(raw_spec, dict)
                else set(raw_spec)
                if isinstance(raw_spec, list)
                else set()
            )
            return cls(
                op_kind=op_kind,
                is_protected=True,
                written_fields=written,
                provenance_parts=parts,
                protected_stage=stage,
            )
        if op_kind == "$unset":
            target_list = list(stage["$unset"])
            return cls(
                op_kind="$unset",
                is_protected=False,
                written_fields=set(target_list),
                provenance_parts=parts,
                unset_fields=target_list,
            )
        if op_kind in ("$addFields", "$set"):
            mapping = dict(stage[op_kind])
            return cls(
                op_kind=op_kind,
                is_protected=False,
                written_fields=set(mapping.keys()),
                provenance_parts=parts,
                content_map=mapping,
            )
        # Fallback for any unknown unprotected stage shape: retain stage unmerged
        return cls(
            op_kind=op_kind,
            is_protected=False,
            written_fields=set(),
            provenance_parts=parts,
            protected_stage=stage,
        )

    def try_absorb(
        self,
        *,
        right_kind: str,
        right_stage: dict[str, Any],
        right_protected: bool,
    ) -> ConsolidationDecision:
        """Try merging an adjacent right-hand stage into this accumulator in-place."""
        left_op = self.op_kind
        right_op = _stage_operator(right_stage)
        # Use O(1) last merged op kind in per-step decision metadata rather than
        # repeated O(k^2) cumulative "+" string joining; full provenance is joined
        # once at stage finalization via "+".join(self.provenance_parts).
        left_ref = self.provenance_parts[-1]

        if self.is_protected or right_protected:
            return ConsolidationDecision(
                left_kind=left_ref,
                right_kind=right_kind,
                merged=False,
                reason="Protected stage boundary (two-stage RENAME treated conservatively).",
            )

        if left_op == "$unset" and right_op == "$unset":
            assert self.unset_fields is not None
            right_list = list(right_stage["$unset"])
            if not self.written_fields.isdisjoint(right_list):
                overlap = sorted(self.written_fields.intersection(right_list))
                return ConsolidationDecision(
                    left_kind=left_ref,
                    right_kind=right_kind,
                    merged=False,
                    reason=f"Overlapping $unset fields refused conservatively: {overlap}.",
                )
            self.unset_fields.extend(right_list)
            self.written_fields.update(right_list)
            self.provenance_parts.append(right_kind)
            return ConsolidationDecision(
                left_kind=left_ref,
                right_kind=right_kind,
                merged=True,
                reason="Merged disjoint adjacent $unset stages.",
            )

        if left_op in ("$addFields", "$set") and right_op in ("$addFields", "$set"):
            assert self.content_map is not None
            right_mapping: dict[str, Any] = right_stage[right_op]
            right_written = right_mapping.keys()

            if not self.written_fields.isdisjoint(right_written):
                write_overlap = sorted(self.written_fields.intersection(right_written))
                return ConsolidationDecision(
                    left_kind=left_ref,
                    right_kind=right_kind,
                    merged=False,
                    reason=f"Conflicting/overlapping field assignments refused: {write_overlap}.",
                )

            right_reads: set[str] = set()
            for expr in right_mapping.values():
                right_reads.update(extract_referenced_fields(expr))

            if not self.written_fields.isdisjoint(right_reads):
                raw_conflict = sorted(self.written_fields.intersection(right_reads))
                return ConsolidationDecision(
                    left_kind=left_ref,
                    right_kind=right_kind,
                    merged=False,
                    reason=(
                        f"Right stage reads field(s) {raw_conflict} written by left stage; "
                        "merging would read pre-update values."
                    ),
                )

            merged_op = (
                "$addFields" if (left_op == "$addFields" and right_op == "$addFields") else "$set"
            )
            self.op_kind = merged_op
            self.content_map.update(right_mapping)
            self.written_fields.update(right_written)
            self.provenance_parts.append(right_kind)
            return ConsolidationDecision(
                left_kind=left_ref,
                right_kind=right_kind,
                merged=True,
                reason=f"Merged independent disjoint {left_op} and {right_op} into {merged_op}.",
            )

        return ConsolidationDecision(
            left_kind=left_ref,
            right_kind=right_kind,
            merged=False,
            reason=f"Incompatible stage operators: {left_op} vs {right_op}.",
        )

    def finalize(self) -> tuple[dict[str, Any], str]:
        """Finalize mutable accumulator once into a fresh stage dict and provenance string."""
        provenance = "+".join(self.provenance_parts)
        if self.protected_stage is not None:
            return self.protected_stage, provenance
        if self.op_kind == "$unset":
            assert self.unset_fields is not None
            return {"$unset": self.unset_fields}, provenance
        assert self.content_map is not None
        return {self.op_kind: self.content_map}, provenance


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


def consolidate_pipeline_stages(
    translations: Sequence[OperationTranslation],
) -> ConsolidatedPipeline:
    """Safely consolidate adjacent compatible pipeline stages using incremental buffers.

    Shared identically across Configuration C3 (D), C4 (rolling-barrier greedy),
    and P1 (E, both explicit-DAG and prefix-ready representations).
    """
    raw_items: list[tuple[str, dict[str, Any], bool]] = []
    raw_stages: list[dict[str, Any]] = []
    for trans in translations:
        is_protected = trans.operation_kind == "RENAME"
        for stage in trans.stages:
            raw_stages.append(stage)
            raw_items.append((trans.operation_kind, stage, is_protected))

    if not raw_items:
        return ConsolidatedPipeline(
            stages_before=(),
            stages_after=[],
            stages_before_count=0,
            stages_after_count=0,
            stages_eliminated=0,
            decisions=(),
            stage_provenances=(),
        )

    first_kind, first_stage, first_prot = raw_items[0]
    acc = _StageAccumulator.from_stage(
        source_kind=first_kind,
        stage=first_stage,
        is_protected=first_prot,
    )
    decisions: list[ConsolidationDecision] = []
    stages_after: list[dict[str, Any]] = []
    provenances: list[str] = []

    for nxt_kind, nxt_stage, nxt_prot in raw_items[1:]:
        decision = acc.try_absorb(
            right_kind=nxt_kind,
            right_stage=nxt_stage,
            right_protected=nxt_prot,
        )
        decisions.append(decision)
        if not decision.merged:
            fin_stage, fin_prov = acc.finalize()
            stages_after.append(fin_stage)
            provenances.append(fin_prov)
            acc = _StageAccumulator.from_stage(
                source_kind=nxt_kind,
                stage=nxt_stage,
                is_protected=nxt_prot,
            )

    fin_stage, fin_prov = acc.finalize()
    stages_after.append(fin_stage)
    provenances.append(fin_prov)

    before_count = len(raw_stages)
    after_count = len(stages_after)
    return ConsolidatedPipeline(
        stages_before=tuple(raw_stages),
        stages_after=stages_after,
        stages_before_count=before_count,
        stages_after_count=after_count,
        stages_eliminated=before_count - after_count,
        decisions=tuple(decisions),
        stage_provenances=tuple(provenances),
    )

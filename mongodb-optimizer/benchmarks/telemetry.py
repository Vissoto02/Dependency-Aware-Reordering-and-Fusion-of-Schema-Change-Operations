"""Scoped 13-metric PyMongo CommandListener wire telemetry and offline explain diagnostics.

Design constraints (Document 08 §21.2, Document 10 §17.3):
- Zero full command payload retention inside timed execution callbacks.
- Strict correlation of started -> succeeded / failed wire `update` RPCs using
  `(command_name, database_name, connection_id, server_connection_id, request_id)`.
- Explicit separation of command-level `ok: 1` replies (`wire_update_command_succeeded`)
  from write-level `writeErrors` / `writeConcernErrors` and ordered-bulk unattempted
  trailing entries so `actual_wire_update_entry_count` partitions cleanly with zero
  double-counting.
- Diagnostic `explain("executionStats")` executes ONLY in separate non-timed passes
  on restored initial datasets, never during primary benchmark timing windows.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass
import threading
from typing import Any

from pymongo.database import Database
from pymongo.errors import PyMongoError
from pymongo.monitoring import (
    CommandFailedEvent,
    CommandListener,
    CommandStartedEvent,
    CommandSucceededEvent,
)

from src.execution_plans import (
    MeasuredMigrationResult,
    MigrationConfig,
    ReusableExecutionPlan,
)


@dataclass(frozen=True)
class _InFlightWireUpdate:
    collection: str
    transmitted_entries: int
    ordered: bool
    operation_id: int | None


@dataclass(frozen=True)
class WireTelemetrySnapshot:
    """Immutable wire-level update RPC and entry disposition summary for one run."""

    target_db: str
    scoped_collections: tuple[str, ...]
    wire_update_command_attempts: int
    wire_update_command_succeeded: int
    wire_update_command_failed: int
    wire_update_command_incomplete: int
    wire_update_command_clean_write_success: int
    wire_update_command_with_errors: int
    wire_update_write_error_commands: int
    wire_update_write_concern_error_commands: int
    wire_update_write_error_count: int
    wire_update_write_concern_error_count: int
    actual_wire_update_entry_count: int
    wire_entries_clean_succeeded: int
    wire_entries_attempted_without_write_error_in_err_batch: int
    wire_entries_with_write_concern_error: int
    wire_entries_attempted_before_write_error: int
    wire_entries_write_error: int
    wire_entries_ordered_unattempted: int
    wire_entries_command_failed: int
    wire_entries_unknown_outcome: int
    wire_reply_docs_matched: int | None
    wire_reply_docs_modified: int | None
    wire_reply_docs_upserted: int | None
    wire_write_error_codes: tuple[int, ...]
    wire_write_concern_error_codes: tuple[int, ...]
    wire_command_failure_codes: tuple[int, ...]
    excluded_command_count: int
    uncorrelated_terminal_events: int
    duplicate_start_key_events: int

    def __post_init__(self) -> None:
        if (
            self.wire_update_command_succeeded
            + self.wire_update_command_failed
            + self.wire_update_command_incomplete
            != self.wire_update_command_attempts
        ):
            raise ValueError("Wire command outcome counts do not partition attempts.")
        if (
            self.wire_update_command_clean_write_success
            + self.wire_update_command_with_errors
            != self.wire_update_command_succeeded
        ):
            raise ValueError("Wire ok:1 command outcomes do not partition succeeded commands.")
        entry_sum = (
            self.wire_entries_clean_succeeded
            + self.wire_entries_attempted_without_write_error_in_err_batch
            + self.wire_entries_with_write_concern_error
            + self.wire_entries_attempted_before_write_error
            + self.wire_entries_write_error
            + self.wire_entries_ordered_unattempted
            + self.wire_entries_command_failed
            + self.wire_entries_unknown_outcome
        )
        if entry_sum != self.actual_wire_update_entry_count:
            raise ValueError(
                f"Wire entry disposition sum {entry_sum} != transmitted {self.actual_wire_update_entry_count}."
            )

    @classmethod
    def empty(
        cls,
        *,
        target_db: str = "",
        scoped_collections: Iterable[str] = (),
    ) -> "WireTelemetrySnapshot":
        """Construct a zeroed immutable snapshot when execution did not transmit wire RPCs."""
        return cls(
            target_db=str(target_db),
            scoped_collections=tuple(sorted(str(c) for c in scoped_collections)),
            wire_update_command_attempts=0,
            wire_update_command_succeeded=0,
            wire_update_command_failed=0,
            wire_update_command_incomplete=0,
            wire_update_command_clean_write_success=0,
            wire_update_command_with_errors=0,
            wire_update_write_error_commands=0,
            wire_update_write_concern_error_commands=0,
            wire_update_write_error_count=0,
            wire_update_write_concern_error_count=0,
            actual_wire_update_entry_count=0,
            wire_entries_clean_succeeded=0,
            wire_entries_attempted_without_write_error_in_err_batch=0,
            wire_entries_with_write_concern_error=0,
            wire_entries_attempted_before_write_error=0,
            wire_entries_write_error=0,
            wire_entries_ordered_unattempted=0,
            wire_entries_command_failed=0,
            wire_entries_unknown_outcome=0,
            wire_reply_docs_matched=None,
            wire_reply_docs_modified=None,
            wire_reply_docs_upserted=None,
            wire_write_error_codes=(),
            wire_write_concern_error_codes=(),
            wire_command_failure_codes=(),
            excluded_command_count=0,
            uncorrelated_terminal_events=0,
            duplicate_start_key_events=0,
        )


def _correlation_key(event: Any) -> tuple[Any, ...]:
    return (
        getattr(event, "command_name", None),
        getattr(event, "database_name", None),
        getattr(event, "connection_id", None),
        getattr(event, "server_connection_id", None),
        getattr(event, "request_id", None),
    )


def _extract_error_codes(entries: Sequence[Any]) -> list[int]:
    codes: list[int] = []
    for err in entries:
        if isinstance(err, Mapping):
            code = err.get("code")
            if type(code) is int:
                codes.append(code)
    return codes


class ScopedMigrationTelemetryListener(CommandListener):
    """Thread-safe lightweight CommandListener scoped to one active migration run.

    Counter Definitions (`B2`):
    - ``wire_update_command_attempts``: started ``update`` commands targeting ``target_db``
      and ``scoped_collections`` inside an active capture window.
    - ``wire_update_command_succeeded``: command-level ``ok == 1`` replies
      (``CommandSucceededEvent``), INCLUDING replies carrying ``writeErrors`` or
      ``writeConcernErrors``.
    - ``wire_update_command_clean_write_success``: subset of ``succeeded`` replies with
      neither ``writeErrors`` nor ``writeConcernErrors``.
    - ``wire_update_command_with_errors``: subset of ``succeeded`` replies carrying at
      least one item in ``writeErrors`` or ``writeConcernErrors``.
    - ``wire_update_command_failed``: command-level failures (``CommandFailedEvent`` or
      ``CommandSucceededEvent`` with ``ok != 1``).
    - ``wire_update_command_incomplete``: started ``update`` commands with no matching
      terminal event when ``end_capture()`` runs.
    - ``wire_entries_ordered_unattempted``: entries in ``ordered=True`` batches located
      strictly after the first ``writeErrors`` entry index (transmitted, not attempted).
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._reset_state_locked()

    def _reset_state_locked(self) -> None:
        self._active = False
        self._target_db = ""
        self._scoped_collections: frozenset[str] | None = None
        self._in_flight: dict[tuple[Any, ...], _InFlightWireUpdate] = {}
        self._wire_update_command_attempts = 0
        self._wire_update_command_succeeded = 0
        self._wire_update_command_failed = 0
        self._wire_update_command_clean_write_success = 0
        self._wire_update_command_with_errors = 0
        self._wire_update_write_error_commands = 0
        self._wire_update_write_concern_error_commands = 0
        self._wire_update_write_error_count = 0
        self._wire_update_write_concern_error_count = 0
        self._actual_wire_update_entry_count = 0
        self._wire_entries_clean_succeeded = 0
        self._wire_entries_attempted_without_write_error_in_err_batch = 0
        self._wire_entries_with_write_concern_error = 0
        self._wire_entries_attempted_before_write_error = 0
        self._wire_entries_write_error = 0
        self._wire_entries_ordered_unattempted = 0
        self._wire_entries_command_failed = 0
        self._wire_reply_docs_matched_sum = 0
        self._wire_reply_docs_upserted_sum = 0
        self._has_wire_reply_n = False
        self._wire_reply_n_modified_sum = 0
        self._has_wire_reply_n_modified = False
        self._write_error_codes: set[int] = set()
        self._wc_error_codes: set[int] = set()
        self._cmd_failure_codes: set[int] = set()
        self._excluded_command_count = 0
        self._uncorrelated_terminal_events = 0
        self._duplicate_start_key_events = 0

    def begin_capture(
        self,
        *,
        target_db: str,
        scoped_collections: Iterable[str] | None = None,
    ) -> None:
        """Reset counters and begin listening for scoped migration wire update commands."""
        with self._lock:
            self._reset_state_locked()
            self._target_db = str(target_db)
            self._scoped_collections = (
                frozenset(str(c) for c in scoped_collections)
                if scoped_collections is not None
                else None
            )
            self._active = True

    def end_capture(self) -> WireTelemetrySnapshot:
        """Stop capturing and return the finalized wire telemetry snapshot."""
        with self._lock:
            self._active = False
            incomplete_cmds = len(self._in_flight)
            unknown_entries = sum(item.transmitted_entries for item in self._in_flight.values())
            scoped_tuple = (
                tuple(sorted(self._scoped_collections))
                if self._scoped_collections is not None
                else ()
            )
            snap = WireTelemetrySnapshot(
                target_db=self._target_db,
                scoped_collections=scoped_tuple,
                wire_update_command_attempts=self._wire_update_command_attempts,
                wire_update_command_succeeded=self._wire_update_command_succeeded,
                wire_update_command_failed=self._wire_update_command_failed,
                wire_update_command_incomplete=incomplete_cmds,
                wire_update_command_clean_write_success=self._wire_update_command_clean_write_success,
                wire_update_command_with_errors=self._wire_update_command_with_errors,
                wire_update_write_error_commands=self._wire_update_write_error_commands,
                wire_update_write_concern_error_commands=self._wire_update_write_concern_error_commands,
                wire_update_write_error_count=self._wire_update_write_error_count,
                wire_update_write_concern_error_count=self._wire_update_write_concern_error_count,
                actual_wire_update_entry_count=self._actual_wire_update_entry_count,
                wire_entries_clean_succeeded=self._wire_entries_clean_succeeded,
                wire_entries_attempted_without_write_error_in_err_batch=(
                    self._wire_entries_attempted_without_write_error_in_err_batch
                ),
                wire_entries_with_write_concern_error=self._wire_entries_with_write_concern_error,
                wire_entries_attempted_before_write_error=self._wire_entries_attempted_before_write_error,
                wire_entries_write_error=self._wire_entries_write_error,
                wire_entries_ordered_unattempted=self._wire_entries_ordered_unattempted,
                wire_entries_command_failed=self._wire_entries_command_failed,
                wire_entries_unknown_outcome=unknown_entries,
                wire_reply_docs_matched=(
                    self._wire_reply_docs_matched_sum if self._has_wire_reply_n else None
                ),
                wire_reply_docs_modified=(
                    self._wire_reply_n_modified_sum if self._has_wire_reply_n_modified else None
                ),
                wire_reply_docs_upserted=(
                    self._wire_reply_docs_upserted_sum if self._has_wire_reply_n else None
                ),
                wire_write_error_codes=tuple(sorted(self._write_error_codes)),
                wire_write_concern_error_codes=tuple(sorted(self._wc_error_codes)),
                wire_command_failure_codes=tuple(sorted(self._cmd_failure_codes)),
                excluded_command_count=self._excluded_command_count,
                uncorrelated_terminal_events=self._uncorrelated_terminal_events,
                duplicate_start_key_events=self._duplicate_start_key_events,
            )
            self._in_flight.clear()
            return snap

    @contextmanager
    def capture_window(
        self,
        *,
        target_db: str,
        scoped_collections: Iterable[str] | None = None,
    ) -> Iterator[list[WireTelemetrySnapshot]]:
        """Context manager yielding a single-element slot populated on exit with WireTelemetrySnapshot."""
        slot: list[WireTelemetrySnapshot] = []
        self.begin_capture(target_db=target_db, scoped_collections=scoped_collections)
        try:
            yield slot
        finally:
            slot.append(self.end_capture())

    def started(self, event: CommandStartedEvent) -> None:
        with self._lock:
            if not self._active:
                return
            if event.database_name != self._target_db or event.command_name != "update":
                self._excluded_command_count += 1
                return
            cmd = event.command
            coll = str(cmd.get("update", ""))
            if self._scoped_collections is not None and coll not in self._scoped_collections:
                self._excluded_command_count += 1
                return
            key = _correlation_key(event)
            if key in self._in_flight:
                self._duplicate_start_key_events += 1
                return
            updates = cmd.get("updates")
            transmitted = len(updates) if isinstance(updates, Sequence) else 0
            ordered = bool(cmd.get("ordered", True))
            self._in_flight[key] = _InFlightWireUpdate(
                collection=coll,
                transmitted_entries=transmitted,
                ordered=ordered,
                operation_id=getattr(event, "operation_id", None),
            )
            self._wire_update_command_attempts += 1
            self._actual_wire_update_entry_count += transmitted

    def succeeded(self, event: CommandSucceededEvent) -> None:
        with self._lock:
            if not self._active:
                return
            if event.database_name != self._target_db or event.command_name != "update":
                return
            inflight = self._in_flight.pop(_correlation_key(event), None)
            if inflight is None:
                self._uncorrelated_terminal_events += 1
                return

            reply = event.reply if isinstance(event.reply, Mapping) else {}
            ok_val = reply.get("ok")
            if ok_val not in (1, 1.0, True):
                self._wire_update_command_failed += 1
                self._wire_entries_command_failed += inflight.transmitted_entries
                code = reply.get("code")
                if type(code) is int:
                    self._cmd_failure_codes.add(code)
                return

            self._wire_update_command_succeeded += 1
            raw_upserted = reply.get("upserted")
            upserted_cnt = (
                len(raw_upserted)
                if isinstance(raw_upserted, Sequence)
                and not isinstance(raw_upserted, (str, bytes, bytearray))
                else 0
            )
            n_val = reply.get("n")
            if type(n_val) is int:
                # Wire reply "n" sums matched documents + upserted documents; keep matched aligned
                # with PyMongo matched_count and track upserted documents separately.
                self._wire_reply_docs_matched_sum += max(0, n_val - upserted_cnt)
                self._wire_reply_docs_upserted_sum += upserted_cnt
                self._has_wire_reply_n = True
            elif upserted_cnt > 0:
                self._wire_reply_docs_upserted_sum += upserted_cnt
                self._has_wire_reply_n = True
            n_mod_val = reply.get("nModified")
            if type(n_mod_val) is int:
                self._wire_reply_n_modified_sum += n_mod_val
                self._has_wire_reply_n_modified = True

            raw_we = reply.get("writeErrors")
            write_errors: list[Any] = []
            if isinstance(raw_we, Sequence) and not isinstance(raw_we, (str, bytes, bytearray)):
                write_errors.extend(raw_we)
            raw_single_we = reply.get("writeError")
            if isinstance(raw_single_we, Mapping) and not write_errors:
                write_errors.append(raw_single_we)

            # MongoDB wire `update` command replies emit singular `writeConcernError`, while
            # client-side BulkWriteError / synthetic paths may emit plural `writeConcernErrors`.
            raw_wce = reply.get("writeConcernErrors")
            wc_errors: list[Any] = []
            if isinstance(raw_wce, Sequence) and not isinstance(raw_wce, (str, bytes, bytearray)):
                wc_errors.extend(raw_wce)
            raw_single_wce = reply.get("writeConcernError")
            if isinstance(raw_single_wce, Mapping) and not wc_errors:
                wc_errors.append(raw_single_wce)
            has_we = len(write_errors) > 0
            has_wce = len(wc_errors) > 0

            if not has_we and not has_wce:
                self._wire_update_command_clean_write_success += 1
                self._wire_entries_clean_succeeded += inflight.transmitted_entries
                return

            self._wire_update_command_with_errors += 1
            if has_we:
                self._wire_update_write_error_commands += 1
                self._wire_update_write_error_count += len(write_errors)
                self._write_error_codes.update(_extract_error_codes(write_errors))
            if has_wce:
                self._wire_update_write_concern_error_commands += 1
                self._wire_update_write_concern_error_count += len(wc_errors)
                self._wc_error_codes.update(_extract_error_codes(wc_errors))

            m = inflight.transmitted_entries
            if has_we:
                err_idxs = {
                    int(e["index"])
                    for e in write_errors
                    if isinstance(e, Mapping)
                    and type(e.get("index")) is int
                    and 0 <= int(e["index"]) < m
                }
                if inflight.ordered and err_idxs:
                    first_err = min(err_idxs)
                    after_first_err_count = sum(1 for idx in err_idxs if idx > first_err)
                    unattempted = max(0, m - 1 - first_err - after_first_err_count)
                    self._wire_entries_attempted_before_write_error += first_err
                    self._wire_entries_write_error += len(err_idxs)
                    self._wire_entries_ordered_unattempted += unattempted
                elif err_idxs:
                    self._wire_entries_write_error += len(err_idxs)
                    remainder = max(0, m - len(err_idxs))
                    if has_wce:
                        self._wire_entries_with_write_concern_error += remainder
                    else:
                        self._wire_entries_attempted_without_write_error_in_err_batch += remainder
                else:
                    # Write error array present without valid batch indices; classify entries conservatively.
                    err_slots = min(m, len(write_errors))
                    self._wire_entries_write_error += err_slots
                    self._wire_entries_ordered_unattempted += max(0, m - err_slots) if inflight.ordered else 0
                    if not inflight.ordered:
                        self._wire_entries_attempted_without_write_error_in_err_batch += max(0, m - err_slots)
            elif has_wce:
                self._wire_entries_with_write_concern_error += m

    def failed(self, event: CommandFailedEvent) -> None:
        with self._lock:
            if not self._active:
                return
            if event.database_name != self._target_db or event.command_name != "update":
                return
            inflight = self._in_flight.pop(_correlation_key(event), None)
            if inflight is None:
                self._uncorrelated_terminal_events += 1
                return
            self._wire_update_command_failed += 1
            self._wire_entries_command_failed += inflight.transmitted_entries
            failure = getattr(event, "failure", None)
            if isinstance(failure, Mapping):
                code = failure.get("code")
                if type(code) is int:
                    self._cmd_failure_codes.add(code)


@dataclass(frozen=True)
class DiagnosticExplainEntry:
    """Single non-timed explain diagnostic record for one planned update entry."""

    call_index: int
    entry_index: int
    collection: str
    update_kind: str
    explain_supported: bool
    total_docs_examined: int | None
    total_keys_examined: int | None
    n_would_modify: int | None
    execution_stages: tuple[str, ...]
    error_code: int | None = None
    error_message: str | None = None


@dataclass(frozen=True)
class DiagnosticExplainReport:
    """Non-timed per-entry initial-state MongoDB update explain summary for one plan."""

    requested_config: str
    actual_config: str
    scheduler_representation: str | None
    explain_available: bool
    explain_scope: str
    multi_entry_note: str | None
    explain_total_docs_examined: int | None
    explain_n_would_modify: int | None
    explain_execution_stages: tuple[str, ...]
    entry_diagnostics: tuple[DiagnosticExplainEntry, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "requested_config": self.requested_config,
            "actual_config": self.actual_config,
            "scheduler_representation": self.scheduler_representation,
            "explain_available": self.explain_available,
            "explain_scope": self.explain_scope,
            "multi_entry_note": self.multi_entry_note,
            "explain_total_docs_examined": self.explain_total_docs_examined,
            "explain_n_would_modify": self.explain_n_would_modify,
            "explain_execution_stages": list(self.explain_execution_stages),
            "entry_diagnostics": [asdict(e) for e in self.entry_diagnostics],
        }


def _collect_stage_chain(stage_node: Any) -> list[str]:
    names: list[str] = []
    if not isinstance(stage_node, Mapping):
        return names
    sname = stage_node.get("stage")
    if isinstance(sname, str):
        names.append(sname)
    for key in ("inputStage",):
        if key in stage_node:
            names.extend(_collect_stage_chain(stage_node[key]))
    for child in stage_node.get("inputStages", ()):
        names.extend(_collect_stage_chain(child))
    return names


def _find_n_would_modify(stage_node: Any) -> int | None:
    if not isinstance(stage_node, Mapping):
        return None
    val = stage_node.get("nWouldModify")
    if type(val) is int:
        return val
    if "inputStage" in stage_node:
        found = _find_n_would_modify(stage_node["inputStage"])
        if found is not None:
            return found
    for child in stage_node.get("inputStages", ()):
        found = _find_n_would_modify(child)
        if found is not None:
            return found
    return None


def collect_plan_explain_diagnostics(
    db: Database[Any],
    plan: ReusableExecutionPlan,
    *,
    verbosity: str = "executionStats",
) -> DiagnosticExplainReport:
    """Collect offline `explain("executionStats")` per planned entry against a clean dataset.

    Strictly excluded from benchmark timers. Explains each `FrozenUpdateEntry` with
    batch size 1 because MongoDB 8.0 rejects multi-entry write batches in `explain`
    (`code 16`). Never treats `nWouldModify` as an actual persisted modification count.
    """
    entries_out: list[DiagnosticExplainEntry] = []
    stages_seen: list[str] = []
    has_multi_entry_call = any(len(cg.entries) > 1 for cg in plan.client_calls)

    for call_group in plan.client_calls:
        for entry_idx, entry in enumerate(call_group.entries):
            update_cmd = {
                "update": call_group.collection,
                "updates": [
                    {
                        "q": entry.filter_doc,
                        "u": entry.update_spec,
                        "multi": True,
                        "upsert": entry.upsert,
                    }
                ],
                "ordered": call_group.ordered,
            }
            try:
                raw_explain = db.command({"explain": update_cmd, "verbosity": verbosity})
                stats = raw_explain.get("executionStats", {}) if isinstance(raw_explain, Mapping) else {}
                root_stage = stats.get("executionStages") if isinstance(stats, Mapping) else None
                chain = tuple(_collect_stage_chain(root_stage))
                for st in chain:
                    if st not in stages_seen:
                        stages_seen.append(st)
                docs_ex = stats.get("totalDocsExamined")
                keys_ex = stats.get("totalKeysExamined")
                would_mod = _find_n_would_modify(root_stage)
                entries_out.append(
                    DiagnosticExplainEntry(
                        call_index=call_group.call_index,
                        entry_index=entry_idx,
                        collection=call_group.collection,
                        update_kind=(
                            "native_modifier"
                            if entry.is_native_modifier
                            else "aggregation_pipeline"
                        ),
                        explain_supported=True,
                        total_docs_examined=docs_ex if type(docs_ex) is int else None,
                        total_keys_examined=keys_ex if type(keys_ex) is int else None,
                        n_would_modify=would_mod if type(would_mod) is int else None,
                        execution_stages=chain,
                    )
                )
            except PyMongoError as exc:
                err_code = getattr(exc, "code", None)
                entries_out.append(
                    DiagnosticExplainEntry(
                        call_index=call_group.call_index,
                        entry_index=entry_idx,
                        collection=call_group.collection,
                        update_kind=(
                            "native_modifier"
                            if entry.is_native_modifier
                            else "aggregation_pipeline"
                        ),
                        explain_supported=False,
                        total_docs_examined=None,
                        total_keys_examined=None,
                        n_would_modify=None,
                        execution_stages=(),
                        error_code=err_code if type(err_code) is int else None,
                        error_message=str(exc),
                    )
                )

    all_ok = bool(entries_out) and all(e.explain_supported for e in entries_out)
    docs_examined_sum: int | None = (
        sum(e.total_docs_examined for e in entries_out if e.total_docs_examined is not None)
        if entries_out and all(e.explain_supported and e.total_docs_examined is not None for e in entries_out)
        else None
    )
    would_modify_sum: int | None = (
        sum(e.n_would_modify for e in entries_out if e.n_would_modify is not None)
        if entries_out and all(e.explain_supported and e.n_would_modify is not None for e in entries_out)
        else None
    )
    note = (
        "Per-entry batch size=1 initial-state dry-run explain diagnostic ONLY "
        "(MongoDB code 16 rejects multi-entry bulk explain; prior operations do NOT "
        "persist state between explained entries; nWouldModify and totalDocsExamined "
        "do not measure persisted modifications or multi-step execution scans)."
        if has_multi_entry_call
        else "Per-entry initial-state dry-run explain diagnostic ONLY "
        "(prior operations do NOT persist state between explained entries; "
        "nWouldModify and totalDocsExamined are not persisted modifications or live execution scan counts)."
    )
    return DiagnosticExplainReport(
        requested_config=plan.requested_config.value,
        actual_config=plan.actual_config.value,
        scheduler_representation=plan.scheduler_representation,
        explain_available=all_ok,
        explain_scope="per_entry_initial_state_dry_run",
        multi_entry_note=note,
        explain_total_docs_examined=docs_examined_sum,
        explain_n_would_modify=would_modify_sum,
        explain_execution_stages=tuple(stages_seen),
        entry_diagnostics=tuple(entries_out),
    )


@dataclass(frozen=True)
class MigrationThirteenMetrics:
    """Complete 13-metric benchmark record aligned with Document 08 §21.2 and Document 10 §17.3."""

    # Metric 1-7: Structural & planned/client counts
    logical_sco_count: int | None
    planned_client_call_count: int | None
    actual_client_api_call_count: int | None
    native_modifier_entry_count: int | None
    pipeline_update_entry_count: int | None
    aggregation_stage_count: int | None
    aggregation_stages_before_consolidation: int | None
    aggregation_stages_eliminated: int | None
    displaced_occurrence_count: int | None
    fused_operation_count: int | None
    planned_update_entry_count: int | None
    # Metric 8-10: Wire CommandListener counts
    actual_wire_update_entry_count: int
    wire_update_command_attempts: int
    wire_update_command_succeeded: int
    wire_update_command_failed: int
    wire_update_command_incomplete: int
    wire_update_command_clean_write_success: int
    wire_update_command_with_errors: int
    wire_update_write_error_commands: int
    wire_update_write_concern_error_commands: int
    wire_update_write_error_count: int
    wire_update_write_concern_error_count: int
    wire_entries_clean_succeeded: int
    wire_entries_attempted_without_write_error_in_err_batch: int
    wire_entries_with_write_concern_error: int
    wire_entries_attempted_before_write_error: int
    wire_entries_write_error: int
    wire_entries_ordered_unattempted: int
    wire_entries_command_failed: int
    wire_entries_unknown_outcome: int
    wire_reply_docs_matched: int | None
    wire_reply_docs_modified: int | None
    wire_reply_docs_upserted: int | None
    # Metric 11: Fallback audit
    requested_config: str
    actual_config: str | None
    requested_scheduler_representation: str | None
    actual_scheduler_representation: str | None
    fallback_used: bool
    fallback_reason: str | None
    actual_emitted_occurrence_indices: tuple[int, ...]
    # Metric 12: Server matched/modified counts (full vs partial separated cleanly)
    docs_matched: int | None
    docs_modified: int | None
    partial_docs_matched: int | None
    partial_docs_modified: int | None
    # Metric 13: Optional offline diagnostic explain fields (None unless attached)
    explain_total_docs_examined: int | None = None
    explain_n_would_modify: int | None = None
    explain_execution_stages: tuple[str, ...] = ()


def combine_migration_metrics(
    measured: MeasuredMigrationResult,
    wire: WireTelemetrySnapshot,
    *,
    explain: DiagnosticExplainReport | None = None,
) -> MigrationThirteenMetrics:
    """Combine plan structural accounting, runtime outcomes, wire telemetry, and optional explain."""
    acc = measured.accounting
    plan = measured.plan
    return MigrationThirteenMetrics(
        logical_sco_count=acc.logical_sco_count if acc is not None else None,
        planned_client_call_count=acc.planned_client_call_count if acc is not None else None,
        actual_client_api_call_count=measured.actual_client_api_call_count,
        native_modifier_entry_count=acc.native_modifier_entry_count if acc is not None else None,
        pipeline_update_entry_count=acc.pipeline_update_entry_count if acc is not None else None,
        aggregation_stage_count=acc.aggregation_stage_count if acc is not None else None,
        aggregation_stages_before_consolidation=(
            acc.aggregation_stages_before_consolidation if acc is not None else None
        ),
        aggregation_stages_eliminated=acc.aggregation_stages_eliminated if acc is not None else None,
        displaced_occurrence_count=acc.displaced_occurrence_count if acc is not None else None,
        fused_operation_count=acc.fused_operation_count if acc is not None else None,
        planned_update_entry_count=acc.planned_update_entry_count if acc is not None else None,
        actual_wire_update_entry_count=wire.actual_wire_update_entry_count,
        wire_update_command_attempts=wire.wire_update_command_attempts,
        wire_update_command_succeeded=wire.wire_update_command_succeeded,
        wire_update_command_failed=wire.wire_update_command_failed,
        wire_update_command_incomplete=wire.wire_update_command_incomplete,
        wire_update_command_clean_write_success=wire.wire_update_command_clean_write_success,
        wire_update_command_with_errors=wire.wire_update_command_with_errors,
        wire_update_write_error_commands=wire.wire_update_write_error_commands,
        wire_update_write_concern_error_commands=wire.wire_update_write_concern_error_commands,
        wire_update_write_error_count=wire.wire_update_write_error_count,
        wire_update_write_concern_error_count=wire.wire_update_write_concern_error_count,
        wire_entries_clean_succeeded=wire.wire_entries_clean_succeeded,
        wire_entries_attempted_without_write_error_in_err_batch=(
            wire.wire_entries_attempted_without_write_error_in_err_batch
        ),
        wire_entries_with_write_concern_error=wire.wire_entries_with_write_concern_error,
        wire_entries_attempted_before_write_error=wire.wire_entries_attempted_before_write_error,
        wire_entries_write_error=wire.wire_entries_write_error,
        wire_entries_ordered_unattempted=wire.wire_entries_ordered_unattempted,
        wire_entries_command_failed=wire.wire_entries_command_failed,
        wire_entries_unknown_outcome=wire.wire_entries_unknown_outcome,
        wire_reply_docs_matched=wire.wire_reply_docs_matched,
        wire_reply_docs_modified=wire.wire_reply_docs_modified,
        wire_reply_docs_upserted=wire.wire_reply_docs_upserted,
        requested_config=measured.requested_config.value,
        actual_config=(
            measured.actual_config.value
            if isinstance(measured.actual_config, MigrationConfig)
            else measured.actual_config
        ),
        requested_scheduler_representation=measured.requested_scheduler_representation,
        actual_scheduler_representation=measured.scheduler_representation,
        fallback_used=measured.fallback_used,
        fallback_reason=measured.fallback_reason,
        actual_emitted_occurrence_indices=(
            plan.actual_emitted_occurrence_indices if plan is not None else ()
        ),
        docs_matched=measured.docs_matched,
        docs_modified=measured.docs_modified,
        partial_docs_matched=measured.partial_docs_matched,
        partial_docs_modified=measured.partial_docs_modified,
        explain_total_docs_examined=explain.explain_total_docs_examined if explain else None,
        explain_n_would_modify=explain.explain_n_would_modify if explain else None,
        explain_execution_stages=explain.explain_execution_stages if explain else (),
    )

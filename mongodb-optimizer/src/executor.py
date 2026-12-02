"""Adapted Orion-style sequential migration executor (B1 baseline)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Sequence

from pymongo.database import Database
from pymongo.errors import PyMongoError

from .generator import MongoDBCommandSpec, generate_mongodb_operation
from .occurrences import IndexedOccurrence
from .operations import SchemaChangeOperation
from .schema import LogicalSchema, LogicalSchemaValidator, SchemaValidationError


@dataclass(frozen=True)
class ExecutionRecord:
    """Per-operation execution telemetry recorded by SequentialExecutor."""

    index: int
    operation: SchemaChangeOperation
    command_spec: MongoDBCommandSpec
    matched_count: int
    modified_count: int
    upserted_count: int
    upserted_id: Any


@dataclass(frozen=True)
class ExecutionResult:
    """Result returned when all operations in a B1 migration complete."""

    initial_schema: LogicalSchema
    final_schema: LogicalSchema
    records: tuple[ExecutionRecord, ...]
    applied: bool = True
    baseline_label: str = "adapted_orion_sequential_B1"


class MigrationExecutionError(RuntimeError):
    """Raised when MongoDB execution fails mid-migration (without automatic rollback)."""

    def __init__(
        self,
        *,
        failed_index: int,
        failed_operation: SchemaChangeOperation,
        command_spec: MongoDBCommandSpec,
        completed_records: tuple[ExecutionRecord, ...],
        original_error: Exception,
        rolled_back: bool = False,
    ) -> None:
        self.failed_index = failed_index
        self.failed_operation = failed_operation
        self.command_spec = command_spec
        self.completed_records = completed_records
        self.original_error = original_error
        self.rolled_back = rolled_back
        super().__init__(
            f"B1 sequential execution failed at operation[{failed_index}] "
            f"({command_spec.operation_kind} on {command_spec.collection!r}); "
            f"stopped immediately with {len(completed_records)} earlier operation(s) "
            f"persisted (rolled_back={rolled_back}): {original_error}"
        )


class SequentialExecutor:
    """Adapted Orion-style sequential baseline (B1) executor.

    Validates the complete logical migration sequence before executing any
    database operation, then executes each SCO individually in original order.
    """

    def __init__(
        self,
        db: Database[Any],
        validator: LogicalSchemaValidator | None = None,
        *,
        require_non_empty_collections: bool = True,
    ) -> None:
        self._db = db
        self._validator = validator or LogicalSchemaValidator()
        self._require_non_empty_collections = require_non_empty_collections

    def execute(
        self,
        initial_schema: LogicalSchema,
        operations: Sequence[SchemaChangeOperation | IndexedOccurrence],
    ) -> ExecutionResult:
        """Validate the logical schema sequence and execute SCOs sequentially."""
        # 1. Pre-execution logical schema validation + immutable snapshotting
        validated_occurrences, planned_final_schema = (
            self._validator.validate_and_snapshot_sequence(initial_schema, operations)
        )

        # 2. Verify target collections in MongoDB before mutating data
        detached_ops = tuple(occ.to_operation() for occ in validated_occurrences)
        if self._require_non_empty_collections and detached_ops:
            self._verify_target_collections_non_empty(detached_ops)

        # 3. Sequential database execution (one update_many per SCO, no batching/fusion)
        records: list[ExecutionRecord] = []
        for occ in validated_occurrences:
            idx = occ.original_index
            op = occ.to_operation()
            cmd = generate_mongodb_operation(occ.to_execution_operation())
            try:
                res = self._db[cmd.collection].update_many(
                    cmd.filter_doc,
                    cmd.update_spec,
                    upsert=cmd.upsert,
                )
            except PyMongoError as exc:
                raise MigrationExecutionError(
                    failed_index=idx,
                    failed_operation=op,
                    command_spec=cmd,
                    completed_records=tuple(records),
                    original_error=exc,
                    rolled_back=False,
                ) from exc

            upserted_count = 1 if res.upserted_id is not None else 0
            records.append(
                ExecutionRecord(
                    index=idx,
                    operation=op,
                    command_spec=cmd,
                    matched_count=res.matched_count,
                    modified_count=res.modified_count,
                    upserted_count=upserted_count,
                    upserted_id=res.upserted_id,
                )
            )

        return ExecutionResult(
            initial_schema=initial_schema,
            final_schema=planned_final_schema,
            records=tuple(records),
            applied=True,
        )

    def _verify_target_collections_non_empty(
        self, operations: Sequence[SchemaChangeOperation]
    ) -> None:
        existing_collections = set(self._db.list_collection_names())
        target_collections = dict.fromkeys(op.collection for op in operations)
        for coll_name in target_collections:
            if coll_name not in existing_collections:
                raise SchemaValidationError(
                    f"Target collection {coll_name!r} does not exist in MongoDB "
                    f"database {self._db.name!r} (outside normal non-empty workload scope)."
                )
            if self._db[coll_name].count_documents({}, limit=1) == 0:
                raise SchemaValidationError(
                    f"Target collection {coll_name!r} is empty (0 documents) in "
                    f"database {self._db.name!r} (outside normal non-empty workload scope)."
                )

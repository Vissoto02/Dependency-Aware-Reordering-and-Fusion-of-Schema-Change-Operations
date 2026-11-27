"""Phase 2.2 package for basic Orion-inspired MongoDB schema change operations."""

from .executor import (
    ExecutionRecord,
    ExecutionResult,
    MigrationExecutionError,
    SequentialExecutor,
)
from .generator import MongoDBCommandSpec, generate_mongodb_operation
from .operations import (
    OMITTED,
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from .schema import (
    LogicalCollection,
    LogicalField,
    LogicalSchema,
    LogicalSchemaValidator,
    SchemaValidationError,
    UnsupportedOperationError,
)
from .types import (
    ORION_BSON_TYPE_CODES,
    DataType,
    parse_data_type,
    resolve_add_default,
)

__all__ = [
    "OMITTED",
    "ORION_BSON_TYPE_CODES",
    "AddAttrOp",
    "CastAttrOp",
    "DataType",
    "DeleteFeatureOp",
    "ExecutionRecord",
    "ExecutionResult",
    "LogicalCollection",
    "LogicalField",
    "LogicalSchema",
    "LogicalSchemaValidator",
    "MigrationExecutionError",
    "MongoDBCommandSpec",
    "RenameFeatureOp",
    "SchemaChangeOperation",
    "SchemaValidationError",
    "SequentialExecutor",
    "UnsupportedOperationError",
    "generate_mongodb_operation",
    "parse_data_type",
    "resolve_add_default",
]

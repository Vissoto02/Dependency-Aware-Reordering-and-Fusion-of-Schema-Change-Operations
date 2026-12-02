"""MongoDB PyMongo command generation for the four basic Orion-style SCOs."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .operations import (
    AddAttrOp,
    CastAttrOp,
    DeleteFeatureOp,
    RenameFeatureOp,
    SchemaChangeOperation,
)
from .schema import validate_sco_scope
from .types import (
    ORION_BSON_TYPE_CODES,
    get_cast_bson_type_code,
    resolve_add_default,
    validate_cast_target_type,
)


@dataclass(frozen=True)
class MongoDBCommandSpec:
    """Represents a single PyMongo update_many invocation for one SCO."""

    collection: str
    filter_doc: dict[str, Any]
    update_spec: dict[str, Any] | list[dict[str, Any]]
    upsert: bool
    operation_kind: str


def generate_mongodb_operation(
    op: SchemaChangeOperation,
    *,
    allow_unverified_bson_codes: bool = False,
) -> MongoDBCommandSpec:
    """Translate a single SCO into an Orion-style MongoDB update_many command spec.

    Notes on Orion semantic fidelity and necessary deviations:
    - All four operations preserve Orion's empty filter `{}`.
    - ADD ATTR preserves `upsert=True` and wraps default values in `{"$literal": ...}`
      so literal strings beginning with `$` or literal dict defaults are never
      interpreted as MongoDB aggregation expressions inside `$addFields`.
    - CAST ATTR preserves `$convert` without `onError` or `onNull`, so invalid
      conversions fail loudly and missing fields materialize as BSON `null`.
    """
    if isinstance(op, (AddAttrOp, DeleteFeatureOp, RenameFeatureOp, CastAttrOp)):
        validate_sco_scope(op)
    else:
        raise TypeError(f"Unsupported operation type: {type(op).__name__}")

    if isinstance(op, AddAttrOp):
        default_val = resolve_add_default(op.data_type, op.default_value)
        return MongoDBCommandSpec(
            collection=op.collection,
            filter_doc={},
            update_spec=[{"$addFields": {op.attribute: {"$literal": default_val}}}],
            upsert=True,
            operation_kind="ADD_ATTR",
        )

    if isinstance(op, DeleteFeatureOp):
        if not op.attributes:
            raise ValueError("DeleteFeatureOp requires at least one attribute.")
        return MongoDBCommandSpec(
            collection=op.collection,
            filter_doc={},
            update_spec={"$unset": {attr: 1 for attr in op.attributes}},
            upsert=False,
            operation_kind="DELETE",
        )

    if isinstance(op, RenameFeatureOp):
        return MongoDBCommandSpec(
            collection=op.collection,
            filter_doc={},
            update_spec={"$rename": {op.source_attribute: op.target_attribute}},
            upsert=False,
            operation_kind="RENAME",
        )

    if isinstance(op, CastAttrOp):
        if not op.attributes:
            raise ValueError("CastAttrOp requires at least one attribute.")
        if allow_unverified_bson_codes:
            target_dt = validate_cast_target_type(op.target_type)
            if target_dt not in ORION_BSON_TYPE_CODES:
                raise ValueError(f"No Orion BSON code defined for {op.target_type!r}")
            bson_code = ORION_BSON_TYPE_CODES[target_dt]
        else:
            bson_code = get_cast_bson_type_code(op.target_type)

        set_stage = {
            attr: {"$convert": {"input": f"${attr}", "to": bson_code}}
            for attr in op.attributes
        }
        return MongoDBCommandSpec(
            collection=op.collection,
            filter_doc={},
            update_spec=[{"$set": set_stage}],
            upsert=False,
            operation_kind="CAST_ATTR",
        )

    raise TypeError(f"Unsupported operation type: {type(op).__name__}")

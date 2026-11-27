"""Reproducible Phase 2.2 demonstration of sequential B1 Orion-style SCOs."""

from __future__ import annotations

import sys
import uuid
from pathlib import Path
from typing import Any

from pymongo import MongoClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.executor import SequentialExecutor
from src.operations import AddAttrOp, CastAttrOp, DeleteFeatureOp, RenameFeatureOp
from src.schema import LogicalSchema
from src.types import DataType

MONGO_URI = "mongodb://127.0.0.1:27017"
DEMO_DB = "sco_research_dev"


def inspect_bson_types(coll: Any, fields: list[str]) -> list[dict[str, Any]]:
    project = {f: {"$type": f"${f}"} for f in fields}
    return list(coll.aggregate([{"$sort": {"_id": 1}}, {"$project": project}]))


def main() -> int:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[DEMO_DB]
    coll_name = f"demo_users_{uuid.uuid4().hex[:8]}"
    coll = db[coll_name]

    initial_docs = [
        {"_id": "u1", "full_name": "Alice", "age_str": "28", "deprecated_flag": True},
        {"_id": "u2", "full_name": "Bob", "age_str": "35", "deprecated_flag": False},
        {"_id": "u3", "full_name": "Carol"},  # age_str and deprecated_flag intentionally missing
    ]

    initial_schema = LogicalSchema.from_dict(
        DEMO_DB,
        {
            coll_name: {
                "full_name": DataType.STRING,
                "age_str": DataType.STRING,
                "deprecated_flag": DataType.BOOLEAN,
            }
        },
    )

    operations = [
        AddAttrOp(coll_name, "active", DataType.BOOLEAN, True),
        RenameFeatureOp(coll_name, "full_name", "name"),
        CastAttrOp(coll_name, ("age_str",), DataType.INTEGER),
        DeleteFeatureOp(coll_name, ("deprecated_flag",)),
    ]

    try:
        coll.insert_many(initial_docs)

        print(f"=== Phase 2.2 Sequential B1 Demo ({DEMO_DB}.{coll_name}) ===")
        print("\n--- Initial Documents ---")
        for doc in coll.find().sort("_id", 1):
            print(" ", doc)

        print("\n--- Initial Logical Schema ---")
        for fname, field in initial_schema.collections[coll_name].fields.items():
            print(f"  {fname}: {field.data_type.value if field.data_type else 'Untyped'}")

        executor = SequentialExecutor(db)
        result = executor.execute(initial_schema, operations)

        print("\n--- Execution Telemetry (B1 Sequential) ---")
        for rec in result.records:
            print(
                f"  [{rec.index}] {rec.command_spec.operation_kind}: "
                f"matched={rec.matched_count}, modified={rec.modified_count}, "
                f"upserted={rec.upserted_count}"
            )

        print("\n--- Resulting Documents ---")
        after_docs = list(coll.find().sort("_id", 1))
        for doc in after_docs:
            print(" ", doc)

        print("\n--- Resulting Server BSON $type ---")
        for tdoc in inspect_bson_types(coll, ["name", "age_str", "active", "deprecated_flag"]):
            print(" ", tdoc)

        print("\n--- Final Logical Schema ---")
        for fname, field in result.final_schema.collections[coll_name].fields.items():
            print(f"  {fname}: {field.data_type.value if field.data_type else 'Untyped'}")

        # Verify expected final state
        assert len(after_docs) == 3
        assert after_docs[0] == {"_id": "u1", "name": "Alice", "age_str": 28, "active": True}
        assert type(after_docs[0]["age_str"]) is int
        assert type(after_docs[0]["active"]) is bool
        assert after_docs[2] == {"_id": "u3", "name": "Carol", "age_str": None, "active": True}
        assert set(result.final_schema.collections[coll_name].fields.keys()) == {
            "name",
            "age_str",
            "active",
        }
        print("\nVerification: ALL ASSERTIONS PASSED.")
        return 0
    finally:
        db.drop_collection(coll_name)
        print(f"Cleanup: dropped temporary collection {DEMO_DB}.{coll_name}")
        client.close()


if __name__ == "__main__":
    raise SystemExit(main())

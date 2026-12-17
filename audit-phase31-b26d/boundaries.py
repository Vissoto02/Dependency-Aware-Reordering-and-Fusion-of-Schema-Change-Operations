"""Independent pre-write trust-boundary checks on one disposable MongoDB collection."""
from dataclasses import replace
from unittest.mock import patch
from uuid import uuid4

from pymongo import MongoClient
from live import Trace
from src.executor import SequentialExecutor
from src.operations import AddAttrOp as Add
from src.occurrences import IndexedOccurrence, capture_operation_snapshot
from src.feasibility_configs import execute_configuration, FeasibilityConfig
from src.scheduler import schedule_operations
from src.schema import LogicalSchema, LogicalSchemaValidator
from src.types import DataType as T


def run():
    trace = Trace()
    with MongoClient("mongodb://127.0.0.1:27017", event_listeners=[trace],
                     serverSelectionTimeoutMS=3000) as client:
        db = client.sco_research_dev
        coll = db.create_collection("audit31_" + uuid4().hex)
        try:
            coll.insert_one({"_id": 1})
            c = coll.name
            schema = LogicalSchema.from_dict(db.name, {c: {}})
            original = [Add(c, "out", T.INT, 1)]
            other = schedule_operations([Add(c, "out", T.INT, 2)], schema)
            trace.commands.clear()
            with patch("src.feasibility_configs.schedule_operations", return_value=other):
                result = execute_configuration(db, FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION,
                                               original, schema)
            given = result.plan.original_occurrences[0].to_operation().default_value
            stored = coll.find_one({"_id": 1})["out"]
            assert (given, stored, len(trace.writes())) == (1, 2, 1)
            print("coherent scheduler-result injection", given, stored, len(trace.writes()))
            trace.commands.clear()
            SequentialExecutor(db).execute(schema, [Add(c, "badtype", "Bogus", None)])
            assert "badtype" in coll.find_one() and coll.find_one()["badtype"] is None
            assert len(trace.writes()) == 1
            print("direct executor unknown declared type", len(trace.writes()), "stored BSON null")
            cyclic = []
            cyclic.append(cyclic)
            idx = IndexedOccurrence(0, replace(capture_operation_snapshot(Add(c, "v", T.LIST, [])),
                                               default_value=cyclic))
            try:
                LogicalSchemaValidator().validate_and_snapshot_sequence(schema, [idx])
            except RecursionError:
                print("caller-constructed indexed default bypasses raw recursion guards")
            else:
                raise AssertionError("expected unguarded traversal")
        finally:
            coll.drop()
        assert coll.name not in db.list_collection_names()
        print("one owned collection removed")


if __name__ == "__main__":
    run()

"""Small correctness probes on one local server. Drop only collections created here."""
from contextlib import ExitStack
from uuid import uuid4

from bson import BSON, Int64
from pymongo import MongoClient, UpdateMany, monitoring
from pymongo.errors import OperationFailure

from src.generator import generate_mongodb_operation
from src.operations import AddAttrOp, RenameFeatureOp, CastAttrOp, DeleteFeatureOp
from src.types import DataType as T


class Capture(monitoring.CommandListener):
    def __init__(self):
        self.events = []

    def started(self, event):
        if event.command_name == "update":
            self.events.append((event.command["ordered"],
                                [u.get("upsert", False) for u in event.command["updates"]]))

    def succeeded(self, event):
        pass

    def failed(self, event):
        pass


def run():
    cap = Capture()
    with MongoClient("mongodb://127.0.0.1:27017", event_listeners=[cap],
                     serverSelectionTimeoutMS=3000) as client, ExitStack() as cleanup:
        db = client.sco_research_dev

        def create(**options):
            coll = db.create_collection("audit25_" + uuid4().hex, **options)
            cleanup.callback(coll.drop)
            return coll

        pairs = [[create(), create()] for _ in range(2)]
        data = {"_id": "i", "src": {"z": [Int64(1), 1, True], "a": "a"}, "keep": 7}
        ops = [AddAttrOp("A", "x", T.STRING, "2"), CastAttrOp("A", "x", T.INT),
               DeleteFeatureOp("B", "keep"), RenameFeatureOp("A", "src", "dst")]
        for pair in pairs:
            for coll in pair:
                coll.insert_one(dict(data))
        specs = [generate_mongodb_operation(op) for op in ops]
        for spec in specs:
            pairs[0][spec.collection == "B"].update_many(spec.filter_doc, spec.update_spec, upsert=spec.upsert)
        cap.events.clear()
        for target, run_specs in [(0, specs[:2]), (1, specs[2:3]), (0, specs[3:])]:
            pairs[1][target].bulk_write([UpdateMany(s.filter_doc, s.update_spec, upsert=s.upsert)
                                         for s in run_specs], ordered=True)
        print("B2 ordered command / upsert flags", cap.events)
        for a, b in zip(*pairs):
            assert BSON.encode(a.find_one()) == BSON.encode(b.find_one())
        print("B1/B2 raw-encoded fixture documents match")
        coll = create()
        coll.insert_one({"_id": "i"})
        for count in [1000, 1001]:
            try:
                coll.update_many({}, [{"$set": {"a": 1}}] * count)
                print("stages", count, "success")
            except OperationFailure as exc:
                print("stages", count, "error", exc.code)
        # One document illustrates persisted writes versus internal aggregation values.
        large = "s" * (8 * 1024 * 1024 + 1024)
        coll.replace_one({}, {"_id": "i", "old": large})
        add = {"$set": {"new": {"$literal": large}}}
        remove = {"$unset": ["old"]}
        try:
            coll.update_many({}, [add])
            print("oversize persisted prefix unexpectedly accepted")
        except OperationFailure as exc:
            print("oversize persisted prefix error", exc.code)
        for steps in [[remove], [add]]:
            coll.update_many({}, steps)
        print("delete then add, separate writes: success")
        coll.replace_one({}, {"_id": "i", "old": large})
        try:
            coll.update_many({}, [add, remove])
            print("add then delete, one pipeline: success")
        except OperationFailure as exc:
            print("add then delete, one pipeline: error", exc.code)
        checked = create(validator={"$or": [{"old": {"$exists": True}}, {"new": {"$exists": True}}]})
        checked.insert_one({"_id": "i", "old": 1})
        try:
            checked.update_many({}, {"$unset": {"old": 1}})
        except OperationFailure as exc:
            print("validator, first sequential DELETE error", exc.code)
        checked.update_many({}, [remove, {"$set": {"new": 1}}])
        print("validator, fused DELETE/ADD succeeds", checked.find_one())


if __name__ == "__main__":
    run()

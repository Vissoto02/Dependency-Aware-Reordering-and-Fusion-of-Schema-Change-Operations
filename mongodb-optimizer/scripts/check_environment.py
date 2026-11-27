"""Environment verification script for the MongoDB SCO research prototype."""

from __future__ import annotations

import platform
import sys
import uuid
from datetime import datetime, timezone

import pymongo
from pymongo import MongoClient
from pymongo.errors import PyMongoError

MONGO_URI = "mongodb://127.0.0.1:27017"
RESEARCH_DB = "sco_research_dev"
CHECK_COLLECTION = "env_check"


def main() -> int:
    test_id = f"env_check_{uuid.uuid4().hex}"
    client: MongoClient | None = None

    print(f"Python version : {platform.python_version()} ({sys.executable})")
    print(f"PyMongo version: {pymongo.__version__}")

    try:
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)

        # 1-2. Ping local MongoDB server
        ping_res = client.admin.command("ping")
        assert ping_res.get("ok") == 1.0, f"Unexpected ping response: {ping_res}"
        print("Ping check     : PASSED")

        # 3. Report MongoDB Server version
        server_info = client.server_info()
        print(f"MongoDB Server : {server_info.get('version')}")

        collection = client[RESEARCH_DB][CHECK_COLLECTION]

        # 5. Insert unique temporary document
        doc = {
            "_id": test_id,
            "purpose": "phase_2_1_env_check",
            "status": "inserted",
            "created_at": datetime.now(timezone.utc),
        }
        insert_res = collection.insert_one(doc)
        assert insert_res.inserted_id == test_id, "Inserted _id mismatch"
        print(f"Insert check   : PASSED (_id={test_id})")

        # 6. Read and verify contents
        fetched = collection.find_one({"_id": test_id})
        assert fetched is not None, "Inserted document not found"
        assert fetched["purpose"] == "phase_2_1_env_check"
        assert fetched["status"] == "inserted"
        print("Read check     : PASSED")

        # 7. Update and verify update
        update_res = collection.update_one(
            {"_id": test_id},
            {"$set": {"status": "updated", "verified": True}},
        )
        assert update_res.matched_count == 1 and update_res.modified_count == 1
        updated = collection.find_one({"_id": test_id})
        assert updated is not None
        assert updated["status"] == "updated"
        assert updated["verified"] is True
        print("Update check   : PASSED")

        print("All environment checks PASSED.")
        return 0

    except (PyMongoError, AssertionError) as exc:
        print(f"Environment check FAILED: {exc}", file=sys.stderr)
        return 1

    finally:
        if client is not None:
            try:
                # 8. Remove only the temporary document created by this script
                del_res = client[RESEARCH_DB][CHECK_COLLECTION].delete_one({"_id": test_id})
                print(f"Cleanup        : deleted_count={del_res.deleted_count} (_id={test_id})")
            except PyMongoError as cleanup_exc:
                print(f"Cleanup FAILED : {cleanup_exc}", file=sys.stderr)
            finally:
                client.close()


if __name__ == "__main__":
    raise SystemExit(main())

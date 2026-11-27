"""Minimal pytest integration test for local MongoDB connectivity and CRUD."""

from __future__ import annotations

import uuid
from typing import Iterator

import pytest
from pymongo import MongoClient
from pymongo.collection import Collection

MONGO_URI = "mongodb://127.0.0.1:27017"
RESEARCH_DB = "sco_research_dev"
TEST_COLLECTION = "env_check"


@pytest.fixture()
def mongo_collection() -> Iterator[Collection]:
    """Provide a MongoDB collection handle without dropping databases or collections."""
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        yield client[RESEARCH_DB][TEST_COLLECTION]
    finally:
        client.close()


def test_mongodb_connectivity_and_crud(mongo_collection: Collection) -> None:
    """Verify ping, insert, retrieve, update, and targeted cleanup."""
    ping_res = mongo_collection.database.client.admin.command("ping")
    assert ping_res.get("ok") == 1.0

    test_id = f"pytest_env_{uuid.uuid4().hex}"
    try:
        insert_res = mongo_collection.insert_one(
            {"_id": test_id, "phase": "2.1", "state": "initial"}
        )
        assert insert_res.inserted_id == test_id

        retrieved = mongo_collection.find_one({"_id": test_id})
        assert retrieved is not None
        assert retrieved["phase"] == "2.1"
        assert retrieved["state"] == "initial"

        update_res = mongo_collection.update_one(
            {"_id": test_id},
            {"$set": {"state": "updated", "checked": True}},
        )
        assert update_res.matched_count == 1
        assert update_res.modified_count == 1

        updated = mongo_collection.find_one({"_id": test_id})
        assert updated is not None
        assert updated["state"] == "updated"
        assert updated["checked"] is True
    finally:
        delete_res = mongo_collection.delete_one({"_id": test_id})
        assert delete_res.deleted_count == 1
        assert mongo_collection.find_one({"_id": test_id}) is None

"""Pytest plugin: isolate the single fixture that normally uses a fixed collection."""
import uuid

from pymongo import MongoClient


def pytest_runtest_setup(item):
    if item.module.__name__.split(".")[-1] == "test_environment":
        name = "audit_env_" + uuid.uuid4().hex
        with MongoClient(item.module.MONGO_URI, serverSelectionTimeoutMS=5000) as client:
            client[item.module.RESEARCH_DB].create_collection(name)
        item.module.TEST_COLLECTION = name
        item._audit_owned_collection = name


def pytest_runtest_teardown(item):
    name = getattr(item, "_audit_owned_collection", None)
    if name:
        with MongoClient(item.module.MONGO_URI, serverSelectionTimeoutMS=5000) as client:
            client[item.module.RESEARCH_DB].drop_collection(name)

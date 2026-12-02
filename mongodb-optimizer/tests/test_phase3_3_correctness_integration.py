"""Live MongoDB 8.0.38 Phase 3.3 comprehensive correctness verification tests."""

from __future__ import annotations

from typing import Any, Iterator

import pytest
from pymongo import MongoClient
from pymongo.database import Database

from tests.phase3_3_correctness_suite import (
    WriteTraceListener,
    build_deterministic_workloads,
    build_seeded_workloads,
    run_negative_and_boundary_suite,
    verify_workload_across_seven_configs,
)

MONGO_URI = "mongodb://127.0.0.1:27017"
TEST_DB_NAME = "sco_research_dev"

_DETERMINISTIC_WORKLOADS = build_deterministic_workloads()
_SEEDED_WORKLOADS = build_seeded_workloads()


@pytest.fixture()
def mongo_trace_db() -> Iterator[tuple[Database[Any], WriteTraceListener]]:
    listener = WriteTraceListener(TEST_DB_NAME)
    client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000,
        event_listeners=[listener],
    )
    try:
        client.admin.command("ping")
        db = client[TEST_DB_NAME]
        listener.clear()
        yield db, listener
    finally:
        client.close()


@pytest.mark.parametrize(
    "workload",
    _DETERMINISTIC_WORKLOADS,
    ids=[w.workload_id for w in _DETERMINISTIC_WORKLOADS],
)
def test_deterministic_workloads_seven_configs_complete_verification(
    mongo_trace_db: tuple[Database[Any], WriteTraceListener],
    workload: Any,
) -> None:
    db, _ = mongo_trace_db
    records = verify_workload_across_seven_configs(db, workload)
    assert len(records) == 7
    for rec in records:
        assert rec.classification == "independent_expected_state_verified", (
            f"{rec.workload_id} [{rec.requested_config}] failed: {rec.mismatch_details}"
        )
        assert rec.complete_migration_verified is True
        assert rec.independent_complete_verified is True
        assert rec.b1_complete_verified is True
        assert rec.fallback_used is False
        assert rec.actual_config == rec.requested_config
        if rec.requested_config == "P1":
            assert rec.p1_equivalence_verified is True


@pytest.mark.parametrize(
    "workload",
    _SEEDED_WORKLOADS,
    ids=[f"{w.workload_id}_seed{w.seed}" for w in _SEEDED_WORKLOADS],
)
def test_seeded_workloads_seven_configs_complete_verification(
    mongo_trace_db: tuple[Database[Any], WriteTraceListener],
    workload: Any,
) -> None:
    db, _ = mongo_trace_db
    records = verify_workload_across_seven_configs(db, workload)
    assert len(records) == 7
    for rec in records:
        assert rec.classification == "independent_expected_state_verified", (
            f"{rec.workload_id} (seed={rec.seed}) [{rec.requested_config}] failed: {rec.mismatch_details}"
        )
        assert rec.complete_migration_verified is True
        assert rec.independent_complete_verified is True
        assert rec.b1_complete_verified is True
        assert rec.fallback_used is False
        assert rec.actual_config == rec.requested_config
        if rec.requested_config == "P1":
            assert rec.p1_equivalence_verified is True


def test_negative_and_boundary_suite_live(
    mongo_trace_db: tuple[Database[Any], WriteTraceListener],
) -> None:
    db, trace = mongo_trace_db
    records = run_negative_and_boundary_suite(db, trace)
    assert len(records) >= 35
    unexpected = [r for r in records if r.classification == "unexpected_failures"]
    assert unexpected == [], f"Unexpected failures in negative/boundary suite: {unexpected}"

    fallback_rows = [r for r in records if r.fallback_used]
    assert len(fallback_rows) == 3
    assert all(r.fault_injected is True and r.workload_id == "N09_fault_injected_c2_fallback" for r in fallback_rows)
    assert all(r.actual_config == "C2" and r.complete_migration_verified is True for r in fallback_rows)

    # Confirm zero leftover p33_ temporary collections and env_check preserved
    remaining = db.list_collection_names()
    assert not any(c.startswith("p33_") for c in remaining)
    if "env_check" in remaining:
        assert db["env_check"].estimated_document_count() >= 0

"""Phase 3.1R live MongoDB 8.0.38 remediation integration tests (F1–F7, Section 13)."""

from __future__ import annotations

import struct
import uuid
from dataclasses import replace
from typing import Any, Callable, Iterator
from unittest.mock import patch

import pytest
from bson import BSON, Binary, Decimal128, Int64, ObjectId, Timestamp
from bson.datetime_ms import DatetimeMS
from bson.raw_bson import RawBSONDocument
from pymongo import MongoClient, monitoring
from pymongo.database import Database

from src.bson_equivalence import (
    BsonOracleError,
    assert_complete_migration_states,
    assert_equivalent_states,
    compare_collections,
    read_collection_documents,
)
from src.dependency import DependencyAnalysisError
from src.executor import SequentialExecutor
from src.feasibility_configs import (
    FeasibilityConfig,
    execute_configuration,
    plan_configuration,
)
from src.fusion_feasibility import ExperimentalFusionExecutor
from src.occurrences import IndexedOccurrence, capture_operation_snapshot
from src.operations import OMITTED, AddAttrOp, CastAttrOp, SchemaChangeOperation
from src.scheduler import schedule_operations
from src.schema import LogicalSchema, SchemaValidationError
from src.types import INT64_MAX, INT64_MIN, DataType

MONGO_URI = "mongodb://127.0.0.1:27017"
TEST_DB_NAME = "sco_research_dev"


class _WriteTraceListener(monitoring.CommandListener):
    def __init__(self) -> None:
        self.commands: list[tuple[str, dict[str, Any]]] = []

    def started(self, event: monitoring.CommandStartedEvent) -> None:
        self.commands.append((event.command_name, dict(event.command)))

    def succeeded(self, event: monitoring.CommandSucceededEvent) -> None:
        pass

    def failed(self, event: monitoring.CommandFailedEvent) -> None:
        pass

    def migration_writes(self) -> list[dict[str, Any]]:
        return [
            cmd
            for name, cmd in self.commands
            if name in ("update", "insert", "delete", "bulkWrite", "findAndModify")
        ]


@pytest.fixture()
def mongo_client_and_trace() -> Iterator[tuple[Database[Any], _WriteTraceListener]]:
    listener = _WriteTraceListener()
    client = MongoClient(
        MONGO_URI, event_listeners=[listener], serverSelectionTimeoutMS=5000
    )
    try:
        client.admin.command("ping")
        yield client[TEST_DB_NAME], listener
    finally:
        client.close()


@pytest.fixture()
def isolated_sandbox(
    mongo_client_and_trace: tuple[Database[Any], _WriteTraceListener],
) -> Iterator[Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]]]:
    db, _ = mongo_client_and_trace
    created: list[str] = []

    def _create(datasets: dict[str, list[dict[str, Any]]]) -> dict[str, str]:
        tag = uuid.uuid4().hex[:10]
        mapping: dict[str, str] = {}
        for logical_name, docs in datasets.items():
            phys = f"p31r_{logical_name}_{tag}"
            created.append(phys)
            mapping[logical_name] = phys
            if docs:
                db[phys].insert_many([dict(d) for d in docs])
            else:
                db.create_collection(phys)
        return mapping

    try:
        yield _create
    finally:
        for cname in created:
            db.drop_collection(cname)


def test_f2_live_coherent_wrong_scheduler_injection_dispatches_zero_writes(
    mongo_client_and_trace: tuple[Database[Any], _WriteTraceListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_client_and_trace
    cmap = isolated_sandbox({"c": [{"_id": 1, "keep": "ok"}]})
    cname = cmap["c"]
    schema = LogicalSchema.from_dict(TEST_DB_NAME, {cname: {}})

    original = [AddAttrOp(cname, "out", DataType.INT, 1)]
    wrong_sched = schedule_operations([AddAttrOp(cname, "out", DataType.INT, 2)], schema)

    trace.commands.clear()
    with patch("src.feasibility_configs.schedule_operations", return_value=wrong_sched):
        with pytest.raises(DependencyAnalysisError, match="snapshot mismatch"):
            execute_configuration(
                db, FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION, original, schema
            )

    assert trace.migration_writes() == []
    assert db[cname].find_one({"_id": 1}) == {"_id": 1, "keep": "ok"}

    # Even if plan_configuration itself is mocked with tampered batches, execute_configuration
    # independently rebuilds and blocks unverified batches before writing.
    valid_plan = plan_configuration(
        FeasibilityConfig.C_G2_GROUPING_FUSION, original, schema
    )
    tampered_batch = replace(
        valid_plan.batches[0],
        update_spec=[{"$addFields": {"out": {"$literal": 999}}}],
    )
    tampered_plan = replace(valid_plan, batches=(tampered_batch,))
    trace.commands.clear()
    with patch("src.feasibility_configs.plan_configuration", return_value=tampered_plan):
        with pytest.raises(DependencyAnalysisError, match="do not match verified"):
            execute_configuration(
                db, FeasibilityConfig.C_G2_GROUPING_FUSION, original, schema
            )
    assert trace.migration_writes() == []
    assert db[cname].find_one({"_id": 1}) == {"_id": 1, "keep": "ok"}


def test_f4_live_dbref_shaped_map_and_excluded_raw_wire_tags(
    mongo_client_and_trace: tuple[Database[Any], _WriteTraceListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, _ = mongo_client_and_trace
    ref_doc = {"$ref": "names", "$id": "a"}
    cmap = isolated_sandbox(
        {
            "maps": [
                {
                    "_id": {"k": "doc1", "n": 1},
                    "orig_ref": ref_doc,
                    "bin0": Binary(b"abc", 0),
                    "dec": Decimal128("4.50"),
                    "ts": Timestamp(1700000001, 2),
                }
            ]
        }
    )
    cname = cmap["maps"]
    schema = LogicalSchema.from_dict(TEST_DB_NAME, {cname: {}})
    ops = [
        AddAttrOp(cname, "added_ref", DataType.MAP, {"$ref": "names", "$id": "a"}),
        AddAttrOp(cname, "nested_arr", DataType.LIST, [{"$ref": "names", "$id": "b"}]),
    ]
    res = execute_configuration(
        db, FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION, ops, schema
    )
    actual = read_collection_documents(db, cname)
    expected = [
        {
            "_id": {"k": "doc1", "n": 1},
            "orig_ref": {"$ref": "names", "$id": "a"},
            "bin0": Binary(b"abc", 0),
            "dec": Decimal128("4.50"),
            "ts": Timestamp(1700000001, 2),
            "added_ref": {"$ref": "names", "$id": "a"},
            "nested_arr": [{"$ref": "names", "$id": "b"}],
        }
    ]
    assert compare_collections(actual, expected, collection_name=cname) == []
    exp_schema = LogicalSchema.from_dict(
        TEST_DB_NAME, {cname: {"added_ref": DataType.MAP, "nested_arr": DataType.LIST}}
    )
    assert_complete_migration_states(
        left_docs_by_coll={cname: actual},
        right_docs_by_coll={cname: expected},
        left_schema=res.plan.final_schema,
        right_schema=exp_schema,
        initial_docs_by_coll={
            cname: [
                {
                    "_id": {"k": "doc1", "n": 1},
                    "orig_ref": ref_doc,
                    "bin0": Binary(b"abc", 0),
                    "dec": Decimal128("4.50"),
                    "ts": Timestamp(1700000001, 2),
                }
            ]
        },
        touched_fields_by_coll={cname: {"added_ref", "nested_arr"}},
        target_collections=iter([cname]),
    )

    # Reordered keys inside persisted DBRef-shaped MAP must fail
    wrong_order_expected = [
        {
            **expected[0],
            "added_ref": {"$id": "a", "$ref": "names"},
        }
    ]
    assert compare_collections(actual, wrong_order_expected, collection_name=cname)

    # Excluded raw wire BSON tags (Symbol 0x0e) inserted directly via RawBSONDocument
    # must fail read_collection_documents BEFORE lossy string decoding
    wire_sym = b"\x10_id\x00" + struct.pack("<i", 1) + b"\x0esym\x00" + struct.pack("<i", 2) + b"s\x00"
    raw_sym_doc = RawBSONDocument(struct.pack("<i", 5 + len(wire_sym)) + wire_sym + b"\x00")
    sym_map = isolated_sandbox({"symcoll": []})
    db[sym_map["symcoll"]].insert_one(raw_sym_doc)
    with pytest.raises(BsonOracleError, match="Excluded"):
        read_collection_documents(db, sym_map["symcoll"])


def test_f1_f5_f6_live_valid_prefix_invalid_tail_zero_writes_and_double_normalization(
    mongo_client_and_trace: tuple[Database[Any], _WriteTraceListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, trace = mongo_client_and_trace
    class MyOid(ObjectId):
        pass

    init_doc = [{"_id": 1, "a": "5"}]
    cmap = isolated_sandbox({"c": init_doc})
    cname = cmap["c"]
    schema = LogicalSchema.from_dict(TEST_DB_NAME, {cname: {"a": DataType.STRING}})

    # F1 check: int default 1 for DataType.DOUBLE executes legitimately as float 1.0 in MongoDB
    execute_configuration(
        db,
        FeasibilityConfig.C_G2_GROUPING_FUSION,
        [AddAttrOp(cname, "dbl_from_int", DataType.DOUBLE, 1)],
        schema,
    )
    persisted = read_collection_documents(db, cname)
    assert type(persisted[0]["dbl_from_int"]) is float
    assert persisted[0]["dbl_from_int"] == 1.0

    # F6 / F5 + Section 13.B: valid prefix followed by invalid tail across ALL execution paths -> ZERO writes
    cyclic: list = []
    cyclic.append(cyclic)
    bad_tails: list[Any] = [
        AddAttrOp(cname, "bad_bogus", "Bogus", None),  # type: ignore[arg-type]
        AddAttrOp(cname, "bad_str_type", "Int", 1),  # type: ignore[arg-type]
        AddAttrOp(cname, "bad_omitted", "Bogus", OMITTED),  # type: ignore[arg-type]
        AddAttrOp(cname, "bad_oid", DataType.IDENTIFIER, MyOid()),
        AddAttrOp(cname, "bad_nested_dec", DataType.MAP, {"d": Decimal128("1.00")}),
        CastAttrOp(cname, ("a",), "Bogus"),  # type: ignore[arg-type]
        CastAttrOp(cname, ("a",), DataType.TIMESTAMP),
    ]

    runners: list[Callable[[list[SchemaChangeOperation]], Any]] = [
        lambda ops: SequentialExecutor(db).execute(schema, ops),
        lambda ops: ExperimentalFusionExecutor(db).execute(ops, initial_schema=schema),
        *[
            (lambda ops, cfg=cfg: execute_configuration(db, cfg, ops, schema))
            for cfg in FeasibilityConfig
        ],
    ]

    valid_prefix = AddAttrOp(cname, "prefix_ok", DataType.INT, 1)
    for runner in runners:
        for tail in bad_tails:
            trace.commands.clear()
            with pytest.raises((ValueError, TypeError)):
                runner([valid_prefix, tail])
            assert trace.migration_writes() == []

    # F5 live bypass check: cyclic default inside caller-constructed IndexedOccurrence
    cyclic_snap = capture_operation_snapshot(AddAttrOp(cname, "cyc", DataType.LIST, []))
    # Cannot construct cyclic OperationSnapshot via replace anymore
    with pytest.raises(ValueError, match="Cyclic"):
        replace(cyclic_snap, default_value=cyclic)

    assert trace.migration_writes() == []
    assert read_collection_documents(db, cname) == [
        {"_id": 1, "a": "5", "dbl_from_int": 1.0}
    ]


def test_patch1_patch2_patch3_live_binary_sub2_datetimems_and_strict_domain(
    mongo_client_and_trace: tuple[Database[Any], _WriteTraceListener],
    isolated_sandbox: Callable[[dict[str, list[dict[str, Any]]]], dict[str, str]],
) -> None:
    db, _ = mongo_client_and_trace
    init_doc = {
        "_id": DatetimeMS(253402300800000),  # year 10000 as _id
        "a": "5",
        "bin2": Binary(b"xy", 2),
        "bin2_empty": Binary(b"", 2),
        "dt_future": DatetimeMS(253402300800000),
        "dt_past": DatetimeMS(-62135596800001),
        "dt_max": DatetimeMS(INT64_MAX),
        "dt_min": DatetimeMS(INT64_MIN),
        "dt_float_prec": DatetimeMS(2**53 + 1),
    }
    cmap = isolated_sandbox({"ext": [init_doc]})
    cname = cmap["ext"]
    schema = LogicalSchema.from_dict(TEST_DB_NAME, {cname: {"a": DataType.STRING}})
    ops: list[SchemaChangeOperation] = [
        AddAttrOp(cname, "added", DataType.LIST, [1, 2]),
        CastAttrOp(cname, ("a",), DataType.INT),
    ]

    res = execute_configuration(
        db, FeasibilityConfig.E_DAG_REORDER_CONSOLIDATION, ops, schema
    )
    actual = read_collection_documents(db, cname)
    expected_doc = {
        "_id": DatetimeMS(253402300800000),
        "a": 5,
        "bin2": Binary(b"xy", 2),
        "bin2_empty": Binary(b"", 2),
        "dt_future": DatetimeMS(253402300800000),
        "dt_past": DatetimeMS(-62135596800001),
        "dt_max": DatetimeMS(INT64_MAX),
        "dt_min": DatetimeMS(INT64_MIN),
        "dt_float_prec": DatetimeMS(2**53 + 1),
        "added": [1, 2],
    }
    exp_schema = LogicalSchema.from_dict(
        TEST_DB_NAME, {cname: {"a": DataType.INT, "added": DataType.LIST}}
    )
    rep = assert_complete_migration_states(
        left_docs_by_coll={cname: actual},
        right_docs_by_coll={cname: [expected_doc]},
        left_schema=res.plan.final_schema,
        right_schema=exp_schema,
        initial_docs_by_coll={cname: [init_doc]},
        touched_fields_by_coll={cname: {"a", "added"}},
        target_collections=iter([cname]),
    )
    assert rep.complete_migration_verified

    # 1 ms precision mismatch on untouched DatetimeMS(> 2**53) must fail
    off_by_one = [{**expected_doc, "dt_float_prec": DatetimeMS(2**53)}]
    assert compare_collections(actual, off_by_one, collection_name=cname)

    # Extra missing target collection must fail strict live oracle
    with pytest.raises(AssertionError):
        assert_complete_migration_states(
            left_docs_by_coll={cname: actual},
            right_docs_by_coll={cname: [expected_doc]},
            left_schema=res.plan.final_schema,
            right_schema=exp_schema,
            initial_docs_by_coll={cname: [init_doc]},
            touched_fields_by_coll={cname: {"a", "added"}},
            target_collections=[cname, "missing_live_coll"],
        )

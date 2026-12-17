"""Focused live verifier for Phase 3.4R Final Targeted Release Patch (F5, F6, F7)."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
from typing import Any
from unittest.mock import patch
import uuid

from bson import BSON
from pymongo import MongoClient

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmarks.runner import (  # noqa: E402
    ACTIVE_SEVEN_CONFIGS,
    BenchmarkRunConfig,
    BenchmarkRunner,
)
from benchmarks.workload_generator import (  # noqa: E402
    CANONICAL_DEPENDENCY_DENSITY_DEFINITION,
    DEFAULT_LOCAL_SERVER_LIMITS,
    GeneratedWorkload,
    WorkloadFamily,
    WorkloadSpec,
    _compute_canonical_fingerprints,
    _compute_workload_actual_metrics,
    generate_benchmark_workload,
    load_workload_bson_bundle,
    recompute_workload_feasibility_for_environment,
    save_workload_bson_bundle,
    verify_workload_bundle_consistency,
)
from scripts import run_benchmarks as cli_mod  # noqa: E402
from src.bson_equivalence import decode_raw_bson_document  # noqa: E402
from src.operations import AddAttrOp, CastAttrOp, DeleteFeatureOp  # noqa: E402
from src.schema import LogicalSchema  # noqa: E402
from src.types import DataType  # noqa: E402

MONGO_URI = "mongodb://127.0.0.1:27017"
DB_NAME = "sco_research_dev"


def main() -> int:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)

        # F5: Persistence boundary feasibility + live 9 MB ADD/DELETE execution + uncertain reconciliation
        spec_9m = WorkloadSpec.create(
            workload_id="VP_F5_9MB",
            family=WorkloadFamily.SMALL_OVERHEAD,
            dataset_seed=9101,
            workload_seed=9101,
            requested_doc_count=1,
            requested_collection_count=1,
            requested_sco_count=2,
        )
        schema_9m = LogicalSchema.from_dict(DB_NAME, {"coll_0": {"old": DataType.STRING}})
        docs_9m = {"coll_0": [{"_id": 0, "old": "O" * 9_000_000}]}
        ops_9m = [
            AddAttrOp("coll_0", "new", DataType.STRING, "N" * 8_500_000),
            DeleteFeatureOp("coll_0", ("old",)),
        ]
        act_9m = _compute_workload_actual_metrics(spec_9m, schema_9m, ops_9m, docs_9m)
        assert act_9m.feasibility_status == "partial_config_feasible"
        assert act_9m.feasible_configs == ("C1", "C2", "C3", "C4", "P1")
        sfp, dfp, wfp = _compute_canonical_fingerprints(DB_NAME, schema_9m, ops_9m, docs_9m, spec_9m)
        gw_9m = GeneratedWorkload(
            spec=spec_9m,
            database_name=DB_NAME,
            logical_schema=schema_9m,
            operations=ops_9m,
            initial_docs_by_coll=docs_9m,
            actual_metrics=act_9m,
            script_fingerprint=sfp,
            dataset_fingerprint=dfp,
            workload_fingerprint=wfp,
        )

        res_9m = BenchmarkRunner(
            BenchmarkRunConfig(
                experiment_id=f"vp34r_f5_{uuid.uuid4().hex[:6]}",
                mongo_uri=MONGO_URI,
                database_name=DB_NAME,
                configs=ACTIVE_SEVEN_CONFIGS,
                warmup_repetitions=0,
                measured_repetitions=1,
                ordering_mode="fixed",
                measure_both_p1_representations=False,
                collect_explain_diagnostics=False,
                include_fault_injected_fallback_control=False,
                output_dir=str(tmp_path / "f5_9m"),
            )
        ).run([gw_9m])
        assert res_9m.experiment_status == "completed"
        by_9m = {r.requested_config: r for r in res_9m.raw_observations}
        assert all(by_9m[c].status == "failed_execution" and not by_9m[c].unexpected_failure for c in ("B1", "B2"))
        assert all(by_9m[c].status == "succeeded" and by_9m[c].correctness_verified for c in ("C1", "C2", "C3", "C4", "P1"))
        print("[OK] F5 persistence-boundary live 9 MB ADD/DELETE across all 7 configs")

        # F6: Spec/Metrics repeat-__init__ rejection + tampered metadata/label rejection + env drift check
        gw_f6 = generate_benchmark_workload(
            WorkloadSpec.create(
                workload_id="VP_F6",
                family=WorkloadFamily.MIXED_DEPENDENCIES,
                dataset_seed=9102,
                workload_seed=9202,
                requested_doc_count=4,
                requested_collection_count=2,
                requested_sco_count=4,
            )
        )
        assert gw_f6.actual_metrics.dependency_density_definition == CANONICAL_DEPENDENCY_DENSITY_DEFINITION
        try:
            gw_f6.spec.__init__(
                workload_id="X",
                family=WorkloadFamily.SMALL_OVERHEAD,
                dataset_seed=1,
                workload_seed=999999,
            )
            raise AssertionError("Expected AttributeError on spec.__init__")
        except AttributeError:
            pass
        bp, mp = save_workload_bson_bundle(gw_f6, tmp_path / "f6_ds")
        verify_workload_bundle_consistency(bp, mp)
        raw = decode_raw_bson_document(bp.read_bytes())
        raw["actual_metrics"]["dependency_density_definition"] = "edges divided by document count"
        bad_bp = tmp_path / "f6_ds" / "bad_lbl.bson"
        bad_bp.write_bytes(bytes(BSON.encode(raw)))
        try:
            load_workload_bson_bundle(bad_bp)
            raise AssertionError("Expected ValueError on altered dependency_density_definition")
        except ValueError:
            pass
        recomp = recompute_workload_feasibility_for_environment(
            gw_9m, server_limits={**DEFAULT_LOCAL_SERVER_LIMITS, "maxBsonObjectSize": 8_000_000}
        )
        assert recomp["current_environment_feasibility"]["feasibility_status"] == "exceeds_server_limit"
        print("[OK] F6 deep immutability, canonical bundle metadata validation & env drift check")

        # F7: Partial-feasible B2 corrupted DB state fails BOTH Runner AND CLI
        spec_p = WorkloadSpec.create(
            workload_id="VP_F7_PARTIAL",
            family=WorkloadFamily.SMALL_OVERHEAD,
            dataset_seed=9103,
            workload_seed=9103,
            requested_doc_count=1,
            requested_collection_count=1,
            requested_sco_count=4,
        )
        sch_p = LogicalSchema.from_dict(DB_NAME, {"coll_0": {"k": DataType.INT}})
        docs_p = {"coll_0": [{"_id": 0, "k": 1}]}
        ops_p = [
            AddAttrOp("coll_0", "b1", DataType.STRING, "A" * 8_500_000),
            DeleteFeatureOp("coll_0", ("b1",)),
            AddAttrOp("coll_0", "b2", DataType.STRING, "B" * 8_500_000),
            DeleteFeatureOp("coll_0", ("b2",)),
        ]
        act_p = _compute_workload_actual_metrics(spec_p, sch_p, ops_p, docs_p)
        sfp_p, dfp_p, wfp_p = _compute_canonical_fingerprints(DB_NAME, sch_p, ops_p, docs_p, spec_p)
        gw_p = GeneratedWorkload(
            spec=spec_p,
            database_name=DB_NAME,
            logical_schema=sch_p,
            operations=ops_p,
            initial_docs_by_coll=docs_p,
            actual_metrics=act_p,
            script_fingerprint=sfp_p,
            dataset_fingerprint=dfp_p,
            workload_fingerprint=wfp_p,
        )
        import benchmarks.runner as runner_mod

        orig_read = runner_mod.read_collection_documents
        seen = 0

        def _corrupt_b2(db: Any, cname: str) -> Any:
            nonlocal seen
            seen += 1
            rows = orig_read(db, cname)
            if seen == 4:
                cpy = [dict(d) for d in rows]
                cpy[0]["bad"] = 1
                return cpy
            return rows

        out_p = tmp_path / "f7_corrupt"
        with patch("benchmarks.runner.read_collection_documents", side_effect=_corrupt_b2):
            res_p = BenchmarkRunner(
                BenchmarkRunConfig(
                    experiment_id=f"vp34r_f7_{uuid.uuid4().hex[:6]}",
                    mongo_uri=MONGO_URI,
                    database_name=DB_NAME,
                    configs=ACTIVE_SEVEN_CONFIGS,
                    warmup_repetitions=0,
                    measured_repetitions=1,
                    ordering_mode="fixed",
                    measure_both_p1_representations=False,
                    collect_explain_diagnostics=False,
                    include_fault_injected_fallback_control=False,
                    output_dir=str(out_p),
                )
            ).run([gw_p])
        assert res_p.experiment_status == "completed_with_run_failures"
        assert cli_mod._validate_cli_run_outcomes(res_p, boundaries_requested=()) != []
        assert res_p.stray_runner_collections == ()
        assert res_p.pre_existing_collections_preserved is True
        print("[OK] F7 unified runner + CLI rejection on partial-feasible corrupted B2 state")

        client: MongoClient[dict[str, Any]] = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        try:
            colls = sorted(client[DB_NAME].list_collection_names())
            assert colls == ["env_check"], f"Unexpected collections left in DB: {colls}"
        finally:
            client.close()
        print("STATUS: PHASE 3.4R FINAL PATCH VERIFICATION PASSED (F5, F6, F7)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

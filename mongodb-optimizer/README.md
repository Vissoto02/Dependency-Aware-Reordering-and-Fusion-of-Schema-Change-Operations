# MongoDB SCO Research Prototype (`mongodb-optimizer`)

Independent Python/PyMongo research prototype for **Dependency-Aware Reordering and Fusion of Schema Change Operations in MongoDB**, inspired by the Orion schema evolution engine (Hernández Chillón et al., IEEE TKDE 2024). This repository is separate from and does not modify the original Java/Xtend `uschema-main`, `uschema-engineering-main`, or `uschema-inference-main` repositories.

> **Current Project Status (Phase 3 Approved via `C:\DBMS\audit34release-815d` — Phases 4.1–4.3 & Phase 5.1 Final Analysis, Academic Tables, and Publication Figures Completed):** Pre-Phase 3 and methodology/specification/design documentation are consolidated across [Document 06 v4.0](../research/Document%2006%20%E2%80%94%20Literature%20Review%20Matrix.mdown), [Document 07 v4.0](../research/Document%2007%20%E2%80%94%20Research%20Gap%20and%20Novelty.mdown), [Document 08 v3.15](../research/Document%2008%20%E2%80%94%20Research%20Methodology%20Foundation.mdown), [Document 09 v1.1](../research/Document%2009%20%E2%80%94%20Experimental%20Design.mdown), and [Document 10 v1.17](../research/Document%2010%20%E2%80%94%20Algorithm%20Specification.md). **Phase 3** (`Phase 3.1`–`3.4R`, including `checkpoints/phase_3_approved_release_checkpoint.zip`) passed final independent Codex verification (`C:\DBMS\audit34release-815d`, **`209/209` pytest tests in `248.31s`**, `0` failures or skips, verdict: **`APPROVED FOR PHASE 4 PILOT EXPERIMENTS`**). **Phase 4.1** completed pilot calibration (`scripts/run_phase_4_1_pilots.py`, `results/phase_4_1_pilots/pilot_calibration_report.json`: `17` completed 7-config workloads, `861` raw / `623` measured verified matched runs). **Phase 4.2** finalized and archived pre-execution [`Document 09 v1.1`](../research/Document%2009%20%E2%80%94%20Experimental%20Design.mdown) (`results/phase_4_3_formal/document_09_v1_1_approved_pre_execution.mdown`, `checkpoints/phase_4_2_approved_design_checkpoint.zip`). **Phase 4.3** completed full controlled data collection and independent Codex audit (`scripts/run_phase_4_3_formal.py`, `results/phase_4_3_formal/reconciliation_report.json`, `C:\DBMS\audit43-99e6\REPORT.md`: **`41 / 41`** distinct bundles [`53` study slots], **`2,583`** raw DB runs [`574` warm-ups + `2,009` measured], **`2,009 / 2,009`** independent-and-`B1` verified matched runs, **`369 / 369`** equivalent `P1` pairs, **`287`** explain reports, **`0`** fallbacks, **`0`** unexpected failures). **Phase 5.1** completed reproducible offline statistical analysis, reporting-correction alignment, all `12` academic tables, and `13` IEEE-style PDF/SVG/300-DPI PNG candidate figures (`scripts/analyze_formal_results.py`, `scripts/plot_formal_figures.py`, `requirements-analysis.txt`, `analysis/final_results/final_analysis_report.md`), cross-checked against `C:\DBMS\audit43-99e6` (`max_numeric_delta = 0.000e+00`) with all `20` frozen SHA256 hashes unchanged and historical `formal_preliminary_analysis.json` / Phase 2.4–4.1 artifacts preserved, ready for IEEE conference paper writing (**Phase 5.2**).

---

## Directory Structure

```text
C:\DBMS\mongodb-optimizer\
├── .venv\                              # Dedicated Python virtual environment
├── benchmarks\                         # Phase 3.4B benchmark infrastructure
│   ├── __init__.py
│   ├── workload_generator.py           # Deterministic workload families A-H + K1/K2, BSON bundles & conflict density
│   ├── telemetry.py                    # Scoped 13-metric CommandListener wire telemetry & offline size-1 explain
│   └── runner.py                       # Seven-configuration BenchmarkRunner, reset checks & CSV/JSON archiving
├── datasets\                           # Type-preserving .bson workload bundles & manifests (generated at runtime)
├── results\
│   ├── phase_2_4_test_output.txt       # Frozen historical Phase 2.4 pytest evidence (untouched)
│   ├── phase_2_4_demo_output.txt       # Frozen historical Phase 2.4 demo evidence (untouched)
│   ├── phase_3_1_test_output.txt       # Frozen Phase 3.1 pytest evidence (76 passed, untouched)
│   ├── phase_3_1_demo_output.txt       # Frozen Phase 3.1 demo output (untouched)
│   ├── phase_3_1r_test_output.txt      # Frozen Phase 3.1R initial pytest evidence (88 passed)
│   ├── phase_3_1r_demo_output.txt      # Frozen Phase 3.1R reproduced feasibility demo output
│   ├── phase_3_1r_probe_output.txt     # Frozen Phase 3.1R independent probe replay outputs
│   ├── phase_3_1r_patch_test_output.txt # Frozen Phase 3.1R final patch pytest evidence (93 passed)
│   ├── phase_3_1r_patch_demo_output.txt # Frozen Phase 3.1R final patch feasibility demo output
│   ├── phase_3_1r_patch_planner_output.txt # Frozen Phase 3.1R final patch 810-case planner replay
│   ├── phase_3_2a_test_output.txt      # Saved Phase 3.2A full pytest evidence (101 passed)
│   ├── phase_3_2a_demo_output.txt      # Saved Phase 3.2A preserved historical A-E demo output
│   ├── phase_3_2a_b2_output.txt        # Saved Phase 3.2A B2 ordered bulk & active configs output
│   ├── phase_3_2b_test_output.txt      # Saved Phase 3.2B full pytest evidence (107 passed)
│   ├── phase_3_2b_demo_output.txt      # Saved Phase 3.2B preserved historical A-E demo output
│   ├── phase_3_2b_equivalence_output.txt # Saved Phase 3.2B P1 8-level & 810+ case equivalence check
│   ├── phase_3_2b_planner_output.txt   # Saved Phase 3.2B independent planner.py replay output
│   ├── phase_3_2c_test_output.txt      # Saved Phase 3.2C full pytest evidence (113 passed)
│   ├── phase_3_2c_demo_output.txt      # Saved Phase 3.2C preserved historical A-E demo output
│   ├── phase_3_2c_fallback_output.txt  # Saved Phase 3.2C unified 7-config & fallback demo output
│   ├── phase_3_2c_equivalence_output.txt # Saved Phase 3.2C P1 8-level & 810+ case equivalence check
│   ├── phase_3_2r_test_output.txt      # Saved Phase 3.2R full pytest evidence (122 passed)
│   ├── phase_3_2r_demo_output.txt      # Saved Phase 3.2R preserved historical A-E demo output
│   ├── phase_3_2r_equivalence_output.txt # Saved Phase 3.2R P1 8-level & 810+ case equivalence check
│   ├── phase_3_2r_remediation_output.txt # Saved Phase 3.2R targeted F1-F4 verification output
│   ├── phase_3_2r_patch_test_output.txt # Saved Phase 3.2R Final Patch full pytest evidence (127 passed)
│   ├── phase_3_2r_patch_demo_output.txt # Saved Phase 3.2R Final Patch historical A-E demo output
│   ├── phase_3_2r_patch_equivalence_output.txt # Saved Phase 3.2R Final Patch P1 equivalence check
│   ├── phase_3_2r_patch_fallback_output.txt # Saved Phase 3.2R Final Patch unified 7-config & fallback output
│   ├── phase_3_2r_patch_verify_output.txt   # Saved Phase 3.2R Final Patch Blocker A/B verification output
│   ├── phase_3_3_test_output.txt            # Frozen Phase 3.3 full pytest evidence (178 passed)
│   ├── phase_3_3_correctness_output.txt     # Frozen Phase 3.3 correctness runner summary
│   ├── phase_3_3_correctness_results.json   # Frozen Phase 3.3 structured correctness verification JSON
│   ├── phase_3_4a_test_output.txt           # Saved Phase 3.4A full pytest evidence (184 passed)
│   ├── phase_3_4a_timing_verification_output.txt # Saved Phase 3.4A clean timing & direct-dispatch smoke summary
│   ├── phase_3_4a_correctness_regression_output.txt # Saved Phase 3.4A isolated Phase 3.3 correctness replay
│   ├── phase_3_4a_correctness_regression_results.json # Saved Phase 3.4A isolated Phase 3.3 correctness replay JSON
│   ├── phase_3_4a_smoke_measurements.json   # Saved Phase 3.4A smoke timing measurements (non-benchmarking)
│   ├── phase_3_4b_test_output.txt           # Saved Phase 3.4B full pytest evidence (189 passed)
│   ├── phase_3_4b_telemetry_verification.txt # Saved Phase 3.4B smoke benchmark & telemetry verification summary
│   ├── phase_3_4b_correctness_regression_output.txt # Saved Phase 3.4B isolated Phase 3.3 correctness replay
│   ├── phase_3_4b_correctness_regression_results.json # Saved Phase 3.4B isolated Phase 3.3 correctness JSON
│   ├── phase_3_4b_smoke\                    # Preserved Phase 3.4B smoke benchmark output
│   ├── phase_3_4r_test_output.txt           # Frozen Phase 3.4R pre-patch pytest evidence (202 passed)
│   ├── phase_3_4r_remediation_output.txt    # Frozen Phase 3.4R pre-patch F1-F7 live remediation check
│   ├── phase_3_4r_smoke_console.txt         # Frozen Phase 3.4R pre-patch smoke runner console transcript
│   ├── phase_3_4r_smoke\                    # Frozen Phase 3.4R pre-patch smoke benchmark artifacts
│   ├── phase_3_4r_patch_test_output.txt     # Fresh Phase 3.4R Final Patch full pytest evidence (207 passed)
│   ├── phase_3_4r_patch_verify_output.txt   # Fresh Phase 3.4R Final Patch F5-F7 live verifier output
│   ├── phase_3_4r_patch_remediation_output.txt # Fresh Phase 3.4R remediation verifier replay output
│   ├── phase_3_4r_patch_smoke_console.txt   # Preserved Phase 3.4R patch smoke runner console transcript
│   ├── phase_3_4r_patch_smoke\              # Preserved Phase 3.4R patch smoke CSV/JSON/journals/manifests
│   ├── phase_3_4r_release_test_output.txt   # Fresh Phase 3.4R final release correction pytest output (209 passed)
│   ├── phase_3_4r_release_verify_output.txt # Fresh Phase 3.4R final patch F5-F7 verifier output
│   ├── phase_3_4r_release_remediation_output.txt # Fresh Phase 3.4R remediation verifier replay output
│   ├── phase_3_4r_release_smoke_console.txt # Fresh Phase 3.4R final release smoke console transcript
│   └── phase_3_4r_release_smoke\            # Fresh Phase 3.4R final release smoke artifacts
├── scripts\
│   ├── check_environment.py            # Phase 2.1 connectivity & CRUD check
│   ├── demo_basic_scos.py              # Phase 2.2 sequential B1 demo
│   ├── demo_fusion_feasibility.py      # Phase 2.3 B1 vs fused pipeline demo
│   ├── demo_reordering_feasibility.py  # Phase 2.4 historical configs A-E comparison demo (preserved)
│   ├── demo_b2_ordered_bulk.py         # Phase 3.2A immutable plan & B2 ordered bulk demo
│   ├── verify_phase3_2b_equivalence.py # Phase 3.2B P1 representation & C4 structural equivalence harness
│   ├── demo_unified_orchestration_fallback.py # Phase 3.2C unified B1..P1 & pre-write C2 fallback demo
│   ├── verify_phase_3_2r_remediation.py # Phase 3.2R F1-F4 trust, fallback & immutability verifier
│   ├── verify_phase_3_2r_patch.py      # Phase 3.2R Final Patch Blocker A/B live verifier
│   ├── verify_phase_3_3_correctness.py # Phase 3.3 multi-config D01-D26, S01-S20 & N01-N12 runner
│   ├── verify_phase_3_4a_timing.py     # Phase 3.4A single-build timing & direct-dispatch smoke runner
│   ├── verify_phase_3_4r_remediation.py # Phase 3.4R F1-F7 + Minor A/B live verifier
│   ├── verify_phase_3_4r_patch.py      # Phase 3.4R Final Patch F5-F7 targeted live verifier
│   └── run_benchmarks.py               # Phase 3.4B/3.4R reproducible 7-config benchmark CLI entry point
├── src\
│   ├── __init__.py
│   ├── types.py                        # DataType enum, declared-type guards, V_adm & immutable _Frozen* snapshots
│   ├── occurrences.py                  # IndexedOccurrence(0..n-1) separating raw OperationSnapshot vs resolved execution data
│   ├── operations.py                   # Typed SCO dataclasses (Add, Delete, Rename, Cast)
│   ├── schema.py                       # LogicalSchema, LogicalSchemaValidator & unified scope/type helpers
│   ├── generator.py                    # Orion-style MongoDB update_many generation
│   ├── executor.py                     # Adapted Orion-style sequential baseline (B1)
│   ├── fusion_feasibility.py           # Phase 2.3 single-collection pipeline fusion
│   ├── grouping.py                     # Phase 2.4 stable collection grouping (G2 control)
│   ├── dependency.py                   # Footprint, dependency DAG builder & graph/graph-free verifiers
│   ├── policy_check.py                 # Phase 3.2R Final Patch graph-free independent C4/P1 policy & attempt context
│   ├── scheduler.py                    # Explicit-DAG P1, prefix-ready P1, C4 & attempt-bound revalidation boundary
│   ├── stage_consolidation.py          # Shared adjacent-stage consolidation (Audit A6 + immutable decision records)
│   ├── feasibility_configs.py          # Phase 2.4 orchestration for A-E with independent trusted verification
│   ├── execution_plans.py              # Phase 3.2A-3.4A unified B1..P1 plans, single-build timing, direct dispatch, preflight & C2 fallback
│   └── bson_equivalence.py             # Raw wire BSON decoder, recursive exact-BSON oracle & complete-state verifier
├── tests\
│   ├── test_environment.py             # Phase 2.1 MongoDB integration test
│   ├── test_operations_unit.py         # Unit tests for SCO models & type defaults
│   ├── test_validation_unit.py         # Unit tests for logical schema validation
│   ├── test_generator_unit.py          # Unit tests for MongoDB command generation
│   ├── test_mongodb_integration.py     # Phase 2.2 B1 MongoDB integration tests
│   ├── test_fusion_unit.py             # Phase 2.3 fusion unit tests
│   ├── test_fusion_integration.py      # Phase 2.3 B1 vs fused correctness matrix
│   ├── test_reordering_unit.py         # Phase 2.4 grouping/DAG/scheduler/merge unit tests
│   ├── test_reordering_integration.py  # Phase 2.4 live MongoDB tests (15 scenarios, A-E)
│   ├── test_phase3_1_foundation_unit.py        # Phase 3.1 G1-G4 regression & BSON oracle unit tests
│   ├── test_phase3_1_foundation_integration.py # Phase 3.1 G5 live MongoDB foundation tests
│   ├── test_phase3_1r_remediation_unit.py        # Phase 3.1R F1-F7 & Final Patch (1-4) unit regression tests
│   ├── test_phase3_1r_remediation_integration.py # Phase 3.1R F1-F7 & Final Patch live MongoDB/CommandListener tests
│   ├── test_phase3_2a_execution_plans_unit.py    # Phase 3.2A immutable plan integrity & B2 baseline unit tests
│   ├── test_phase3_2a_b2_integration.py          # Phase 3.2A live B2 ordered bulk, CommandListener & abort tests
│   ├── test_phase3_2b_algorithms_unit.py         # Phase 3.2B Audit A6, C4, prefix-ready P1 & equivalence unit tests
│   ├── test_phase3_2b_live_integration.py        # Phase 3.2B live C4/P1 BSON parity & zero-write safety tests
│   ├── test_phase3_2c_orchestration_unit.py      # Phase 3.2C unified B1..P1, C2 fallback & trust boundary unit tests
│   ├── test_phase3_2c_fallback_integration.py    # Phase 3.2C live unified parity, C2 fallback & post-write abort tests
│   ├── test_phase3_2r_remediation_unit.py        # Phase 3.2R F1-F4 admission, fallback provenance & immutability tests
│   ├── test_phase3_2r_remediation_integration.py # Phase 3.2R live F1-F4 trust-boundary, reuse & immutability tests
│   ├── test_phase3_2r_patch_unit.py              # Phase 3.2R Final Patch Blocker A & B unit regression tests
│   ├── test_phase3_2r_patch_integration.py       # Phase 3.2R Final Patch live Blocker A & B integration tests
│   ├── phase3_3_correctness_suite.py             # Phase 3.3 independent oracle, D01-D26, S01-S20 & N01-N12 suite
│   ├── test_phase3_3_correctness_unit.py         # Phase 3.3 matrix, oracle & graph-free planner unit tests
│   ├── test_phase3_3_correctness_integration.py  # Phase 3.3 live 7-config & boundary integration tests
│   ├── test_phase3_4a_timing_unit.py             # Phase 3.4A F1-F6 timing, zero-replanning & interval unit tests
│   ├── test_phase3_4a_timing_integration.py      # Phase 3.4A live MongoDB F2-F6 timing & isolation integration tests
│   ├── test_phase3_4b_infrastructure_unit.py     # Phase 3.4B F1-F4 workload generator, wire telemetry & ordering unit tests
│   ├── test_phase3_4b_infrastructure_integration.py # Phase 3.4B live MongoDB splitting, error telemetry & runner integration tests
│   ├── test_phase3_4r_remediation_unit.py        # Phase 3.4R F1-F7 & Minor B negative/positive unit regression tests
│   ├── test_phase3_4r_remediation_integration.py # Phase 3.4R live MongoDB F1-F7 & CLI remediation integration tests
│   ├── test_phase3_4r_final_patch_unit.py        # Phase 3.4R Final Patch F5-F7 offline contract tests
│   └── test_phase3_4r_final_patch_integration.py # Phase 3.4R Final Patch live MongoDB 8.0.38 F5-F7 integration tests
├── .gitignore
├── README.md
└── requirements.txt
```

---

## Supported SCOs and Data Types (Phase 2.2)

- **Operations (`src/operations.py`):** `AddAttrOp`, `DeleteFeatureOp` (single/multi), `RenameFeatureOp`, `CastAttrOp` (single/multi) on top-level fields of non-empty collections.
- **Verified `$convert` Target Types (`src/types.py`):** `Integer`/`Int`/`Number` (`16`), `Float`/`Double` (`1`), `Bool`/`Boolean` (`8`), `String` (`2`), `Identifier` (`7`).
- **Excluded from `$convert` / Deterministic Scope:** `Timestamp` (`17`, rejected by MongoDB `8.0.38` `$convert` with code `241`), implicit non-deterministic `ObjectId()`, `*` wildcards, structural variations, nested dot-paths, `_id` edits, and cross-collection operations.

---

## Phase 2.4 Architecture: Grouping, Dependency Analysis, Scheduling & Stage Consolidation

### 1. Stable Collection Grouping (`src/grouping.py` — G2 Control)
- Groups operations deterministically by target collection (`first_seen` order by default) while preserving exact intra-collection operation order and validating both original and grouped sequences against `LogicalSchemaValidator`.
- **Why Safe Here:** Under Phase 2.4 assumptions (disjoint collections, top-level fields only, no `*` wildcards, no cross-collection `Reference`/`Copy`/`Move`/`Morph` ops, no concurrent writes), cross-collection operations commute. **This does not apply to unrestricted Orion scripts.**

### 2. Operation Dependency Model (`src/dependency.py`)
- Computes per-SCO `OperationFootprint` (`read_set`, `write_set`, `created_fields`, `removed_fields`, `required_existing_fields`, `required_absent_fields`, pre/postconditions).
- Adds forward DAG edges `i -> j` (`i < j`, same collection) for **RAW** (`W(i) ∩ R(j)`), **WAR** (`R(i) ∩ W(j)`), **WAW** (`W(i) ∩ W(j)`), and logical schema transitions (`SCHEMA_CREATE_USE`, `SCHEMA_REMOVE_CREATE`, `SCHEMA_COLLISION`). Cycles are never resolved by dropping operations and raise `DependencyAnalysisError`.

### 3. Experimental Dependency-Aware Scheduler (`src/scheduler.py`)
- Uses deterministic Kahn topological sorting (`explicit-DAG P1`, plus Phase 3.2B graph-free `prefix-ready P1` and `C4` rolling-barrier greedy) prioritizing:
  1. **Collection locality** (staying on the active collection while ready operations exist),
  2. **Stage-family affinity** (`SET_ADD` for `ADD`/`CAST`, `UNSET` for `DELETE`, `RENAME` conservatively last among ready same-collection ops),
  3. **Smallest original index** tie-breaker.
- **Historical vs. Production Fallback Distinction:** In legacy Phase 2.4 compatibility mode (`schedule_operations(..., raise_on_revalidation_failure=False)`), post-schedule schema revalidation failure returns `ScheduleResult(..., fell_back_to_original=True)` targeting the **original sequence** solely for historical `feasibility_configs.py` tests. In **production execution (`src/execution_plans.py`)**, `schedule_operations(..., raise_on_revalidation_failure=True)`, `schedule_operations_prefix_ready`, and `schedule_c4_rolling_barrier` mint boundary-sealed tokens inside `_revalidate_reordered_candidate` (`_REVALIDATION_REJECTIONS`) and raise **`ReorderedScheduleSchemaRejectionError`**, triggering fresh **`C2` (`G2` stable-grouped) pre-write fallback reconstruction** with `_GenuineFallbackEvidence` metadata. Strict `P1(explicit_dag)` orchestration aborts immediately (`PlanIntegrityError`, `0` grouping calls) if `fell_back_to_original=True` is returned, and early `ReorderedScheduleSchemaRejectionError` raises outside `_revalidate_reordered_candidate` abort without fallback.

### 4. Safe Pipeline Stage Consolidation (`src/stage_consolidation.py`)
Shared identically across Configurations **D/`C3`**, **`C4`**, and **E/`P1`**:
- **Protected Boundary:** Two-stage `RENAME` translations (`$set` + `$unset`) are marked protected and treated conservatively (never merged with adjacent stages).
- **Mergeable `$unset` + `$unset`:** Merged into `{"$unset": u1 + u2}` only when field lists are disjoint.
- **Mergeable `$addFields` / `$set`:** Merged only when written sets are disjoint (`W1 ∩ W2 = ∅`) **and** the right stage does not read any field written by the left stage (`W1 ∩ R2 = ∅`, ignoring `"$literal"` payloads). Dependent sequences like `ADD age` → `CAST age` and `CAST v` → `CAST v` are explicitly refused.
- **Provenance Representation, Overlap Sorting & Immutability (`Audit A6` & `Phase 3.2R`):** `_StageAccumulator` eliminates quadratic dict/list copying and cumulative string concatenation during accepted merges by setting intermediate `ConsolidationDecision.left_kind = provenance_parts[-1]` (**latest contributor** in $O(1)$) and emitting full cumulative `"+".join(...)` strings once per output stage in `ConsolidatedPipeline.stage_provenances` (sorted conflict diagnostics `sorted(...)` in `O(|O_err| log |O_err|)` apply on refused overlapping pairs only). `TaggedStage`, `ConsolidationDecision`, and `ConsolidatedPipeline` block repeat `__init__` and mutation (`@_guard_frozen_dataclass_reinit`), and `build_fused_pipeline` copies `initial_schema` once per contiguous run ($O(r \cdot |\Sigma|)$ across $r$ runs).

### 5. Feasibility Configurations (`src/feasibility_configs.py`)
- **A (`B1_sequential`):** Sequential `update_many` per SCO.
- **B (`orig_order_fusion`):** Fuse contiguous same-collection runs without reordering.
- **C (`G2_grouping_fusion`):** Stable grouping followed by order-preserving fusion.
- **D (`G2_adjacent_consolidation`):** **C** + shared adjacent-stage consolidation.
- **E (`dag_reorder_consolidation`):** Dependency-aware topological reordering + fusion + shared stage consolidation.

---

## Key Feasibility Findings & Limitations (Phase 2.4)

- **Update-Operation Counts:** Under the restricted 4-SCO scope, **G2 (`C`) already achieves the minimum possible `update_many` count** ($1$ per target collection). Dependency-aware reordering (**E**) does **not** reduce `update_many` counts below **G2**.
- **Stage Consolidation:** Dependency-aware reordering (**E**) reduces aggregation pipeline stages beyond **G2 + adjacent consolidation (`D`)** specifically when independent `SET_ADD` (`ADD`/`CAST`) and `UNSET` (`DELETE`) operations are interleaved within the same collection (e.g., in `demo_reordering_feasibility.py`, `11` SCOs drop from `13` stages in **C** and `12` in **D** to **`9` stages in E**). When operations are already clustered by stage family or constrained by dependencies, **D** and **E** produce identical plans.
- **Verified Equivalence:** Across all 15 deterministic scenarios in `tests/test_reordering_integration.py`, Configurations **A–E** produced identical document IDs, counts, field sets, values, BSON `$type`s, and final `LogicalSchema`s (top-level BSON key ordering excluded; failure-behavior/transaction/concurrency equivalence not claimed).
- **Important Caveat:** Fewer pipeline stages do **not** guarantee fewer physical scans or faster MongoDB execution; server-side stage optimization and actual migration runtime must be evaluated empirically *(historical Phase 2.4 phrasing referenced "in Phase 2.5"; formal benchmarking is deferred to Phase 4 under the staged roadmap below)*.

### Historical Recommendation from Phase 2.4 *(Superseded)*

> **Historical Note (Preserved for Provenance — Superseded):** At the close of Phase 2.4, interim project notes suggested proceeding directly to *"Phase 2.5 benchmarking using a controlled 5-baseline comparison—B1 (sequential), B2 (Orion-style consecutive bulkWrite), G2 (C), G2+Adjacent (D), and DAG+Consolidation (E)..."*. **This interim Phase 2.4 recommendation is superseded** by [Document 08 v3.15](../research/Document%2008%20%E2%80%94%20Research%20Methodology%20Foundation.mdown), [Document 09 v1.1](../research/Document%2009%20%E2%80%94%20Experimental%20Design.mdown), and [Document 10 v1.17](../research/Document%2010%20%E2%80%94%20Algorithm%20Specification.md): Phase 2.5 delivered formal specification and audit; **Phase 3.1 + 3.1R** completed hardening and correctness remediation; **Phase 3.2A–3.2C & Phase 3.2R (+ Final Release Patch)** delivered immutable execution plans, `B2`, `C4`, `prefix-ready P1`, `Audit A6` incremental consolidation, unified 7-config orchestration, verified `C2` pre-write fallback, independent graph-free policy gating (`src/policy_check.py`), and `ContextVar`-scoped request/attempt rejection binding (independently release-approved via `C:\DBMS\audit32r-e934\release.py`); **Phase 3.3** completed comprehensive correctness verification across `B1..P1`; **Phase 3.4A** completed clean single-build timing, `preflight_read_time_ms` isolation, and direct non-replanning dispatch; **Phase 3.4B & Phase 3.4R (+ Final Release Patch)** delivered reproducible workload generation, 13-metric `CommandListener` wire telemetry, automated 7-configuration benchmark orchestration, and `F1–F7 + Minor A–C` remediation (**independently release-approved via `C:\DBMS\audit34release-815d`**, `209/209` tests passed); **Phase 4** completed pilot calibration (`Phase 4.1`), finalized [`Document 09 v1.1`](../research/Document%2009%20%E2%80%94%20Experimental%20Design.mdown) (`Phase 4.2`), and completed formal controlled experiments (`Phase 4.3`, `41/41` distinct bundles / `53` study slots, `C:\DBMS\audit43-99e6\REPORT.md`); and **Phase 5.1** completed reproducible offline statistical analysis, reporting-correction alignment, all `12` academic tables, and `13` IEEE PDF/SVG/PNG figures (`scripts/analyze_formal_results.py`, `analysis/final_results/final_analysis_report.md`), ready for **Phase 5.2** conference paper writing.

---

## Phase 3 Implementation Progress & Staged Roadmap *(Post-Phase 3.4A/3.4B Timing & Benchmark Infrastructure)*

### 1. Academic & Contribution Positioning ([Documents 06 & 07](../research/Document%2007%20%E2%80%94%20Research%20Gap%20and%20Novelty.mdown))
- **Literature Verification Status (`20 / 20` Shortlisted Candidates):** All 20 local candidate PDFs (`P01–P20`) have been inspected in full (`18` clear peer-reviewed primary articles; `2` pending supervisor eligibility confirmation [`P04` online Apr 2021 vs. issue 2022; `P15` peer-reviewed review article]; `P10` local `arXiv:2004.00481v2` preprint matched to IEEE ICDE 2022; `F01` verified bibliographically; `F02–F03` unverified placeholders; local *SEG2102* rubric PDFs absent).
- **Scoped Contribution Framing:** Established general techniques (dependency graphs, topological sorting, partial-order scheduling, `RAW`/`WAR`/`WAW` hazard checks, commutativity rules, schema composition, operation fusion, differential testing) are NOT claimed as inventions. Prior systems—notably `EvolveDB` (`P16`, automated relational DDL conflict/dependency ordering) and `Gallinucci et al.` (`P11`, coarse NoSQL migration lattices)—are accurately distinguished from our **domain-specific contribution**: coupling conservative MongoDB top-level SCO scheduling (`B1–P1`), `$set`/`$unset`/`$convert` aggregation update-pipeline fusion/consolidation, recursive exact-BSON equivalence, and unbiased overhead evaluation (`C4` vs. `P1`) on `MongoDB 8.0.38`.

### 2. Active Seven Database Execution Configurations (`B1–P1`) & `P1` Representation Study

Historical Phase 2.4 labels `A–E` remain preserved for existing scripts/results (`results/phase_2_4_*`). The active research comparison evaluates **strictly seven database execution configurations**:

| Active ID | Phase 2.4 Mapping | Implementation Status | Strategy & Scheduling Policy |
|---|---|---|---|
| **`B1`** | `A` (`A_B1_sequential`) | Implemented & hardened (`src/executor.py`, `src/execution_plans.py`) | Sequential per-SCO native modifiers (`$unset`, `$rename`) or 1-stage pipelines (`ADD`, `CAST`). Reference baseline. |
| **`B2`** | *New* | **Implemented (Phase 3.2A, `src/execution_plans.py`)** | Adapted Orion-style consecutive same-collection `bulk_write(..., ordered=True)` over native per-SCO entries (including singleton runs; `C1–P1` belong strictly to this prototype). |
| **`C1`** | `B` (`B_orig_order_fusion`) | Implemented & hardened | Order-preserving single-pipeline fusion per contiguous same-collection run (no grouping or stage consolidation). |
| **`C2`** | `C` (`C_G2_grouping_fusion`) | Implemented & hardened (`src/grouping.py`) | Stable `first_seen` collection grouping + per-collection original-order fused pipeline (no consolidation). Also the pre-write fallback target (`§14.2`). |
| **`C3`** | `D` (`D_G2_adjacent_consolidation`) | **Implemented (`src/stage_consolidation.py`; `Audit A6` resolved in Phase 3.2B)** | `C2` + shared `consolidate_pipeline_stages` engine on adjacent compatible stages (no SCO reordering). |
| **`C4`** | *New* | **Implemented & Unified (Phase 3.2B/3.2C, `src/scheduler.py`, `src/execution_plans.py`)** | Rolling-barrier greedy dependency-preserving scheduler + shared `consolidate_pipeline_stages` + verified pre-write `C2` fallback (`ReorderedScheduleSchemaRejectionError`; no explicit DAG). |
| **`P1`** | `E` (`E_dag_reorder_consolidation`) | **Implemented & Unified: `explicit-DAG P1` & graph-free `prefix-ready P1` (Phase 3.2B/3.2C, `src/scheduler.py`, `src/execution_plans.py`)** | Deterministic dependency-preserving priority scheduling (`collection locality -> stage-family affinity -> smallest orig_idx`) + shared stage consolidation + verified pre-write `C2` fallback. |

- **`Explicit-DAG P1` vs. `Prefix-Ready P1` Comparison Rule:** Both algorithms implement the **identical `P1` policy** (**no eighth DB config is added**). Phase 3.2B verified exact 8-level representation equivalence (`compare_p1_representations` / `assert_p1_representations_equivalent` across `800` seeded random scripts, `10` fixed/demo cases including `K1`/`K2`/`empty`, `3` aliasing cases, and all `24` blocked-middle permutations); production benchmarking evaluates their planning cost in planner-only experiments and executes the agreed database plan **only once**. The sparse per-field graph remains theoretical supporting analysis only.
- **No Premature Winner:** Structural planner audit samples (`800` random scripts: `632` ties, `122` `C4` fewer stages, `46` `P1` fewer stages—reproduced across both production `schedule_operations` and `schedule_operations_prefix_ready`) are generator-specific planner counts only; neither `P1` nor `C4` is required or assumed to win Phase 4 runtime evaluations.

### 3. Staged Phase 3–5 Hardening, Remediation & Deferral Ledger ([Documents 08 v3.15 & 10 v1.17](../research/Document%2010%20%E2%80%94%20Algorithm%20Specification.md))
1. **Completed in Phase 3.1 (Foundation Hardening) & Phase 3.1R (`F1–F7` Remediation):**
   - **`Audit A1` (`K6`) & `A2`:** `RenameFeatureOp` `read_set = frozenset({src, dst})` in `src/dependency.py` (`test_reordering_unit.py:51` aligned). Under the 4-SCO model (`R <= W = Touch`), `WAW` covers all overlapping same-collection pairs while explicit schema rules classify create/remove/collision hazards cleanly.
   - **`Audit A3` (`K10`), `F1` Provenance & `F2` Independent Verification:** Separated immutable typed original provenance (`OperationSnapshot`) from deterministically derived `resolved_default_value` (`to_execution_operation()`) across [occurrences.py](file:///C:/DBMS/mongodb-optimizer/src/occurrences.py), [schema.py](file:///C:/DBMS/mongodb-optimizer/src/schema.py), and [dependency.py](file:///C:/DBMS/mongodb-optimizer/src/dependency.py); replaced `_verify_acyclic` `pop(0)` with `deque.popleft()`; placed invariant verifiers outside scheduler fallback `try/except`; and hardened [feasibility_configs.py](file:///C:/DBMS/mongodb-optimizer/src/feasibility_configs.py) to retain authoritative `trusted_occurrences`/`trusted_graph` and rebuild/verify batches internally before DB writes. *Boundary note (Audit §13.C): legacy returned `PlannedConfiguration.batches` dicts remain mutable for Phase 2.4 compatibility, so Phase 3.2 MUST bind any reusable execution plan to immutable/verified payloads.*
   - **`F5` Snapshot Immutability & `F6` Unified Declared-Type Validation:** Added upfront `validate_declared_add_type`/`validate_cast_target_type` checks (`types.py`, `schema.py`, `occurrences.py`, `generator.py`, `fusion_feasibility.py`), non-coercing raw snapshots, immutable `_Frozen*` BSON wrapper holders (blocking repeat `__init__` re-initialization and `__delattr__` across `_Frozen*`, `FrozenBsonArray`, `FrozenBsonMap`, `OperationSnapshot`, and `IndexedOccurrence`) returning detached wrappers on access/thaw, tuple-copied metadata, intake re-canonicalization, and cycle/depth guards in `thaw_bson_value`, alongside `Audit A5` recursive $\mathcal{V}_{\text{adm}}$ (`type(v) is int` `Int32`, explicit-`None`-only `Timestamp`, ordered-`list` `SET`/`LIST`/`TUPLE`).
   - **Authoritative Raw-BSON Oracle (`F3`, `F4`, `F7` in [bson_equivalence.py](file:///C:/DBMS/mongodb-optimizer/src/bson_equivalence.py)):** Decodes `RawBSONDocument` bytes directly without lossy PyMongo `DBRef` or Undefined/Symbol coercion; validates and strips the 4-byte `<i` inner length prefix on `Binary` subtype `2`; handles the full signed 64-bit BSON UTC millisecond range (`datetime` + `bson.datetime_ms.DatetimeMS` using exact integer ms without floats, while keeping `ADD ATTR` $\mathcal{V}_{\text{adm}}$ unchanged); rejects duplicate keys and excluded wire tags (`0x06`, `0x0e`, etc.) upfront; enforces unified initial/final/schema/`target_collections` domains and full unprojected schemas in strict complete verification (`complete_migration_verified=False` whenever partial/scoped or mismatched); and treats absent `touched_fields_by_coll` entries strictly as empty sets `()`.
   - **Completed in Phase 3.2A (Immutable Reusable Execution Plans & `B2` Ordered Bulk Baseline in [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py)):**
     - Implemented immutable schema snapshots (`FrozenLogicalSchema`, `FrozenLogicalCollection`, `FrozenLogicalField` with detached `.initial_schema` / `.final_schema` accessors), canonical wire-BSON-backed `FrozenUpdateEntry` payloads (materializing fresh detached `dict` / `list` / `UpdateMany` objects while preserving `-0.0`, `Int32` vs `Int64`, embedded key order, arrays, `$` literals, native vs pipeline forms, and `upsert`), `ClientCallGroup`, `PlanAccounting`, `ReusableExecutionPlan`, `verify_execution_plan`, `execute_execution_plan`, and `ExecutionPlanExecutor`.
     - Implemented `MigrationConfig.B2` (`build_b2_execution_plan`, `execute_b2_migration`, `OrderedBulkExecutor`, `partition_contiguous_runs`): partitions validated original indexed occurrences into maximal contiguous same-collection runs (`ordered=True` per run, including singleton runs), emits `B1`-identical native modifiers (`$unset`, `$rename` with `0` aggregation stages) and 1-stage pipelines (`ADD`, `CAST`), enforces pre-dispatch full-sequence and non-empty collection checks (`0` migration writes on validation/tamper failure), aborts cleanly via `PlanExecutionError(rolled_back=False)` without retry or fallback after ordered bulk failure, and separates structural accounting counts.
    - **Completed in Phase 3.2B (Core Optimization Algorithms in `stage_consolidation.py`, `scheduler.py`, & `execution_plans.py`):**
      - **`Audit A6` Incremental Shared Stage Consolidation ([stage_consolidation.py](file:///C:/DBMS/mongodb-optimizer/src/stage_consolidation.py)):** Replaced $O(k^2)$ dict-copy, list-concat, and cumulative provenance-string concatenation with `_StageAccumulator` (mutable `written_fields`, one-pass `right_reads` scan over `right_mapping.values()`, in-place `content_map.update` / `unset_fields.extend` / `provenance_parts.append`, finalized once per emitted stage into `ConsolidatedPipeline.stage_provenances`, while keeping `ConsolidationDecision.left_kind` $O(1)$ via `provenance_parts[-1]`); differentially verified against the pre-refactor reference.
      - **Production `C4` Rolling-Barrier Greedy Scheduler (`schedule_c4_rolling_barrier` in [scheduler.py](file:///C:/DBMS/mongodb-optimizer/src/scheduler.py)):** Graph-free `deque`-based rolling-barrier flusher (`0` calls to `build_dependency_graph`), surfacing expected post-reorder validation rejections explicitly via `ReorderedScheduleSchemaRejectionError` without silent `C2` fallback yet.
      - **Production Graph-Free `prefix-ready P1` (`schedule_operations_prefix_ready` & `P1Representation` in [scheduler.py](file:///C:/DBMS/mongodb-optimizer/src/scheduler.py)):** Bucketed per-collection prefix scan (`0` DAG/sparse-graph calls) propagating `prefix_touched` across **all** earlier remaining occurrences (including blocked middle occurrences such as `CAST x; CAST (x,y); CAST y`) and applying identical `P1` priorities (`collection locality -> stage-family affinity -> smallest orig_idx`), plus `compare_p1_representations` / `assert_p1_representations_equivalent` (`P1RepresentationEquivalenceReport`) in [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py) and canonical order-independent `FrozenLogicalSchema` / `FrozenLogicalCollection` equality + DB identity check enforcement in `_assert_frozen_schemas_equal`.
    - **Completed in Phase 3.2C (Unified Seven-Config Orchestration & Verified Pre-Write `C2` Fallback in [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py) & [scheduler.py](file:///C:/DBMS/mongodb-optimizer/src/scheduler.py)):**
      - **Unified Public Interfaces, Plan Admission & Mandatory Independent Policy Gate (`F1` + `Blocker A`):** `ExecutionPlanExecutor`, `execute_migration`, `build_execution_plan`, `verify_execution_plan`, and `execute_execution_plan` cover `B1..P1` without an eighth config. Prior to schema-revalidation fallback authorization (`_revalidate_reordered_candidate`) AND prior to `_ACCEPTED_PLAN_RECORDS` admission, `verify_candidate_policy_independently` ([policy_check.py](file:///C:/DBMS/mongodb-optimizer/src/policy_check.py)) independently verifies exact index permutation, raw/resolved `OperationSnapshot` provenance, dependency order, and exact `C4`/`P1` policy (`0` extra DAGs; derives stage families directly from `operation_kind` rather than calling `scheduler._consolidation_family` and validates field touches against `trusted_occurrences`). Accepted plans remain reusable across repeated executions with `0` scheduler/DAG rebuilds (`_ACCEPTED_PLAN_RECORDS` exact `ref() is plan` identity). Diagnostic `verify_execution_plan(..., require_accepted=False)` never grants admission. (In Phase 3.2R, `PlanAccounting.planning_time_ms` started after initial schema freezing and stopped before `_derive_calls_and_accounting`; **Phase 3.4A** resolved `Audit A8` complete single-build timing cleanly via `measure_plan_build` / `PlannedBuildMeasurement` and non-replanning dispatch.)
      - **Request-Bound `PlanningAttemptContext` & Narrow Fallback Provenance (`F2`–`F3` + `Blocker B`):** Each `build_execution_plan` call opens a unique `ContextVar`-scoped `PlanningAttemptContext` binding `(attempt_id, requested_config, requested_scheduler_representation, initial_schema_signature, expected_final_schema_signature, trusted_occurrences)` with `finally` ContextVar restoration and `_purge_attempt_rejections` cleanup. Standalone scheduler calls outside `build_execution_plan` mint `0` production fallback tokens. Only authentic post-reorder revalidation `SchemaValidationError` catches inside `_revalidate_reordered_candidate` mint a one-shot `_AuthenticRevalidationRejection` bound to exact attempt, request, candidate, and `PolicyVerificationEvidence`, blocking cross-request transfers, cross-attempt transfers (even with identical inputs), standalone scheduler transfers, schema/config/representation substitutions, repeated consumptions, and early/legacy-flag fallbacks before `stable_group_by_collection` or writes. Both `execute_execution_plan` and diagnostic `verify_execution_plan` reject fabricated/copied fallback metadata while genuine fallback plans stay reusable without fault validators.
      - **Nested & Phase 3.2/3.4A Dataclass Immutability (`F4` & API Trust Boundary):** `@_guard_frozen_dataclass_reinit` protects `ConsolidationDecision`, `TaggedStage`, `ConsolidatedPipeline`, `ClientCallExecutionRecord`, `ExecutedPlanResult`, `P1RepresentationEquivalenceReport`, `PolicyVerificationEvidence`, `PlanningAttemptContext`, `PlannedBuildMeasurement`, and `MeasuredMigrationResult` against repeat `__init__`, mutation, and deletion, while `FrozenUpdateEntry.__post_init__` enforces exact `ConsolidationDecision` types (preserving `stage_provenances` and latest-contributor `left_kind`). Guarantees bind the ordinary public Python API (not adversarial CPython interpreter/bytecode/private-global tampering).
2. **Completed in Phase 3.3 (Comprehensive Correctness Verification across `B1..P1`):**
   - **Independent Expected-State Model ([phase3_3_correctness_suite.py](file:///C:/DBMS/mongodb-optimizer/tests/phase3_3_correctness_suite.py)):** Verified the unmodified Phase 3.2 production core (`src/*.py` SHA256-frozen at checkpoint) using first-principles expected-state interpretation (`compute_independent_expected_state`), without importing `src.scheduler`, `src.generator`, `src.fusion_feasibility`, `src.stage_consolidation`, or `src.execution_plans`, restricted cleanly to explicitly modeled MongoDB `8.0.38` `$addFields`/`$unset`/`$rename`/`$convert` conversions (`IndependentOracleUnsupportedError` raised rather than guessing outside modeled rules).
   - **Coverage & Results (`results/phase_3_3_correctness_results.json` & `results/phase_3_3_correctness_output.txt`):** Verified all `26` deterministic workloads (`D01–D26` covering all `16` `A1` items and all `12` `A2` MongoDB/BSON items) and `20` deterministic seeded workloads (`S01–S20`, seeds `3301–3320`) across all `7` active DB configs (`322 / 322` complete-state independent & `B1` differential passes; `0` differential-only; `46 / 46` exact `P1` 8-level equivalence passes with `0` DAG builds under `B1..C4` and `prefix-ready P1`), plus `49` negative/boundary checks (`33` expected invalid-input rejections with `0` MongoDB writes via `CommandListener` + `13` normal runtime/server-limit boundary checks + `3` explicitly marked `fault_injected` pre-write `C2` fallbacks = `49`; `0` unexpected failures). *(Re-verified cleanly after both Phase 3.4A and Phase 3.4B edits via isolated replays without modifying frozen `results/phase_3_3_*`.)*
3. **Completed in Phase 3.4A (`Audit A8` Clean Single-Build Timing & Direct Accepted-Plan Dispatch in [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py)):**
   - **Authoritative Single-Build Planning Timer (`measure_plan_build` / `PlannedBuildMeasurement`):** Measures `planning_time_ms` via `time.perf_counter_ns()` across input normalization, `FrozenLogicalSchema.from_logical_schema`, validation/snapshotting, scheduling/grouping (`1` DAG max on `P1(explicit_dag)`; `0` DAGs on `B1..C4` and `P1(prefix_ready)`), mandatory independent policy checks, any verified `C2` fallback reconstruction, command/pipeline/wire-BSON construction, `ReusableExecutionPlan` creation, internal `_verify_execution_plan_impl`, and `_register_accepted_plan` **without** mutating or copying the accepted plan.
   - **Direct Non-Replanning Accepted-Plan Execution (`_verify_accepted_plan_for_dispatch`, `execute_execution_plan`, `execute_accepted_plan_measured`, `run_measured_migration`):** Checks exact weakref identity, target DB identity, authentic fallback provenance, fixed acknowledged write concern (`w >= 1`; `w=0` disallowed), and optional raw `OperationSnapshot` correspondence with **zero** schema re-validation, default resolution, grouping, scheduling, DAGs, policy replay, fusion, consolidation, or wire command re-derivation (exposing no `skip_validation`; keeping `verify_execution_plan` offline diagnostic).
   - **Strict Phase Sequencing (`planning -> preflight -> execution`):** Separates single fresh per-run collection non-emptiness check (`preflight_read_time_ms`) from client-observed execution (`execution_time_ms`) and exact `end_to_end_time_ms = planning_time_ms + preflight_read_time_ms + execution_time_ms` (`None` on incomplete/failed phases).
4. **Completed in Phase 3.4B (Reproducible Workload Generation, 13-Metric Wire Telemetry & Seven-Configuration Benchmark Runner):**
   - **Reproducible Workload Generator ([workload_generator.py](file:///C:/DBMS/mongodb-optimizer/benchmarks/workload_generator.py)):** Supports all eight methodology workload families (`WorkloadFamily` A–H) plus structural controls (`K1_CONTROL`, `K2_CONTROL`), orthogonal `dataset_seed` vs `workload_seed`, explicit `doc_count_mode` (`"per_collection"` vs `"total"`, recording both counts), exact full conflict-DAG dependency density (`2e / (n(n-1))` outside timing), type-preserving raw `.bson` bundles decoded via `decode_raw_bson_document` (preserving `Int32`/`Int64`/`-0.0`/`Decimal128`/`Timestamp`/`ObjectId`/ordered maps), and transparent server-limit/boundary classification.
   - **Scoped 13-Metric Wire Telemetry & Offline Explain ([telemetry.py](file:///C:/DBMS/mongodb-optimizer/benchmarks/telemetry.py)):** Lightweight `ScopedMigrationTelemetryListener` captures wire `update` RPCs without storing command payloads and separates command `ok: 1` replies from write/writeConcern errors, `ordered=True` unattempted trailing entries (`wire_entries_ordered_unattempted`), and incomplete RPCs, alongside non-timed per-entry size-1 `explain("executionStats")` reports.
   - **Non-Breaking Partial Failure Telemetry (`src/execution_plans.py`):** Extended `MeasuredMigrationResult` and `_dispatch_accepted_plan_calls` to retain client API call counts, `WriteError`/`WriteConcernError` details, and known `partial_docs_matched`/`partial_docs_modified` on `PlanExecutionError` while keeping unavailable full-run `docs_matched`/`docs_modified` strictly `None`.
   - **Automated Seven-Config Runner ([runner.py](file:///C:/DBMS/mongodb-optimizer/benchmarks/runner.py) & [run_benchmarks.py](file:///C:/DBMS/mongodb-optimizer/scripts/run_benchmarks.py)):** Executes fresh `measure_plan_build` per repetition under balanced/seeded config ordering, verifies initial BSON dataset resets (`initial_reset_verified`), keeps warm-ups separate from measured runs, logs `P1(explicit_dag)` vs `P1(prefix_ready)` separately (`executing P1 DB plan once`), verifies post-run recursive BSON & `B1` parity outside timing, isolates boundary/fault-injected fallback logs, and exports CSV/JSON raw records. (`14` other `src/*.py` modules remain byte-for-byte identical to the Phase 3.3 checkpoint.)
5. **Completed in Phase 3.4R + Final Targeted Release Patch (*Independently Release-Approved via `C:\DBMS\audit34release-815d`*):**
   - **`F1` DB Ownership & Output Preservation (`runner.py`, `run_benchmarks.py`):** Snapshots **all** pre-existing collections + document digests (zero prefix exclusions), allocates strictly disjoint runner collection names (`created_colls`-strict drop assertions), preserves pre-existing sentinel collections matching `p34b_<exp_id>_*`, and refuses to overwrite non-empty output directories before DB access (both runner API and CLI default `--experiment-id` dirs).
   - **`F2` Differential Oracle Completeness & `B1` Reference Enforcement (`runner.py`):** Derives `touched_fields_by_coll` exclusively from original indexed SCO footprints (`set()` for `untouched_keep` and all untouched collections, never `initial | final` schema union) and prevents failed matched-repetition `B1` baselines from letting other configurations pass differential verification (`independent_and_b1_complete`, `differential_b1_only`, `independent_only`, `independent_only_b1_infeasible`, `independent_only_b1_limit_infeasible`, `pending_b1`, `independent_only_b1_failed`, `unverified`).
   - **`F3` Measured-Pair `P1` Equivalence Binding (`src/execution_plans.py`, `src/__init__.py`, `runner.py`):** Added `compare_measured_p1_plans` / `verify_measured_p1_plans_equivalent` (`MeasuredP1EquivalenceReport`) binding directly to the **exact two `PlannedBuildMeasurement` builds** whose planning timings are logged (verifying weakref acceptance, DB/schema/request provenance, indices, final schemas, pipelines, canonical commands, and non-DAG `PlanAccounting`), aborting mismatched `P1` runs pre-write (`failed_p1_equivalence`) without substituting rebuilt plans.
   - **`F4` Wire `writeConcernError` & Upsert Matched Semantics (`telemetry.py`, `runner.py`):** Handles singular wire `writeConcernError` alongside plural `writeConcernErrors` without double counting, and separates `wire_reply_docs_matched = max(0, n - len(upserted))` from `wire_reply_docs_upserted` (matching PyMongo `matched_count` on `upsert=True`).
   - **`F5` Entry-Commit Persistence-Boundary Feasibility & BSON Handling (`workload_generator.py`, `runner.py`, `src/bson_equivalence.py`):** Evaluates stored-document `16 MiB` (`maxBsonObjectSize = 16,777,216` bytes inclusive, failing only `> max_bson_size`) at **actual persistence commit boundaries** (`_evaluate_plan_persistence_boundaries` under `FEASIBILITY_POLICY_VERSION = "persistence_boundary_v1"`: per-entry endpoints across `client_calls`, separating `B1`/`B2` commit-per-SCO, `C1` commit-per-run, and `C2..P1` commit-per-fused-pipeline with `[min_sz, max_sz]` estimates), alongside per-config `16 MiB` single-update-spec (`B2` `48 MiB` OP_MSG bulk chunking) and `1,000`-stage checks. For `> 64`-document sampled collections, sampled estimates are never treated as proven conservative bounds: whenever a monotonic non-deleting addition envelope exceeds `max_bson_size`, `_evaluate_plan_persistence_boundaries` classifies the workload as `"uncertain"` (`"sampled_collection_size_uncertain"` -> `"uncertain_requires_execution"`), permitting live execution. Reconciles clean verified 7-config matched repetitions across `RawObservationRecord.matched_comparison_eligible`, `observations_journal.jsonl` (`observation_finalized`), CSV/JSON exports, and `summary_report.json` (`counts.measured_matched_eligible`), while preserving `feasibility_status` / `static_matched_comparison_eligible` / `manifest["static_feasibility"]` separately and never promoting failed, incomplete, unverified, or fallback runs; supports `>16 MiB` multi-doc `.bson` bundles; and materializes `memoryview` wire buffers in `decode_raw_bson_document`.
   - **`F6` Deep Workload Immutability & Type-Aware Bundle/Manifest Integrity (`workload_generator.py`):** Hardens `WorkloadSpec` and `WorkloadActualMetrics` with `@_guard_frozen_dataclass_reinit` (blocking repeat `__init__`, assignment, and deletion), returns detached `.spec` / `.copy_spec()`, canonical wire-BSON copies, and detached metric dicts from `GeneratedWorkload`, and enforces strict key-set, canonical `dependency_density_definition` / `feasibility_policy_version` label, derived denominator/DAG/count, `recorded_server_limits` drift (`allow_environment_drift=True` + `recompute_workload_feasibility_for_environment`), and recursive type-aware (`bool != int`, via `_strict_json_equal`) `.bson`/`.manifest.json` consistency checks (`verify_workload_bundle_consistency` rejects `False == 0` / `True == 1`).
   - **`F7` Unified Runner/CLI Classification & Exact Expected-Failure Correspondence (`runner.py`, `run_benchmarks.py`):** Establishes one shared source of truth (`classify_raw_observation`, `classify_boundary_observation`, `evaluate_experiment_verdict`) separating `config_feasibility`, `outcome_classification`, `unexpected_failure`, and `static_matched_comparison_eligible` on every raw/journal/CSV/JSON/summary record, ensuring neither `matched_comparison_eligible=False` nor `is_warmup=True` ever masks feasible/uncertain failures across `BenchmarkRunner.experiment_status` and CLI exit codes. Expected infeasibility classification requires exact correspondence (`_matches_expected_infeasible_failure`) across predicted category, actual `failure_phase`, exception type, and concrete MongoDB/PyMongo limit evidence (`DocumentTooLarge`/`BSONObj size`/`10334`/`17419`/`7749501`/`Pipeline length must be no longer than...`, tightening `_is_runtime_server_limit_error` against syntax errors such as `Unrecognized aggregation stage name`), so `PlanIntegrityError`, wrong-phase failures, and unrelated exceptions always remain `unexpected_failure=True`.
   - **`Minor A–C` Alignment:** Fixed weakref GC eviction sensitivity in [test_phase3_2r_patch_integration.py:232](file:///C:/DBMS/mongodb-optimizer/tests/test_phase3_2r_patch_integration.py#L232) (`Minor A`), added explicit `explain_scope="per_entry_initial_state_dry_run"` and multi-entry initial-state wording in [telemetry.py](file:///C:/DBMS/mongodb-optimizer/benchmarks/telemetry.py) and `Document 08` (`Minor B`), and aligned `Document 10 §10` repeated-dispatch vs offline diagnostic verification description with Phase 3.4A/3.4R (`Minor C`).
6. **Completed in Phase 4.1–5.1 / Next Phase 5.2:** **`Phase 4.1` pilot calibration (`Completed`)** (`17` workloads, `623/623` verified matched runs), **`Phase 4.2` [`Document 09 v1.1`](../research/Document%2009%20%E2%80%94%20Experimental%20Design.mdown) (`Completed`)**, **`Phase 4.3` formal controlled experiments (`Completed & Independently Verified`**, `C:\DBMS\audit43-99e6\REPORT.md`: `41/41` bundles / `53` study slots, `2,583` raw DB runs, `2,009/2,009` verified matched runs, `369/369` `P1` equivalences, `0` fallbacks, `0` failures), **`Phase 5.1` final statistical analysis, academic tables, & IEEE figures (`Completed`)** (`scripts/analyze_formal_results.py`, `scripts/plot_formal_figures.py`, `requirements-analysis.txt`, `analysis/final_results/final_analysis_report.md`, cross-checked against `C:\DBMS\audit43-99e6` with `max_numeric_delta = 0.000e+00`, preserving `results/phase_4_3_formal/formal_preliminary_analysis.json`), and next **Phase 5.2** conference paper writing & clean repository packaging (`GUI optional; no extra SCOs`).

---

## Known Deviations from Orion & Current Limitations

1. **Prototype vs. Original Orion:** Independent Python/PyMongo prototype (`uschema-*` repos untouched). Implemented **`B2`** (`Phase 3.2A`) approximates inspected `Orion2MongoDB.xtend` contiguous `bulkWrite` batching in Python/PyMongo; no `.orion`/`.athena` parser exists.
2. **Scope & Semantic Divergences:** `$literal` wrapping (`ADD ATTR`), conservative duplicate-`ADD` rejection, `Timestamp` (`17`) `$convert` rejection (`code 241`), explicit-`None`-only `Timestamp` `ADD` default rule, deterministic `Identifier` requirement, ordered-`list` `SET`/`LIST`/`TUPLE` policy, non-empty collection policy (`K3`), top-level BSON key order & non-atomic partial failure divergence (`K9`), and exclusion of nested paths/wildcards/variations.
3. **Implementation & Benchmark Status:** Phase 3.1, Phase 3.1R (`F1–F7` + final patch), **Phase 3.2A–3.2C / Phase 3.2R (+ Final Release Patch)** passed independent Codex release verification (`release.py`, `127` tests), **Phase 3.3** completed comprehensive 7-configuration correctness verification (`phase_3_3_verified_checkpoint.zip`), **Phase 3.4A** resolved clean single-build timing & non-replanning direct dispatch (`phase_3_4a_verified_checkpoint.zip`), **Phase 3.4B** completed reproducible workload generation, 13-metric wire telemetry, and automated 7-config orchestration, and **Phase 3.4R + Final Targeted Release Patch** (`F1–F7` + `Minor A–C`, with `src/execution_plans.py`, `src/__init__.py`, and `src/bson_equivalence.py` `memoryview` materialization updated; `13` other `src/*.py` modules unchanged from Phase 3.3) **passed final independent Codex release verification** (`C:\DBMS\audit34release-815d`, **`209/209` pytest tests passed in `248.31s`**, verdict: **`APPROVED FOR PHASE 4 PILOT EXPERIMENTS`**; `checkpoints/phase_3_approved_release_checkpoint.zip`). **Phase 4.1 pilot calibration** (`results/phase_4_1_pilots/`), **Phase 4.2 experimental design** ([`Document 09`](../research/Document%2009%20%E2%80%94%20Experimental%20Design.mdown) `v1.1`), **Phase 4.3 formal controlled experiments** (`C:\DBMS\audit43-99e6\REPORT.md`: `41/41` bundles, `2,009/2,009` verified matched runs, `0` failures), and **Phase 5.1 final statistical analysis, academic tables, & candidate IEEE figures** (`analysis/final_results/final_analysis_report.md`, `tables/`, `figures/`, `scripts/analyze_formal_results.py`, cross-check `max_numeric_delta = 0.000e+00`) are complete and ready for **Phase 5.2** IEEE conference paper writing.

---

## Benchmark Raw Output Artifacts & Data Dictionary (`Phase 3.4B / 3.4R`)

Each unique benchmark run writes clean artifacts into its target directory (e.g. `results/phase_3_4r_patch_smoke/`):

- `environment_metadata.json`: Python/PyMongo/MongoDB versions, OS/CPU/RAM, fixed `writeConcern`/`readPreference`, MongoDB `maxBsonObjectSize`/`maxMessageSizeBytes`/`maxWriteBatchSize`/`1000`-stage limits, SHA256 hashes of `src/*.py` & `benchmarks/*.py`, and full `BenchmarkRunConfig`.
- `workload_manifests.json` + `datasets/<wid>.bson` & `<wid>.manifest.json`: Raw type-preserving BSON workload artifacts verified via `verify_workload_bundle_consistency`, requested vs. actual parameters, actual op-family counts (`ADD`/`DELETE`/`RENAME`/`CAST`), missing/null proportions, canonical full conflict-DAG density (`2e / (n(n-1))`, `dependency_density_definition = "full_direct_conflict_dag_2e_over_n_n_minus_1"`), entry-commit `persistence_boundary_v1` feasibility metadata (`recorded_server_limits`, `static_feasibility` vs runtime `observed_feasibility`), `matched_comparison_eligible`, allocated `physical_collections`, and canonical `script_fingerprint` / `dataset_fingerprint` / `workload_fingerprint`.
- `raw_observations.csv` & `raw_observations.json` (+ incremental `observations_journal.jsonl`): Identical schema per `(workload_id, is_warmup, repetition_index, requested_config)` containing identity/seed/fingerprint columns, `feasibility_status`, `matched_comparison_eligible`, `execution_order_position`, `planning_time_ms` / `preflight_read_time_ms` / `execution_time_ms` / `end_to_end_time_ms` (`None` if unreached/failed), all structural plan counts (`logical_sco_count`, `planned_client_call_count`, `native_modifier_entry_count`, `pipeline_update_entry_count`, `aggregation_stage_count`, `planned_update_entry_count`), client & wire counts (`actual_client_api_call_count`, `actual_wire_update_entry_count`, `wire_update_command_attempts`, `wire_update_command_succeeded` [`ok: 1`], `wire_update_command_clean_write_success`, `wire_update_command_with_errors`, `wire_update_write_error_commands`, `wire_update_write_concern_error_commands`, `wire_update_write_error_count`, `wire_update_write_concern_error_count`, `wire_update_command_failed`, `wire_update_command_incomplete`, disjoint wire entry dispositions including `wire_entries_ordered_unattempted`, plus `wire_reply_docs_matched`/`_modified`/`_upserted`), `fallback_used` / `_reason` / `actual_emitted_occurrence_indices`, `docs_matched` / `docs_modified` vs separated `partial_docs_matched` / `partial_docs_modified`, `initial_reset_verified` / `correctness_verified` / `verification_method`, unified `config_feasibility` / `outcome_classification` / `unexpected_failure` columns, `write_concern_acknowledged`, and workload initial-state per-entry dry-run explain summaries (`explain_total_docs_examined`, `explain_n_would_modify`, `explain_execution_stages`).
- `p1_planner_observations.csv` & `p1_planner_observations.json` (+ incremental `p1_journal.jsonl`): Standalone independent planner-only build times and DAG metrics for `explicit_dag` vs `prefix_ready`, measured-pair equivalence check status (`representations_equivalent` via `compare_measured_p1_plans`), and executed DB representation (never summed into `P1`'s DB `end_to_end_time_ms`).
- `boundary_observations.csv` & `boundary_observations.json` (+ incremental `boundary_journal.jsonl`): Separated feasibility/negative/wire-error/fault-injected fallback records (`fault_injected=True` never folded into optimizer win statistics).
- `explain_diagnostics.json`: Linked offline per-entry size-1 initial-state dry-run `explain("executionStats")` records (`explain_scope="per_entry_initial_state_dry_run"`) collected outside primary timing (`explain_n_would_modify` and `explain_total_docs_examined` do not measure persisted modifications or multi-step scans).
- `summary_report.json`: Explicit `experiment_status` (`completed`, `completed_with_run_failures`, `aborted_with_error`), unified `verdict` + `reconciled_feasibility`, run counts (`warmup` vs `measured`, `warmup_unexpected_failures`, `measured_unexpected_failures`, `unexpected_failures`, `matched_eligible`, `partial_feasible`, `pending_b1_observations`, `failed_observations`, `p1` equivalences, `boundary_observations`), and post-run database cleanup verification (`pre_existing_collections_preserved`, `stray_runner_collections`).

---

## Reproduction Commands & Verified Test Results

From `C:\DBMS\mongodb-optimizer`:

```powershell
# Run complete test suite (unit + live MongoDB integration)
.\.venv\Scripts\python.exe -m pytest -v

# Run unit tests only (offline)
.\.venv\Scripts\python.exe -m pytest -v tests\test_operations_unit.py tests\test_validation_unit.py tests\test_generator_unit.py tests\test_fusion_unit.py tests\test_reordering_unit.py tests\test_phase3_1_foundation_unit.py tests\test_phase3_1r_remediation_unit.py tests\test_phase3_2a_execution_plans_unit.py tests\test_phase3_2b_algorithms_unit.py tests\test_phase3_2c_orchestration_unit.py tests\test_phase3_2r_remediation_unit.py tests\test_phase3_2r_patch_unit.py tests\test_phase3_3_correctness_unit.py tests\test_phase3_4a_timing_unit.py tests\test_phase3_4b_infrastructure_unit.py tests\test_phase3_4r_remediation_unit.py tests\test_phase3_4r_final_patch_unit.py

# Run live MongoDB integration tests only
.\.venv\Scripts\python.exe -m pytest -v tests\test_environment.py tests\test_mongodb_integration.py tests\test_fusion_integration.py tests\test_reordering_integration.py tests\test_phase3_1_foundation_integration.py tests\test_phase3_1r_remediation_integration.py tests\test_phase3_2a_b2_integration.py tests\test_phase3_2b_live_integration.py tests\test_phase3_2c_fallback_integration.py tests\test_phase3_2r_remediation_integration.py tests\test_phase3_2r_patch_integration.py tests\test_phase3_3_correctness_integration.py tests\test_phase3_4a_timing_integration.py tests\test_phase3_4b_infrastructure_integration.py tests\test_phase3_4r_remediation_integration.py tests\test_phase3_4r_final_patch_integration.py

# Run preserved historical Phase 2.4 feasibility demo (configs A through E)
.\.venv\Scripts\python.exe .\scripts\demo_reordering_feasibility.py

# Run Phase 3.2A immutable execution plan & B2 ordered bulk demo (configs B1, B2, C1, C2, C3, P1)
.\.venv\Scripts\python.exe .\scripts\demo_b2_ordered_bulk.py

# Run Phase 3.2B P1 representation & C4 structural equivalence verification
.\.venv\Scripts\python.exe .\scripts\verify_phase3_2b_equivalence.py

# Run Phase 3.2C unified 7-config orchestration & verified pre-write fallback demo
.\.venv\Scripts\python.exe .\scripts\demo_unified_orchestration_fallback.py

# Run Phase 3.2R F1-F4 trust-boundary, fallback provenance & immutability verification script
.\.venv\Scripts\python.exe .\scripts\verify_phase_3_2r_remediation.py

# Run Phase 3.2R Final Patch Blocker A & B live verification script
.\.venv\Scripts\python.exe .\scripts\verify_phase_3_2r_patch.py

# Run Phase 3.3 comprehensive correctness runner (D01-D26, S01-S20, N01-N12 across B1..P1)
.\.venv\Scripts\python.exe .\scripts\verify_phase_3_3_correctness.py

# Run Phase 3.4A clean single-build timing & direct accepted-plan smoke verifier
.\.venv\Scripts\python.exe .\scripts\verify_phase_3_4a_timing.py

# Run Phase 3.4R F1-F7 + Minor A/B live targeted remediation verifier
.\.venv\Scripts\python.exe .\scripts\verify_phase_3_4r_remediation.py

# Run Phase 3.4R Final Patch F5-F7 targeted live verifier
.\.venv\Scripts\python.exe .\scripts\verify_phase_3_4r_patch.py

# Run compact 3-workload x 7-config benchmark smoke experiment (writes to unique output dir)
.\.venv\Scripts\python.exe .\scripts\run_benchmarks.py --warmups 1 --repetitions 2
```

### Verified Test Results (Post-Phase 3.4R Minimal Final Release Correction)
- **Unit Tests (`97 passed`):** Phase 3.4R baseline (`93 passed`) plus `test_phase3_4r_final_patch_unit.py`: `4` (`F5` entry-commit `16,777,216`-byte inclusive boundary, `65`-doc sampling uncertainty classification `sampled_collection_size_uncertain`, `9 MB ADD/DELETE`, interleaved `C1` splits, `2 x 8.5 MB ADD/DELETE`, `1001 ADD` consolidation, cross-collection 17 MB scripts, oversized persisted docs, and variable-length `CAST` / intermediate memory uncertainty; `F6` `@_guard_frozen_dataclass_reinit` spec/metrics repeat-`__init__`/mutation rejection, canonical label/denominator/policy/key-set `.bson`/manifest rejection, strict `bool != int` manifest checks, `>16 MiB` BSON bundle round-trip, and environment drift recomputation; `F7` unified `classify_raw_observation`/`classify_boundary_observation`/`evaluate_experiment_verdict` parity with CLI validator, `PlanIntegrityError` / stage-syntax error non-excusal, and fallback non-promotion).
- **Integration Tests (`112 passed`):** Phase 3.4R baseline (`109 passed`) plus `test_phase3_4r_final_patch_integration.py`: `3` (live MongoDB `8.0.38` execution of `9 MB old + ADD 8.5 MB + DELETE old`, interleaved `C1` split, and `1001 ADD` consolidation; live `uncertain_requires_execution` reconciliation updating finalized raw observations, journal, CSV/JSON, and summary while preserving static fields; partial-feasible corrupted-`B2` and warm-up correctness failures; plus live `16,777,216`-byte exact-limit execution, fallback non-promotion, and `C2 PlanIntegrityError` unexpected-failure rejection on statically infeasible workloads).
- **Total (`Phase 3.4R Final Release`):** **`209 passed, 0 failed, 0 skipped`** against MongoDB `8.0.38` and PyMongo `4.20.2` (archived in `results/phase_3_4r_release_test_output.txt`, alongside `results/phase_3_4r_release_verify_output.txt`, `results/phase_3_4r_release_remediation_output.txt`, `results/phase_3_4r_release_smoke/`, and `results/phase_3_4r_release_smoke_console.txt`).
- **Frozen Historical Snapshots:** Phase 2.4 (`63`), Phase 3.1 (`76`), initial Phase 3.1R (`88`), final-patch Phase 3.1R (`93`), Phase 3.2A (`101`), Phase 3.2B (`107`), Phase 3.2C (`113`), initial Phase 3.2R (`122`), independent release-approved Phase 3.2R (`127`, `release.py`), Phase 3.3 (`178`, `phase_3_3_*`), Phase 3.4A (`184`, `phase_3_4a_*`), pre-remediation Phase 3.4B (`189`, `phase_3_4b_*`), pre-patch Phase 3.4R (`202`, `phase_3_4r_*`), and prior patch `phase_3_4r_patch_*` (`207`) outputs remain untouched in `results/`.

---

## Environment & Reproducibility Information (From Phase 2.1)

- **Connection URI:** `mongodb://127.0.0.1:27017` | **Research DB:** `sco_research_dev`
- **OS:** Microsoft Windows 11 Home Single Language `10.0.26300` (`64-bit`)
- **CPU:** AMD Ryzen 7 6800HS with Radeon Graphics (`8` cores / `16` logical) | **RAM:** `15.24 GB` | **Disk `C:`:** `188.84 GB` free
- **Python:** `3.13.2` | **PyMongo:** `4.20.2` | **pytest:** `9.2.0` | **MongoDB:** `8.0.38` | **mongosh:** `2.14.3` (`mongod`/`mongosh` not on `PATH`)

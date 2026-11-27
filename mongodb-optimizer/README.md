# MongoDB SCO Research Prototype (`mongodb-optimizer`)

Independent Python/PyMongo research prototype for **Dependency-Aware Reordering and Fusion of Schema Change Operations in MongoDB**, inspired by the Orion schema evolution engine (Hernández Chillón et al., IEEE TKDE 2024). This repository is separate from and does not modify the original Java/Xtend `uschema-main`, `uschema-engineering-main`, or `uschema-inference-main` repositories.

> **Current Status:** Phase 2.5 complete — formal algorithm, semantics, dependency, baseline (`B1`, `B2`), simple greedy scheduler (`C4`), full DAG scheduler (`P1`), stage consolidation, and counterexample specifications completed in [Document 10 — Algorithm Specification.md](../research/Document%2010%20%E2%80%94%20Algorithm%20Specification.md) (Draft — Pending Independent Technical Review). Phase 2.4 runtime source and the `63` passing tests remain unmodified; Phase 3 implementation (`B2`, `C4`, audited fixes, and formal benchmarks) is next.

---

## Directory Structure

```text
C:\DBMS\mongodb-optimizer\
├── .venv\                              # Dedicated Python virtual environment
├── benchmarks\                         # Future benchmark harnesses
├── datasets\                           # Future synthetic/test datasets
├── results\
│   ├── phase_2_4_test_output.txt       # Saved Phase 2.4 full pytest evidence
│   └── phase_2_4_demo_output.txt       # Saved Phase 2.4 demo evidence
├── scripts\
│   ├── check_environment.py            # Phase 2.1 connectivity & CRUD check
│   ├── demo_basic_scos.py              # Phase 2.2 sequential B1 demo
│   ├── demo_fusion_feasibility.py      # Phase 2.3 B1 vs fused pipeline demo
│   └── demo_reordering_feasibility.py  # Phase 2.4 configs A-E comparison demo
├── src\
│   ├── __init__.py
│   ├── types.py                        # DataType enum, BSON mappings, defaults
│   ├── operations.py                   # Typed SCO dataclasses (Add, Delete, Rename, Cast)
│   ├── schema.py                       # LogicalSchema & adapted LogicalSchemaValidator
│   ├── generator.py                    # Orion-style MongoDB update_many generation
│   ├── executor.py                     # Adapted Orion-style sequential baseline (B1)
│   ├── fusion_feasibility.py           # Phase 2.3 single-collection pipeline fusion
│   ├── grouping.py                     # Phase 2.4 stable collection grouping (G2 control)
│   ├── dependency.py                   # Phase 2.4 footprint & dependency DAG builder
│   ├── scheduler.py                    # Phase 2.4 deterministic topological scheduler
│   ├── stage_consolidation.py          # Phase 2.4 shared adjacent-stage consolidation
│   └── feasibility_configs.py          # Phase 2.4 orchestration for configs A through E
├── tests\
│   ├── test_environment.py             # Phase 2.1 MongoDB integration test
│   ├── test_operations_unit.py         # Unit tests for SCO models & type defaults
│   ├── test_validation_unit.py         # Unit tests for logical schema validation
│   ├── test_generator_unit.py          # Unit tests for MongoDB command generation
│   ├── test_mongodb_integration.py     # Phase 2.2 B1 MongoDB integration tests
│   ├── test_fusion_unit.py             # Phase 2.3 fusion unit tests
│   ├── test_fusion_integration.py      # Phase 2.3 B1 vs fused correctness matrix
│   ├── test_reordering_unit.py         # Phase 2.4 grouping/DAG/scheduler/merge unit tests
│   └── test_reordering_integration.py  # Phase 2.4 live MongoDB tests (15 scenarios, A-E)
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
- Uses deterministic Kahn topological sorting prioritizing:
  1. **Collection locality** (staying on the active collection while ready operations exist),
  2. **Stage-family affinity** (`SET_ADD` for `ADD`/`CAST`, `UNSET` for `DELETE`, `RENAME` conservatively last among ready same-collection ops),
  3. **Smallest original index** tie-breaker.
- Revalidates the reordered sequence against `LogicalSchemaValidator`, falling back cleanly to the original sequence if revalidation fails.

### 4. Safe Pipeline Stage Consolidation (`src/stage_consolidation.py`)
Shared identically between Configurations **D** and **E**:
- **Protected Boundary:** Two-stage `RENAME` translations (`$set` + `$unset`) are marked protected and treated conservatively (never merged with adjacent stages).
- **Mergeable `$unset` + `$unset`:** Merged into `{"$unset": u1 + u2}` only when field lists are disjoint.
- **Mergeable `$addFields` / `$set`:** Merged only when written sets are disjoint (`W1 ∩ W2 = ∅`) **and** the right stage does not read any field written by the left stage (`W1 ∩ R2 = ∅`, ignoring `"$literal"` payloads). Dependent sequences like `ADD age` → `CAST age` and `CAST v` → `CAST v` are explicitly refused.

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
- **Important Caveat:** Fewer pipeline stages do **not** guarantee fewer physical scans or faster MongoDB execution; server-side stage optimization and actual migration runtime must be evaluated empirically in Phase 2.5.

### Recommendation for Phase 2.5
Proceed to Phase 2.5 benchmarking using a controlled 5-baseline comparison—**B1** (sequential), **B2** (Orion-style consecutive `bulkWrite`), **G2 (C)**, **G2+Adjacent (D)**, and **DAG+Consolidation (E)**—with MongoDB `explain` command / profiler diagnostics and `CommandListener` telemetry to measure whether intra-collection stage consolidation (**E** vs. **D**) yields real runtime benefits over simpler stable grouping.

---

## Phase 2.5 — Formal Algorithm Specification

Phase 2.5 produced [Document 10 — Algorithm Specification.md](../research/Document%2010%20%E2%80%94%20Algorithm%20Specification.md) (*Draft — Pending Independent Technical Review*) without modifying production source files in `src/`, `tests/`, or `scripts/`:

- **State & 4-SCO Semantics:** Formalized logical schema vs. schemaless MongoDB document state (`missing` vs. `null`, `$literal`, fail-fast `$convert`), `RENAME` conservative `read_set = {src, dst}` audit (`A1`), and the full $4 \times 4$ intra-collection pair dependency matrix.
- **Baselines & Schedulers (`B1`–`P1`):** Specified adapted Orion ordered `bulk_write` baseline (**B2**), non-DAG simple greedy **Rolling-Barrier Batch Flusher (`C4`)** sharing `consolidate_pipeline_stages` identically with `C3`/`P1`, and exact configuration mapping (`A->B1`, `bulkWrite->B2`, `B->C1`, `C->C2`, `D->C3`, `simple->C4`, `E->P1`).
- **Audit, Counterexamples & MongoDB 8.0.38 Constraints:** Documented `A1–A7` and `K1–K9` (including `K1` where `C4` uses `4` stages vs. `5` in `P1`, `K2` where `P1` uses `5` stages vs. `6` in `C4`, shallow container checks in `resolve_add_default`, and MongoDB `8.0.38` `1,000`-stage pipeline rejection at `code 7749501` plus `explain("update")` non-visibility of internal stage lowering).

---

## Known Deviations from Orion & Current Limitations

1. **`$literal` Wrapping (`ADD ATTR`)**, **Conservative Duplicate-`ADD` Rejection**, **`Timestamp` (`17`) `$convert` Rejection**, **Deterministic `Identifier` Requirement**, and **Non-Empty Collection Policy** (from Phase 2.2/2.3).
2. **BSON Top-Level Key Ordering & Failure-Behavior Divergence** between multi-pass B1 and single-pipeline fused execution (from Phase 2.3).
3. No Orion `.orion`/`.athena` DSL parser, no `B2` `bulkWrite` executor yet, no nested paths/wildcards/variations, and no performance benchmarks yet.

---

## Reproduction Commands & Verified Test Results

From `C:\DBMS\mongodb-optimizer`:

```powershell
# Run complete test suite (unit + live MongoDB integration)
.\.venv\Scripts\python.exe -m pytest -v

# Run unit tests only (offline)
.\.venv\Scripts\python.exe -m pytest -v tests\test_operations_unit.py tests\test_validation_unit.py tests\test_generator_unit.py tests\test_fusion_unit.py tests\test_reordering_unit.py

# Run Phase 2.4 demo comparing configs A through E
.\.venv\Scripts\python.exe .\scripts\demo_reordering_feasibility.py
```

### Verified Test Results (Phase 2.4)
- **Unit Tests:** `33 passed` (`test_operations_unit.py`: 6, `test_validation_unit.py`: 10, `test_generator_unit.py`: 4, `test_fusion_unit.py`: 4, `test_reordering_unit.py`: 9)
- **Integration Tests:** `30 passed` (`test_environment.py`: 1, `test_mongodb_integration.py`: 10, `test_fusion_integration.py`: 14, `test_reordering_integration.py`: 5)
- **Total:** `63 passed, 0 failed, 0 skipped` against MongoDB `8.0.38` and PyMongo `4.20.2` (saved in `results/phase_2_4_test_output.txt` and `results/phase_2_4_demo_output.txt`).

---

## Environment & Reproducibility Information (From Phase 2.1)

- **Connection URI:** `mongodb://127.0.0.1:27017` | **Research DB:** `sco_research_dev`
- **OS:** Microsoft Windows 11 Home Single Language `10.0.26300` (`64-bit`)
- **CPU:** AMD Ryzen 7 6800HS with Radeon Graphics (`8` cores / `16` logical) | **RAM:** `15.24 GB` | **Disk `C:`:** `188.84 GB` free
- **Python:** `3.13.2` | **PyMongo:** `4.20.2` | **pytest:** `9.2.0` | **MongoDB:** `8.0.38` | **mongosh:** `2.14.3` (`mongod`/`mongosh` not on `PATH`)

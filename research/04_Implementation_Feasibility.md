# 04 — Dependency, Correctness, Implementation Feasibility & Baseline Design

**Scope Note:** All source code references apply to the **inspected repository snapshot** (`uschema-engineering-main`). This report defines the dependency/correctness model, implementation strategy, and five-configuration experimental methodology.

---

## 1. Dependency and Correctness Investigation

### 1.1 How Existing Orion Handles Key Dependency & Edge Cases
Based on `AthenaSchemaUpdater.xtend`, `AthenaSchemaUpdaterValidator.xtend`, and `Orion2MongoDB.xtend`:

| Scenario | Current Orion Behavior | Implications for Prototype |
|---|---|---|
| **`RENAME a TO b` → `CAST ATTR b TO T`** | Validated sequentially (`b` exists after `RENAME`). Emits `$rename` then `$set` with `$convert` on `$b`. | **True (RAW) dependency:** `CAST` must follow `RENAME` (or fusion must read `$a`, write `b`, and unset `a`). |
| **`ADD ATTR a` → `RENAME a TO b`** | Validated sequentially. Emits `$addFields: {a: def}` then `$rename: {a: b}`. | **True dependency:** Cannot reorder. Can be fused into setting `b` directly if intermediate `a` is not observed. |
| **`CAST ATTR a TO T` → `DELETE a`** | Emits `$convert` on `a` then `$unset` on `a`. | **Excluded optimization:** Redundant/dead-write elimination is excluded from the initial prototype because eliminating `CAST` alters error-abort behavior on invalid data. |
| **Different top-level fields in same collection** | Commutative in `AthenaSchemaUpdater`; grouped in `bulkWrite` if consecutive. | Safe to reorder and fuse when fields are disjoint top-level identifiers. |
| **Different collections** | Disjoint for `ADD ATTR`, `DELETE`, `RENAME`, `CAST ATTR` (when not using `*`). | Safe to reorder across collections to cluster same-collection SCOs together. |
| **Specific structural variations `E(v1)::f`** | `AthenaSchemaUpdater` updates `v1`, **but `Orion2MongoDB` always emits `filter: {}`**. | **Excluded from initial prototype** (handled conservatively by preserving order and refusing fusion). |
| **Overlapping document filters** | Not triggered in current `ADD`/`DELETE`/`RENAME`/`CAST` (all use `filter: {}`). | Conservative handling if filters are ever introduced. |
| **Missing fields & `null` values** | `RENAME` (`$rename`) skips missing fields; `DELETE` (`$unset`) is a no-op; `CAST` (`$convert` without `onNull`) turns missing fields into `null`. | **Fusion hazard:** Fused pipelines must preserve exact missing-vs-`null` behavior (e.g., `$ifNull` or conditional checks if needed, or refuse fusion when unsafe). |
| **Invalid data type conversions** | `$convert` has no `onError`, so MongoDB aborts the `updateMany` / `bulkWrite` on unconvertible values. | **Failure-semantics consideration:** Must be treated separately from final-state equivalence. |
| **Nested field paths (`aggr.attr`)** | `ADD ATTR E::a.b` shifts to `AggrEntity::b` in schema, while MongoDB uses `"a.b"`. | **Excluded from initial prototype** (initial scope restricted to top-level fields). |
| **Transactions & failure atomicity** | `MongoDBTransactionModule` wraps `EvolBlock`s in `startTransaction()` / `commitTransaction()` only if `-t` is passed and no `SchemaTypeOp`, `Morph`, or `*` is present. | Treated as a separate execution-semantic dimension. |

### 1.2 Final-State Equivalence vs. Full Execution-Semantic Equivalence
It is critical to distinguish **final-state equivalence** from **full execution-semantic equivalence**:
- **Final-State Equivalence (Verified by Initial Prototype):** Given a valid initial database and valid migration script without runtime conversion errors, the optimized plan produces:
  1. Identical final document contents across all collections.
  2. Exact matching BSON data types (`$type`).
  3. Identical document counts per collection.
  4. Identical final logical schema (`AthenaSchema`).
  5. Preserved required dependency ordering and **valid intermediate logical schemas** at every step (verified via `AthenaSchemaUpdaterValidator` semantics).
- **Full Execution-Semantic Equivalence (Not Claimed Without Evidence):** Reordering or fusing operations can alter *when* or *whether* a runtime conversion error aborts execution, how partial failures behave without transactions, or transient intermediate states visible to concurrent readers. Therefore, transaction handling, partial failures, and invalid conversions are documented separately, and full execution-semantic equivalence is not claimed.

---

## 2. Implementation Strategy Comparison & Selection

| Criterion | Strategy A: Direct Orion Extension (Xtend/Eclipse) | Strategy B: External Optimizer + Original Orion | Strategy C: Python + PyMongo Prototype (Adapted Baseline) |
|---|---|---|---|
| **Technical Complexity** | **High.** Requires Eclipse Modeling Tools, Tycho 1.7.0, Xtext 2.25.0, MWE2, and multi-repo OSGi build (`mvn` not installed on PATH). | **Medium.** Rewrites `.orion` scripts for P1, but **P2/P3 (fusion)** cannot be expressed in `.orion` syntax without modifying Orion's M2T generator. | **Low–Medium.** Self-contained Python 3.13 + `pymongo`; no Eclipse/Tycho build needed. |
| **Source Modifications** | Modifies `Orion2MongoDB.xtend` directly. | Zero modification for P1; P2/P3 still requires modifying Orion or post-processing JS. | Zero modification to original repositories. |
| **Baseline Semantic Fidelity** | **Exact** (runs original Orion engine). | **Exact** for B1/B2/P1; custom for P2/P3. | **Adapted Orion-Style Baseline:** Must faithfully preserve `Orion2MongoDB.xtend` rules (`upsert: true`, BSON type codes, default values, `filter: {}`, `bulkWrite` boundaries, `CAST` `$convert` without `onError`). |
| **Experimental Instrumentation** | Low (external `mongosh` scripts; hard to attach `CommandListener` or automate per-op telemetry). | Medium. | **Very High** (`CommandListener`, `explain` command, profiler control, automated BSON/document equivalence assertions). |
| **Solo Undergraduate Suitability** | Challenging due to OSGi/Tycho build fragility and missing `running_examples` assets. | Awkward for fusion (P2/P3). | **Excellent**, provided baseline fidelity is cross-checked against Orion's generated `.js` files in `models/mongodb/gen/`. |

### Potential Integration Points in Original Orion
1. **Pre-Batching (`Orion2MongoDB.xtend` lines 114, 134):** Insert a dependency analyzer + DAG topological reorderer before `generateOperations(List<BasicOperation>)`.
2. **Batch Emission (`Orion2MongoDB.xtend` lines 242–252):** Replace the `FOR op : ops` loop inside `generateBatchOps` with a fusion pass emitting a single `updateMany` aggregation pipeline.

### Recommended Approach
**Recommended:** **Python + PyMongo Research Prototype** anchored to `Orion2MongoDB.xtend`, `TypeConverter.xtend`, `OrionUtils.xtend`, and the reference `.js` outputs in `es.um.uschema.xtext.orion/models/mongodb/gen/`.
- Unless the original Java/Xtext engine is successfully built and executed, the baseline in all experiments must be explicitly labeled as an **adapted Orion-style baseline**.
- **Baseline Fidelity Checklist:** The adapted baseline must preserve:
  1. `ADD ATTR` `upsert: true` behavior.
  2. Exact Orion default values and BSON types (`NumberInt(0)`, `0.0`, `false`, `""`, `[]`, `{}`, `null`).
  3. Missing and `null` field handling (`$rename` skip, `$unset` no-op, `$convert` materializing `null`).
  4. `CAST` conversion error behavior (no `onError`/`onNull`).
  5. Consecutive same-collection `bulkWrite` grouping boundaries.
  6. Original operation ordering for B1, B2, and P2.

---

## 3. Experimental Methodology & Five-Configuration Design

### 3.1 Five Experimental Configurations (Isolating Reordering vs. Fusion)
All configurations will use the **same PyMongo execution primitives and fusion rules** wherever applicable:

| ID | Configuration | Description | Contribution Isolated |
|---|---|---|---|
| **B1** | Sequential (No Grouping) | Executes each SCO as an individual `update_many()` call in original script order. | Unoptimized baseline. |
| **B2** | Orion-Style Consecutive `bulkWrite` | Groups *consecutive* same-collection SCOs into `bulk_write([UpdateMany, ...])` in original order. | Network batching without reordering or fusion. |
| **P1** | Reordering + `bulkWrite` (No Fusion) | Builds dependency DAG, topologically reorders to cluster same-collection SCOs, then applies `bulk_write`. | **Isolates reordering benefit alone** (fewer batches/requests, same $k$ `UpdateMany` ops). |
| **P2** | Fusion Without Reordering | Fuses *consecutive* compatible same-collection SCOs in the **original** script order into single `update_many` pipelines. | **Isolates fusion benefit alone** (without DAG reordering). |
| **P3** | Reordering + Fusion | Applies dependency-aware DAG reordering followed by compatible operation fusion. | **Combined effect** of reordering + fusion. |

Comparing **B2 vs. P1** isolates reordering; **B2 vs. P2** and **P1 vs. P3** isolate fusion; **B1 vs. P3** measures total end-to-end improvement.

### 3.2 Measurement Methodology & MongoDB Diagnostics
Per official MongoDB documentation, `db.collection.updateMany()` is **not** directly compatible with `db.collection.explain()`. Therefore, the prototype will separate **diagnostic runs** from **timed migration runs**:

1. **Diagnostic Execution Statistics (Separate Run, Not Timed):**
   - **Lower-level `explain` command:** Execute `db.command("explain", {"update": coll, "updates": [{"q": {}, "u": update_doc, "multi": True}]}, verbosity="executionStats")` for representative/individual update operations to inspect `COLLSCAN` vs. `IXSCAN` and `totalDocsExamined`.
   - **MongoDB Database Profiler:** Enable `db.set_profiling_level(2)` during a dedicated diagnostic run and query `system.profile` (`op: "update"`) to record `planSummary`, `docsExamined`, `nMatched`, `nModified`, and server-side `millis`. Disable (`level=0`) before timed runs.
2. **Actual Migration Runtime & Wire Telemetry (Timed Benchmark Runs):**
   - **PyMongo Command Monitoring:** Register a `pymongo.monitoring.CommandListener` (`started`, `succeeded`, `failed`) to count actual database commands, network requests, and per-command `duration_micros` without profiler overhead.
   - **Recorded Metrics:** Driver API calls, database commands/network requests, individual update operations, collection scans (`COLLSCAN` count from diagnostic run), documents examined (`docsExamined` from diagnostic run), planning overhead (ms), and end-to-end migration execution time (ms).
   - **Environment Disclosure:** Record exact MongoDB server version, PyMongo version, storage engine (WiredTiger), hardware specs, and cache state (warm vs. cold) in every experiment.

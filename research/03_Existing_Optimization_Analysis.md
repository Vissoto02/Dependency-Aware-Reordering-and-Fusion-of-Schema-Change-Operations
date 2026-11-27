# 03 — Existing Optimization Analysis (Highest Priority)

**Scope Note:** All findings below apply strictly to the **inspected repository snapshot** (`uschema-engineering-main`). Where an optimization feature was not observed, it is classified as **Not found in the inspected source code** rather than claiming absolute non-existence in other branches or unreleased versions.

---

## 1. Classification of Optimization Features

| Feature | Classification | Source Code Evidence |
|---|---|---|
| **Sequential SCO processing** | **Implemented** | `Orion2MongoDB.xtend` lines 172–201; `AthenaSchemaUpdater.xtend`; `Orion2Neo4j.xtend` lines 144–152; `Orion2Cassandra.xtend` lines 149–158. |
| **Consecutive operation grouping** | **Implemented** (MongoDB) / **Not found** (Neo4j, Cassandra) | `Orion2MongoDB.xtend` lines 173–206 (`opBatch` loop). Paper Section V-B notes stacking is "possible" in Neo4j via `MATCH`, but no batching loop was found in `Orion2Neo4j.xtend`. |
| **MongoDB `bulkWrite` generation** | **Implemented** | `Orion2MongoDB.xtend` lines 243–251, 265–279 (`generateBatchBegin` emits `.bulkWrite([`, `generateBatchEnd` emits `])`). |
| **Grouping operations targeting the same collection** | **Implemented** (consecutive only) | `OrionUtils.haveSameSelector(opBatch.head, nextOp)` (`OrionUtils.xtend` lines 29–35, 64–67). |
| **Grouping non-consecutive operations** | **Not found** | `Orion2MongoDB.xtend` lines 188–200 flushes `opBatch` immediately upon encountering a different selector or an independent operation. |
| **Dependency analysis between SCOs** | **Not found** | No dependency analysis classes or methods were found in `es.um.uschema.xtext.orion`. Paper Section IX explicitly lists this as future work. |
| **Automatic operation reordering** | **Not found** | `generateOperations` iterates strictly in script order (`operations.iterator`, `Orion2MongoDB.xtend` line 172). |
| **Operation fusion into a single update command** | **Not found** | `generateBatchOps` loops `FOR op : ops` (line 244) and emits one `{updateMany: ...}` entry per SCO inside `bulkWrite([...])`. |
| **Operation fusion into an aggregation update pipeline** | **Not found** | Individual SCOs like `AttributeCastOp` (line 513) and `EntityAdaptOp` (line 343) use `[{$set: ...}]` or `[{$unset: ...}, {$addFields: ...}]` internally, but no fusion across multiple SCOs was found. |
| **Redundant operation elimination** | **Not found** | Every SCO in `ops` generates its own MongoDB command in `generateBatchOps`. |
| **Dependency graphs** | **Not found** | No graph data structures or builders were found in `es.um.uschema.xtext.orion`. |
| **Topological sorting** | **Not found** | No topological sort implementation was found in `es.um.uschema.xtext.orion`. |

---

## 2. Exact Mechanics of `bulkWrite` Grouping in `Orion2MongoDB.xtend`

### 2.1 Where Grouping Occurs
Grouping is implemented in `Orion2MongoDB.generateOperations(List<BasicOperation> operations)` (`Orion2MongoDB.xtend`, lines 169–208).

### 2.2 How Compatibility Is Determined
For each `nextOp` in `operations`:
1. **`isIndependent(nextOp)`** (`Orion2MongoDB.xtend`, lines 210–222) returns `true` for:
   - `ReferenceMorphOp`
   - `AggregateMorphOp`
   - `ReferenceAddOp`
   - `FeatureCopyOp`
   - `FeatureMoveOp`
   All other operations return `false`.
2. **`OrionUtils.haveSameSelector(opBatch.head, nextOp)`** (`OrionUtils.xtend`, lines 29–35, 64–67):
   - Returns `false` if either `op1` or `op2` is a `SchemaTypeOp` (`EntityOp` or `RelationshipOp`).
   - Otherwise compares `selectorToString(getSelector(op1))` with `selectorToString(getSelector(op2))`, where `selectorToString` returns `'*'` if `selector.forAll` is `true`, or `selector.ref` (the entity/collection name) otherwise.
   - **Important nuance:** `selectorToString` ignores `variations`, so `EntityA(1)::x` and `EntityA(2)::y` are treated as having the same selector (`"EntityA"`).

### 2.3 What Causes an Existing Batch to Be Flushed
An accumulated `opBatch` is flushed (via `generateBatchOps(opBatch)` followed by `opBatch.clear()`) when:
1. `isIndependent(nextOp)` is `true` (lines 178–186) — `opBatch` is flushed, and `nextOp` is emitted standalone.
2. `!opBatch.empty` and `OrionUtils.haveSameSelector(opBatch.head, nextOp)` is `false` (lines 191–200) — e.g., `nextOp` targets a different collection, switches between `*` and a named collection, or is a `SchemaTypeOp`.
3. End of the operation list / `EvolBlock` is reached (lines 204–205).

If `opBatch.size == 1` when flushed (line 235), **no `bulkWrite` wrapper is generated**; a single standalone statement (e.g., `db.Coll.updateMany(...)`) is emitted instead (lines 235–241). Only when `ops.size >= 2` is `.bulkWrite([...])` generated (lines 242–252).

### 2.4 Order Preservation & Validation Timing
- **Order Preservation:** Operation order is **strictly preserved**. Operations are appended to `opBatch` in script order and emitted in script order.
- **Validation Timing:** Schema validation occurs **per-operation during code generation** (inside `generateBatchOps` at lines 236, 240, 245, 248):
  1. `MongoDBValidator.checkBasicOperation(schemaUpdater.schema, op)` runs.
  2. `generateBasicOp(op, inBulk)` reads `schemaUpdater.schema` (used by `EntityDelVarOp`, `EntityAdaptOp`, `EntityUnionOp`, `ReferenceMorphOp`, `AggregateMorphOp`).
  3. `schemaUpdater.processOperation(op)` runs `AthenaSchemaUpdaterValidator` and mutates `schemaUpdater.schema` before the next operation in the batch is processed.

### 2.5 Comparison Between the 2024 Paper and Inspected Source Code
- **Matches Paper:** Section V-B (p. 2781, Fig. 8) describes stacking consecutive operations on the same entity type into a single `bulkWrite` in MongoDB, while excluding complex operations like `MORPH`. This matches `Orion2MongoDB.xtend` lines 169–222.
- **Observed Differences in the Inspected Snapshot:**
  - **Transactions:** Paper Section V-B (p. 2781) states generated code *"is enclosed in a transaction to achieve atomicity"*, whereas in `Orion2MongoDBConfig.xtend` / `DefaultConfig` transactions are optional (`-t` flag) and `MongoDBTransactionModule.isTransactional` (lines 46–73) returns `false` for `SchemaTypeOp`, `ReferenceMorphOp`, `AggregateMorphOp`, and `*` (`forAll == true`).
  - **Variation Filters:** Paper Section V-B states documents are selected based on the variation specified in the SCO, whereas `Orion2MongoDB.xtend` emits `filter: {}` for `ADD ATTR`, `DELETE`, `RENAME`, and `CAST ATTR` even when variations are specified.
  - **String Default Values:** `generateDefValue` (`Orion2MongoDB.xtend` line 593) returns `new String(defValue)` without adding extra quotes, relying on the parsed `EString` token representation.
  - **Schema Updater Model:** Paper Fig. 7 depicts `USchema`; `AthenaSchemaUpdater` operates directly on normalized `AthenaSchema`.
  - **Neo4j Stacking:** Paper Section V-B notes stacking is possible in Neo4j, whereas `Orion2Neo4j.xtend` processes operations sequentially without batching.

---

## 3. Distinguishing `bulkWrite` Batching from Operation Fusion

To avoid conflating driver-level batching with server-side execution, the research must separate six distinct layers:

1. **Driver API Calls:** Calls made by the client application (e.g., `coll.update_many(...)` vs. `coll.bulk_write([...])`).
2. **Database Commands & Network Requests:** Wire-protocol `update` commands sent over the network between driver and `mongod`.
3. **Individual Update Operations:** The number of entries inside `updates: [...]` of a MongoDB `update` command (e.g., $k$ `UpdateMany` models in one `bulkWrite` = 1 `bulkWrite` API call, but $k$ individual update operations).
4. **Collection Scans (`COLLSCAN`):** Storage/query-engine passes over the collection's documents.
5. **Documents Examined (`docsExamined`):** Total document inspections reported by MongoDB diagnostics.
6. **Migration Execution Time:** End-to-end wall-clock runtime.

### Working Hypotheses (To Be Validated Experimentally)
- **Observation from Code:** In `MongoDBScriptFeature_Ops.js` (lines 9–24), 1 `DELETE` and 5 `RENAME` operations on `EntityToRemove` are grouped into one `bulkWrite([...])` containing **6 separate `updateMany` entries**.
- **Hypothesis H1 (`bulkWrite` vs. Sequential):** Consecutive `bulkWrite` batching reduces **driver API calls and network round-trips**, but because it still submits $k$ separate `updateMany` operations, it is **hypothesized** to still trigger $k$ collection scans (`COLLSCAN`) and $k \times N$ document examinations on a collection of $N$ documents.
- **Hypothesis H2 (Operation Fusion):** Fusing $k$ compatible operations into a **single `updateMany` aggregation pipeline** (`[{$set: ...}, {$unset: ...}]`) reduces both network round-trips and individual update operations to 1, and is **hypothesized** to execute in a single collection scan (`1 × COLLSCAN`, $1 \times N$ `docsExamined`), yielding lower execution time for large collections.

*Note: Neither H1 nor H2 is assumed as a guaranteed fact prior to empirical measurement; both must be validated using MongoDB execution diagnostics and timed benchmarks.*

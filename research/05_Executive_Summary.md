# 05 — Executive Summary

**Scope Note:** All findings reflect the **inspected repository snapshot** (`uschema-engineering-main`) downloaded as a ZIP archive (Git commit history and license files were not present in the snapshot).

---

## 1. How does the original Orion engine work?
Orion is a Model-Driven Engineering (MDE) tool built with **Xtext** and **Xtend** on top of **U-Schema** (`uschema-main`) and **Athena**:
1. It parses a `.orion` migration script and an optional `.athena` initial schema.
2. It steps through Schema Change Operations (SCOs) **sequentially in script order**.
3. For each SCO, it validates preconditions against the current `AthenaSchema` (`AthenaSchemaUpdaterValidator`), updates the in-memory schema (`AthenaSchemaUpdater`), and generates native database commands (`Orion2MongoDB`, `Orion2Cassandra`, `Orion2Neo4j`).
4. For MongoDB, it outputs a JavaScript (`.js`) migration script and the evolved `.athena` schema.

---

## 2. What optimization does it already support?
In `Orion2MongoDB.xtend` (lines 169–208), Orion supports **consecutive same-collection `bulkWrite` batching**:
- Consecutive operations targeting the same collection (excluding `ReferenceMorphOp`, `AggregateMorphOp`, `ReferenceAddOp`, `FeatureCopyOp`, `FeatureMoveOp`, and `SchemaTypeOp`) are grouped into a single `db.Collection.bulkWrite([...])` call.
- **Key distinction:** `bulkWrite` reduces driver API calls and network round-trips, but still emits **one separate `updateMany` per SCO** inside the batch. It is **hypothesized** (to be verified via MongoDB diagnostics) that this still triggers one collection scan (`COLLSCAN`) per `updateMany`.

---

## 3. What optimization features were not found in the inspected code?
In the inspected `es.um.uschema.xtext.orion` source code, the following features were **not found**:
- Dependency analysis, dependency graphs, or topological sorting.
- Automatic reordering of non-consecutive operations.
- Operation fusion (merging multiple SCOs into a single `updateMany` or aggregation update pipeline).
- Redundant/dead operation elimination.

---

## 4. Does the current repository already implement our proposed research idea?
**No evidence of the proposed extension was found in the inspected snapshot.** Orion currently implements only naive consecutive `bulkWrite` batching (as described in Section V-B of the 2024 TKDE paper). Section IX (*Conclusions and Future Work*, p. 2788) explicitly identifies dependency analysis, reordering, and stacking/fusing related SCOs as future work. *(Academic novelty is not claimed based solely on repository inspection.)*

---

## 5. Is our proposed extension technically feasible?
**Yes, within a well-defined initial scope.**
- **Initial Prototype Scope:** MongoDB via Python/PyMongo; top-level fields across multiple non-empty collections; `ADD ATTR`, `DELETE`, `RENAME`, and `CAST ATTR` with deterministic default values; dependency analysis, DAG-based reordering, and compatible operation fusion.
- **Explicitly Excluded from Initial Implementation:** Wildcard (`*`) selectors, structural variation-specific operations, complex nested paths, concurrent writes, cross-collection references, and redundant operation elimination (unsupported cases are handled conservatively by preserving order and refusing fusion).

---

## 6. Should we extend Orion directly or develop a separate prototype?
**Recommendation: A Python + PyMongo research prototype anchored to Orion's source code and generated `.js` examples.**
- Because building the multi-repo Eclipse Tycho / Xtext 2.25.0 / MWE2 stack is complex (`mvn` is not on `PATH` and `running_examples` assets are missing from the snapshot), a Python/PyMongo prototype provides far better experimental control (`pymongo.monitoring.CommandListener`, `explain` command, profiler diagnostics, and automated BSON correctness checks).
- Unless the original Java/Xtext engine is built and executed, the baselines (**B1**, **B2**) must be explicitly labeled as an **adapted Orion-style baseline** that preserves Orion's exact MongoDB semantics (`upsert: true`, BSON types, `filter: {}`, `CAST` error behavior, and `bulkWrite` boundaries).

---

## 7. Experimental Configurations & Correctness Targets
- **Five Configurations:** **B1** (sequential) → **B2** (consecutive `bulkWrite`) → **P1** (reordering + `bulkWrite`, no fusion) → **P2** (fusion without reordering) → **P3** (reordering + fusion). Separating P1 and P2 isolates the individual contributions of reordering and fusion.
- **Correctness Scope:** The prototype verifies **final-state equivalence** (final document contents, exact BSON data types, document counts, final logical schema, dependency ordering, and intermediate logical schema validity). Full execution-semantic equivalence (transactions, partial failures, invalid conversions) is analyzed separately and not claimed without evidence.

---

## 8. What should we do next?
1. Formalize the dependency rules (RAW, WAR, WAW) and MongoDB aggregation-pipeline fusion rules for `ADD ATTR`, `DELETE`, `RENAME`, and `CAST ATTR`.
2. Set up a local MongoDB instance + Python `pymongo` environment and record exact server/driver versions.
3. Implement and validate **B1** and **B2** against Orion's reference `.js` outputs (`models/mongodb/gen/`).
4. Implement **P1**, **P2**, **P3**, the diagnostic telemetry pipeline (`CommandListener`, `system.profile`, `explain` command), and the final-state equivalence oracle.

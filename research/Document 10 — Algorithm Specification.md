# Document 10 — Formal Algorithm Specification

**Status:** Consolidated Formal Specification (v1.13 — Phase 3.2R Final Release Patch Independently Approved (`C:\DBMS\audit32r-e934\release.py`, `127` pytest tests); Phase 3.3 Comprehensive Correctness Verification Completed (`178` tests, `0` unexpected failures); Phase 3.4A Clean Single-Build Timing & Direct Non-Replanning Dispatch, Phase 3.4B Benchmark Infrastructure, and **Phase 3.4R Targeted Benchmark Infrastructure Remediation (`F1–F7` + `Minor A–C`) Completed — Awaiting Targeted Independent Codex Recheck**).  
**Project:** Dependency-Aware Reordering and Fusion of Schema Change Operations in MongoDB  
**Parent Paper:** Hernández Chillón et al., *"A Generic Schema Evolution Approach for NoSQL and Relational Databases"*, IEEE Transactions on Knowledge and Data Engineering (TKDE), 2024 (`DOI: 10.1109/TKDE.2024.3362273`)  
**Prototype Root:** `C:\DBMS\mongodb-optimizer`  
**Verified Baseline Snapshot:** Python `3.13.2`, PyMongo `4.20.2`, `pytest 9.2.0`, MongoDB Community Server `8.0.38` (`63` frozen Phase 2.4 tests preserved; expanded post-Phase 3.1–3.4R verification tracked separately in prototype `README.md`)  
**Independent Technical Audit Evidence (Separate Evidence Sets):** Codex Phase 2.5 audit reproduced `63` pytest tests, `810` planner inputs (`800` random + `10` fixed/demo), and `K10` aliasing; Codex Phase 3.1 audit reproduced `76` tests (`3.59s`), `810` planner inputs, `25` role pairs, `3` aliasing cases, `161` invalid-tail trials, and identified `7` targeted defects (`F1–F7`) resolved in Phase 3.1R (`93` tests); Codex Phase 3.2 audit reproduced `113` tests, `76` consolidation checks, and `100` scheduler checks, identifying `4` findings (`F1–F4`); Codex Phase 3.2R recheck reproduced `122` tests, `76` consolidation checks, and `100` scheduler checks, identifying `2` remaining release blockers (`Blocker A` & `Blocker B`) resolved and **independently release-approved** via `C:\DBMS\audit32r-e934\release.py` (`127` pytest tests, `0` failures); Codex Phase 3.4 audit reproduced `189` pytest tests, all `10` workload families, `63` smoke raw observations, and identified `7` benchmark infrastructure defects (`F1–F7`) plus `3` minor findings (`Minor A–C`), now remediated in **Phase 3.4R**, which **awaits targeted independent Codex recheck**.

---

## 1. Purpose, Scope, and Explicit Non-Claims

This document specifies the formal semantic model, dependency rules, scheduling policies, pipeline translations, fallback/error contracts, complexity bounds, and measurement architecture across **Phase 3** (**Phase 3.1** foundation hardening & recursive BSON oracle [`Completed`], **Phase 3.1R** targeted remediation `F1–F7` [`Completed`], **Phase 3.2A** immutable BSON-backed reusable execution plans & `B2` ordered `bulk_write` baseline [`Completed`], **Phase 3.2B** `C4`, `prefix-ready P1`, `Audit A6` linear stage consolidation, & `P1` 8-level representation equivalence verification [`Completed`], **Phase 3.2C** unified 7-config `B1..P1` orchestration & verified pre-write `C4`/`P1` -> `C2` fallback [`Completed`], **Phase 3.2R + Final Release Patch** execution-plan trust, independent exact-policy gate, attempt-bound fallback provenance, & nested dataclass immutability [`Completed — Independently Release-Approved`], **Phase 3.3** comprehensive correctness verification across `B1..P1` [`Completed`], **Phase 3.4A** `Audit A8` clean single-build timing boundaries & direct accepted-plan dispatch [`Completed`], **Phase 3.4B** reproducible workload-generation infrastructure, 13-metric `CommandListener` wire telemetry & automated 7-config runner [`Completed`], and **Phase 3.4R** targeted benchmark infrastructure remediation `F1–F7` + `Minor A–C` [`Completed — Awaiting Targeted Independent Codex Recheck`]), **Phase 4** (pilot calibration, `Document 09`, and formal experiments), and **Phase 5** (conference paper writing). A GUI remains optional, and additional SCO types remain excluded from research scope.

### 1.1 Restricted Research Scope

The algorithms operate over a strictly restricted top-level subset of Orion Schema Change Operations (SCOs):

- **Supported SCOs:** `ADD ATTR` (`AddAttrOp`), `DELETE` (`DeleteFeatureOp`, single or multi-attribute), `RENAME` (`RenameFeatureOp`), and `CAST ATTR` (`CastAttrOp`, single or multi-attribute).
- **Target SCO Identifier Domain ($\mathcal{F}_{\text{legal}}$):** Non-empty trimmed valid UTF-8 strings containing no embedded NUL byte (`"\x00"`), excluding `"_id"`, nested dot-paths (`"."`), and `"$"`-prefixed names. Wildcard collection selectors (`"*"` / `for_all=True`), structural variation predicates (`selector_variations != ()`), and cross-collection operations (`Reference`, `Copy`, `Move`, `Morph`) are rejected before planning.
- **Deterministic Data & Cast Policy:** Declared `ADD` targets cover the prototype's logical scalar and container types (`Integer`/`Int`/`Number`, `Float`/`Double`, `Bool`/`Boolean`, `String`, `Identifier`, `Null`, `List`, `Set`, `Tuple`, `Map`, plus explicit `None` only for `Timestamp`; `OMITTED` and non-`None` `Timestamp` defaults raise `ValueError`). `CAST ATTR` targets only verified `$convert` scalar BSON type codes `{16, 1, 8, 2, 7}`, excluding `Timestamp` (`17`, rejected locally on MongoDB `8.0.38` with error code `241`) and container types.

### 1.2 Explicit Non-Claims and Naming Discipline

1. **Logical Validity Does Not Imply Concrete Server Success:** Satisfying `LogicalSchemaValidator` proves consistency within the abstract schema state model only; concrete MongoDB execution can still reject a plan due to `$convert` runtime data errors, pipeline stage ceilings, BSON document/command size limits, index constraints, or collection validators.
2. **Excluded Equivalences:** Failure-state equivalence, partial-failure dirty-state identity, automatic rollback, transactional atomicity, concurrent-write isolation, intermediate persisted document states, and **top-level root document BSON key serialization order** are explicitly excluded. Only root-level key order is excluded; nested key order, array order, signed zero (`+0.0` vs `-0.0`), and exact scalar BSON types must be preserved.
3. **Configuration Nomenclature:** Historical Phase 2.4 labels (**`A`–`E`**) remain frozen architectural/feasibility labels paired with unmodified `results/phase_2_4_*` records. Active research configurations are **`B1`**, **`B2`**, **`C1`**, **`C2`**, **`C3`**, **`C4`**, and **`P1`**. No eighth database execution configuration is introduced.
4. **Separation of Academic Novelty vs. Empirical Performance Evaluation:** Academic novelty boundaries are established solely through comparative prior-art analysis (`P01–P20` in `Document 06` v4.0 and `Document 07` v4.0). Phase 4 controlled experiments evaluate empirical execution behavior, structural/runtime trade-offs, and planning overhead on MongoDB `8.0.38`—**empirical benchmarking cannot independently establish academic novelty, and structural counts do not imply faster runtime or fewer scans**.
5. **Uniform Identifier & Key Integrity Policy:** The NUL-free (`"\x00"`-free), valid UTF-8, unambiguous non-duplicate-key requirement applies uniformly across logical SCO identifiers, default `MAP` keys, pre-existing physical fields, and BSON comparison (`§3`, `§4.2`).

---

## 2. Architectural Overview, Orion Ancestry, and Implementation Audit

### 2.1 System Architecture (`B1`–`P1`)

In the inspected Orion ZIP snapshot (`uschema-engineering-main`), `Orion2MongoDB.xtend` (lines `169–208`) batches consecutive operations sharing the same selector (`OrionUtils.haveSameSelector`, lines `29–35`) into `bulkWrite` calls while leaving individual update specifications unfused (`B2` ancestor).

The Python/PyMongo research architecture separates the seven active experimental configurations:

| Config ID | Phase 2.4 Label | Implementation Status | Pipeline Strategy | Grouping | Reordering | Consolidation |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`B1`** | `A` (`A_B1_sequential`) | Implemented ([executor.py](file:///C:/DBMS/mongodb-optimizer/src/executor.py), [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py)) | Per-SCO native modifier or 1-stage `$convert`/`$addFields` | None | None | None |
| **`B2`** | *New* (Orion `bulkWrite`) | **Implemented (Phase 3.2A, [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py))** | Identical per-SCO specs in `bulk_write(..., ordered=True)` | Contiguous runs only | None | None |
| **`C1`** | `B` (`B_orig_order_fusion`) | Implemented ([execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py)) | Order-preserving single-pipeline per contiguous run | Contiguous runs | None | None |
| **`C2`** | `C` (`C_G2_grouping_fusion`) | Implemented ([grouping.py](file:///C:/DBMS/mongodb-optimizer/src/grouping.py), [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py)) | Fused pipeline per collection | `G2` (`first_seen`) | None | None |
| **`C3`** | `D` (`D_G2_adjacent_consolidation`) | **Implemented (`Audit A6` resolved Phase 3.2B, [stage_consolidation.py](file:///C:/DBMS/mongodb-optimizer/src/stage_consolidation.py))** | Fused pipeline + adjacent merge | `G2` (`first_seen`) | None | Shared engine |
| **`C4`** | *New* (Simple greedy) | **Implemented & Unified (Phase 3.2B/3.2C, [scheduler.py](file:///C:/DBMS/mongodb-optimizer/src/scheduler.py), [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py))** | Fused pipeline + simple greedy clustering (`C2` pre-write fallback active) | `G2` (`first_seen`) | Rolling-Barrier Batch Flusher | Shared engine |
| **`P1`** | `E` (`E_dag_reorder_consolidation`) | **Implemented & Unified: `explicit-DAG` & `prefix-ready` (Phase 3.2B/3.2C, [scheduler.py](file:///C:/DBMS/mongodb-optimizer/src/scheduler.py), [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py))** | Fused pipeline + `P1` scheduling policy (`C2` pre-write fallback active) | Implicit (`first_seen` invariant) | `P1` priority policy | Shared engine |

### 2.2 Technical Audit Summary (`A1`–`A8`, Pre-Phase 3 Snapshot & Phase 3.1/3.1R Resolution)

| Audit ID | Module & Lines | Observed Snapshot Behavior | Classification & Resolution Status |
| :--- | :--- | :--- | :--- |
| **A1** | [dependency.py](file:///C:/DBMS/mongodb-optimizer/src/dependency.py) | Pre-Phase 3.1 `RenameFeatureOp` set `read_set = {src}`, omitting `dst` despite pipeline stage 0 reading `$dst` on missing `$src`. | **Resolved (Phase 3.1):** `read_set = frozenset({src, dst})` in `compute_footprint`, aligned [test_reordering_unit.py:51](file:///C:/DBMS/mongodb-optimizer/tests/test_reordering_unit.py#L51); edge topology unchanged. |
| **A2** | [dependency.py](file:///C:/DBMS/mongodb-optimizer/src/dependency.py) | Under the restricted 4-SCO model ($R(o) \subseteq W(o) = Touch(o)$), `WAW` already covers every same-collection pair sharing any touched field; explicit schema-collision rules add `SCHEMA_COLLISION` only for create/absent/delete-use conflicts (the trailing `if shared and not categories:` guard in `analyze_pair_dependency` is a defensive fallback for potential future read-only SCOs, not triggered on every 4-SCO overlap). | **Retained Conservative Guard (Clarified Phase 3.1R):** Preserves exact edge & category classifications across all 25 role pairs. |
| **A3** | [dependency.py](file:///C:/DBMS/mongodb-optimizer/src/dependency.py), [grouping.py](file:///C:/DBMS/mongodb-optimizer/src/grouping.py), [scheduler.py](file:///C:/DBMS/mongodb-optimizer/src/scheduler.py), [feasibility_configs.py](file:///C:/DBMS/mongodb-optimizer/src/feasibility_configs.py) | `_verify_acyclic` used `list.pop(0)`; `verify_dependency_order_preserved` and `count_position_displacements` keyed on `id(op)`, failing silently on reused frozen dataclass instances (`K10`). | **Resolved (Phase 3.1 + 3.1R `F1`/`F2`/`F5`):** Separated raw `OperationSnapshot` provenance vs derived `resolved_default_value`, `collections.deque.popleft()`, immutable wrapper storage, and independent trusted-input verification in `feasibility_configs.py`. |
| **A4** | [scheduler.py](file:///C:/DBMS/mongodb-optimizer/src/scheduler.py) | Repeated `ready.sort()` per step; `1 if RENAME else 0` family-switch rule loses 1 stage to `C4` on `K1` (`5` vs `4`) while `active_family=="RENAME"` wins on `K2` (`5` vs `6`). | **Documented Heuristic Tradeoff:** Preserves deterministic `P1` priority policy without changing tie-breaking unless versioned separately. |
| **A5** | [types.py](file:///C:/DBMS/mongodb-optimizer/src/types.py) | `resolve_add_default` checked `isinstance(v, int)` (letting `bson.Int64` pass top-level `Int32`) without recursive container validation, cycle/depth/NUL-key/`int64` checks, or deep snapshot isolation (`K5`). | **Resolved (Phase 3.1 + 3.1R `F5`/`F6`):** Exact `type(v) is int` for top-level `Int32`, upfront `validate_declared_add_type`/`validate_cast_target_type`, explicit-`None`-only `Timestamp` `ADD`, ordered-`list` `SET`/`LIST`/`TUPLE`, recursive $\mathcal{V}_{\text{adm}}$, and immutable `_Frozen*` wrapper holders + cycle-guarded `thaw_bson_value`. |
| **A6** | [stage_consolidation.py](file:///C:/DBMS/mongodb-optimizer/src/stage_consolidation.py) | Historical Phase 2.4/3.1 implementation copied `{**m1, **m2}`, `u1 + u2`, and cumulative `source_kind` strings (`O(k^2)` total copying over $k$ merged stages). | **Resolved in Phase 3.2B (Confirmed Phase 3.2C):** `_StageAccumulator` maintains mutable `written_fields`, one-pass `right_reads` on `right_mapping.values()`, in-place `content_map.update` / `unset_fields.extend` / `provenance_parts.append`, and finalizes once per emitted stage into `ConsolidatedPipeline.stage_provenances`. `ConsolidationDecision.left_kind` records `provenance_parts[-1]` (**latest merged contributor** in $O(1)$) rather than historical cumulative `"A+B+..."` strings; audited across all callers confirming no consumer requires cumulative `left_kind`. |
| **A7** | [fusion_feasibility.py](file:///C:/DBMS/mongodb-optimizer/src/fusion_feasibility.py) | Standalone `AddAttrOp` sets `upsert=True`; multi-op fused pipelines set `upsert=False`. | **Boundary Guard:** Kept with mandatory `require_non_empty_collections=True` default (`K3`). |
| **A8** | [feasibility_configs.py](file:///C:/DBMS/mongodb-optimizer/src/feasibility_configs.py), [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py), `benchmarks/` | **Timing & Metric Confounds:** Legacy `feasibility_configs.py` called `build_dependency_graph` for *every* feasibility config `A..E`, twice for `E`, re-planned `B1` inside `SequentialExecutor`, and mixed native `$unset`/`$rename` modifiers (`dict`) into pipeline stage counts. | **Resolved in Phase 3.4A & Phase 3.4B (*Awaiting Focused Independent Verification*):** Production `execution_plans.py` separates native modifiers (`0` pipeline stages) from pipeline stages, builds `0` DAGs for `B1..C4` & `P1(prefix_ready)` and at most `1` DAG for `P1(explicit_dag)`, delivers complete single-build timing (`measure_plan_build`), `preflight_read_time_ms` isolation, non-replanning dispatch (`execute_execution_plan` / `execute_accepted_plan_measured`), partial failure counts on `MeasuredMigrationResult`, while `benchmarks/` (`workload_generator.py`, `telemetry.py`, `runner.py`) delivers reproducible BSON workloads, all 13 `CommandListener` wire/explain metrics, and 7-config runner orchestration. Legacy `feasibility_configs.py` stays preserved strictly for historical Phase 2.4 `A..E` reproducibility. |

---

## 3. Abstract Schema, Physical Document State, and Recursive BSON Oracle

### 3.1 Separation of Logical Schema Fields and Physical Document Keys

Logical schema names and physical MongoDB keys are distinct:

- **Legal SCO Target Identifiers ($\mathcal{F}_{\text{legal}}$):** Non-empty trimmed valid UTF-8 `str` without embedded NUL (`"\x00"`), excluding `"_id"`, nested dot-paths (`"."`), and `"$"`-prefixed names.
- **Logical Schema State ($\Sigma = (\text{db}, \Phi)$):** Maps each registered collection $c \in \text{dom}(\Phi)$ to $\Sigma_c : \mathcal{F}_{\text{logical}, c} \to \mathcal{T}$, where $\mathcal{F}_{\text{logical}, c} \subseteq \mathcal{F}_{\text{legal}}$ and $\mathcal{T} = \mathcal{T}_{\text{scalar}} \cup \mathcal{T}_{\text{struct}} \cup \{\bot_{\text{untyped}}\}$. Declared `ADD` types span $\mathcal{T}_{\text{scalar}} \cup \mathcal{T}_{\text{struct}}$ under `§4.2` rules; `CAST` supports only $\mathcal{T}_{\text{cast}} = \{\text{Integer/Int/Number }(16),\; \text{Float/Double }(1),\; \text{Bool/Boolean }(8),\; \text{String }(2),\; \text{Identifier }(7)\}$.
- **All Physical Document Keys ($\mathcal{K}_{\text{phys}}$):** Any valid, NUL-free (`"\x00" not in k`), non-duplicate UTF-8 BSON key present in a stored document, which may include:
  - active logical fields $f \in \text{dom}(\Sigma_c)$,
  - extra unmodeled/untouched top-level physical fields not in $\Sigma_c$ (including fields excluded from SCO mutation such as untouched subdocuments, untouched arrays, untouched `Timestamp`/`Binary`/`Decimal128` fields, or pre-existing `.`/`$` keys), and
  - fixed document identifier `_id`.

A **physical document** $d$ in collection $c$ consists of a unique valid MongoDB document identifier `_id` (`id` $\in \mathcal{V}_{\text{adm,id}}$ — excluding BSON `array` `_id` values and any server-invalid `_id` types; embedded subdocuments used as `_id` remain valid with ordered keys) paired with an ordered unique-key mapping $\mu : \mathcal{K}_{\text{phys}} \rightharpoonup \mathcal{V}_{\text{adm}}$ containing **all physically present top-level fields** (never duplicate field names at any object level).

For any field $k \in \mathcal{K}_{\text{phys}}$ in document $d$:
1. **Physically Missing:** $k \notin \text{dom}(\mu)$ (`{"$type": "$k"} == "missing"`).
2. **Present Null:** $k \in \text{dom}(\mu)$ and $\mu(k) = (\text{None}, \text{null})$ (`{"$type": "$k"} == "null"`).
3. **Present Non-Null:** $k \in \text{dom}(\mu)$ and $\mu(k) = (v, \beta)$ with $\beta \neq \text{null}$.
4. **Untouched Field:** Any physical field $k \in \mathcal{K}_{\text{phys}}$ satisfying $k \notin \bigcup_{i=0}^{n-1} Touch(o_i)$ (plus `_id`). Untouched fields must remain identical in existence, value, BSON type, array order, and nested key order across all plans.

### 3.2 Admissible Experimental BSON Value Domain ($\mathcal{V}_{\text{adm}}$)

Comparative experiments restrict database contents and migration inputs to an explicit deterministic, finite, valid-BSON value domain $\mathcal{V}_{\text{adm}}$ without duplicate object keys:

- **Scalars:** `Null` (`type 10`), `Bool` (`type 8`), `Int32` (`type 16`, `[-(2**31), 2**31-1]`), `Int64` (`type 18`, `[-(2**63), 2**63-1]`), finite IEEE-754 `Double` (`type 1`, excluding `NaN`, `+Inf`, `-Inf`, **distinguishing signed zero `+0.0` vs `-0.0` via IEEE sign bit**), valid UTF-8 `String` (`type 2`), `ObjectId` (`type 7`), and (for *pre-existing untouched fields* or non-array `_id` slots only) deterministic `UTC Datetime` (`type 9`, UTC millisecond resolution), `Timestamp` (`type 17`, `(time, inc)` pair), `Decimal128` (`type 19`, exact encoded BID representation), or `Binary` (`type 5`, `subtype` + raw bytes).
- **Arrays ($\mathcal{V}_{\text{adm}} \setminus \text{top-level }\text{\_id}$):** Finite acyclic ordered sequences `[v_0, ..., v_{r-1}]` where every element $v_t \in \mathcal{V}_{\text{adm}}$. (`Array` values are explicitly prohibited as `_id` per MongoDB `_id` legality.)
- **Embedded Documents (`Map`):** Finite acyclic ordered unique-key maps `[(k_0, v_0), ..., (k_{r-1}, v_{r-1})]` where keys `k_t` are pairwise distinct, valid UTF-8 `str` without embedded `\x00`, and each $v_t \in \mathcal{V}_{\text{adm}}$, bounded by finite nesting depth (`<= 32` for generated/validated defaults, well below MongoDB's 100-level limit).
- **Valid `_id` Domain ($\mathcal{V}_{\text{adm,id}}$):** Valid MongoDB `_id` values drawn from $\mathcal{V}_{\text{adm}}$ excluding `Array` (scalars `ObjectId`, `Int32`, `Int64`, `String`, `Double`, `Bool`, `Decimal128`, `Binary`, `UTC Datetime`, `Timestamp`, `Null` where valid, and ordered valid embedded documents preserving exact key order).

### 3.3 Formal Recursive BSON Final-State Equivalence Oracle (`≡_final`)

Both **ordinary Python structural equality (`d1 == d2`)** AND **unqualified Extended JSON serialization/comparison alone** are explicitly **rejected** as exact BSON equivalence oracles: Python equates `True == 1`, `1 == 1.0`, `Int32(5) == Int64(5)`, `+0.0 == -0.0`, and ignores embedded `dict` insertion key order; unqualified Extended JSON conversion can blur type tags, precision, signed zeros, or key ordering depending on serializer options.

**Authoritative Raw BSON Type & Structure Contract (`Phase 3.1R` `F4`):**
- Persisted MongoDB state reads (`read_collection_documents` in [bson_equivalence.py](file:///C:/DBMS/mongodb-optimizer/src/bson_equivalence.py)) and `RawBSONDocument` inputs MUST be scanned and decoded directly from raw BSON wire bytes (`decode_raw_bson_document`), **without** lossy default PyMongo `BSON.decode()` rewrites:
  1. Valid embedded documents shaped like `{"$ref": ..., "$id": ...}` remain ordered `dict` values rather than losing key order or type conformance through `bson.DBRef` rewriting.
  2. Excluded BSON wire tags (`0x06` Undefined, `0x0E` Symbol, Regex, DBPointer, JavaScript, MaxKey, MinKey) MUST be rejected with `BsonOracleError` before decoding can collapse them into Python `None` or `str`.
  3. Recursive duplicate keys (`seen_keys` per object/array), BSON length/framing bounds, `Binary` subtype `2` 4-byte `<i` inner-length validation and payload slicing, finite doubles, and exact `Int32`/`Int64`/`Decimal128` BID/`Binary` subtype+bytes/`Timestamp`/full signed 64-bit `UTC Datetime` ms (`datetime` + `bson.datetime_ms.DatetimeMS` using integer ms arithmetic) are enforced on the raw stream.
- Where a caller supplies pre-decoded Python `dict` objects directly (instead of raw BSON bytes/`RawBSONDocument`), the oracle enforces all recursive type, signed-zero, key-order, and array-order rules over the decoded Python values, but duplicate keys or wire tags (`0x06`/`0x0e`/`DBRef`) already collapsed by an external decoder cannot be retroactively reconstructed.

**Complete Migration Verification vs. Weaker Document-Only Comparison (`Phase 3.1R` `F3`/`F7`):**
Two final database/schema states $(\Sigma_1, D_1)$ and $(\Sigma_2, D_2)$ within the unambiguous non-duplicate-key $\mathcal{V}_{\text{adm}}$ domain satisfy **complete migration equivalence ($\equiv_{\text{final}}$)** (`compare_complete_migration_states` / `assert_complete_migration_states` or `require_complete_verification=True`) iff:

1. **Unified Collection Domain & Paired Full-Schema Equality:** Both `left_schema` and `right_schema` are supplied as a pair (`incomplete_logical_schema_pair` rejected cleanly even if only one side is passed). In strict mode (`require_complete_verification=True`), initial docs, left docs, right docs, left schema, right schema, and `target_collections` (if supplied, materialized once from iterators) MUST share the **exact same collection domain**, and full logical schemas ($\Sigma_1 = \Sigma_2$) are verified without hiding mismatched collections behind `target_collections` projection.
2. **Initial & Final Collection/Document Identity Bijection:** When initial state $D^{(0)}$ is supplied (mandatory for complete migration verification), $\text{dom}(D_1) = \text{dom}(D_2) = \text{dom}(D^{(0)})$ (neither both omitting an initial collection nor both adding an unexpected collection), every collection satisfies $|D_{1,c}| = |D_{2,c}| = |D^{(0)}_c|$, and documents align 1-to-1 with initial IDs by valid `_id` ($\in \mathcal{V}_{\text{adm,id}}$) under `eq_bson(doc1["_id"], doc2["_id"])`.
3. **Collection-Specific Untouched Field Preservation:** Every collection $c$ is verified independently using its own touched-field set $Touch_c$; an absent collection entry in `touched_fields_by_coll` defaults strictly to the empty set `()` (NEVER silently skipping untouched-field checks for any collection), and an operation touching `A.x` never exempts `B.x`. Every untouched physical field $u \notin Touch_c \cup \{\text{"\_id"}\}$ MUST match initial $D^{(0)}_c$ in presence, absence, exact value, exact BSON tag, array order, and nested key order across both $D_1$ and $D_2$.
4. **Full Physical Field Presence & Recursive Typed Equality `eq_bson(v1, v2)`:**
   - **Exact BSON Type Tag & Scalars:** `bson_type(v1) == bson_type(v2)`; `+0.0 != -0.0` for `Double`; exact `Decimal128` BID; `Binary` `subtype` AND payload (`Binary(..., 0)` equivalent to `bytes`; subtype `2` strips inner length header on raw decode); `Timestamp` `(time, inc)`; full signed 64-bit `UTC Datetime` ms (`datetime` & `DatetimeMS` compared via exact integer ms without floats); `Int32`/`Int64`/`Bool`/`String`/`ObjectId`/`Null`.
   - **Arrays & Embedded Documents:** Arrays strictly preserve order; embedded documents (including embedded `_id` and `{"$ref": ..., "$id": ...}`) strictly preserve key order; **only root outer document key order (`depth == 0`)** is excluded.
5. **Weaker Two-State / Scoped Comparison Distinction:** Calling `compare_collections`, omitting `initial_docs_by_coll`/paired schemas, or running scoped/partial `compare_final_states(..., require_complete_verification=False)` where `target_collections` / document domains / full schemas diverge is explicitly flagged **`complete_migration_verified=False`**, cannot catch out-of-scope or symmetric untouched corruptions, and does not substitute for strict complete migration verification.

---

## 4. Formal SCO Occurrences, Default Validation Policy, and Operational Semantics

### 4.1 Indexed SCO Occurrences (Occurrence Identity Policy)

An input script of length $n$ is formally an indexed tuple of **distinct immutable SCO occurrences**:

$$S = \big[e_0 = (0, op_0),\; e_1 = (1, op_1),\; \dots,\; e_{n-1} = (n-1, op_{n-1})\big].$$

Every occurrence $e_i$ binds its immutable **original occurrence index** $i \in \{0, \dots, n-1\}$ to two explicitly separated representations in [occurrences.py](file:///C:/DBMS/mongodb-optimizer/src/occurrences.py) (`Phase 3.1R` `F1`/`F5`/`F6`):
1. **Immutable Typed Original Operation Provenance (`OperationSnapshot`):** Captures exact raw caller inputs (`operation_kind`, `collection`, copied tuple `attributes` and `selector_variations`, `for_all`, exact `DataType | None` validated by `validate_declared_add_type` / `validate_cast_target_type`, `OMITTED` vs `None`, exact raw default type/value such as `int(1)` vs `float(1.0)`, `+0.0` vs `-0.0`, embedded key order, without stripping subclasses or normalizing defaults).
2. **Validated & Deterministically Derived Execution Data (`IndexedOccurrence.resolved_default_value` / `to_execution_operation()`):** Deterministically computes MongoDB execution defaults (`OMITTED -> 0`/`""`/`[]`/`None`, `int(1)` for `Double -> 1.0`) separately **without overwriting `operation_snapshot`**, rejecting caller-supplied resolved data unless it matches deterministic derivation from `operation_snapshot`.

`OperationSnapshot.__post_init__` validates declared types before freezing defaults, rejects cyclic/over-deep containers, wraps mutable PyMongo BSON objects (`ObjectId`, `Decimal128`, `Binary`, `Timestamp`, `DatetimeMS`) in internal immutable slot holders returning detached copies on access, blocks repeat `__init__` re-initialization and `__delattr__` across all frozen containers/holders/dataclasses (`_Frozen*`, `FrozenBsonArray`, `FrozenBsonMap`, `OperationSnapshot`, `IndexedOccurrence`), and `build_indexed_occurrences` re-canonicalizes caller-constructed indexed inputs at intake boundaries (`F5`). Even if a caller supplies the same Python `@dataclass` object instance multiple times, `e_0` and `e_2` remain distinct occurrences throughout verification and execution. Because standard Python `==` equates `True == 1`, `1 == 1.0 == bson.Int64(1)`, `+0.0 == -0.0`, and ignores `dict` key order, provenance verification uses explicit BSON-typed comparison (`operation_snapshots_equal`).

### 4.2 Default Validation, Type Policy Distinction, & Input Snapshotting (`ADD ATTR`)

Default validation enforces exact type boundaries between **`ADD ATTR` declared logical types** (`DataType`) and **`CAST ATTR` `$convert` targets** ($\mathcal{T}_{\text{cast}}$), separating logical conformance from recursive BSON encodability:

1. **`ADD` Declared Types vs. `CAST` Targets:**
   - Declared `ADD` types cover scalar `Integer`/`Int`/`Number`, `Float`/`Double`, `Bool`/`Boolean`, `String`, `Identifier`, `Null`, container types `List`/`Set`/`Tuple`/`Map`, and explicit-`None`-only `Timestamp`.
   - **`CAST ATTR`** accepts ONLY verified `$convert` scalar targets `{Integer/Int/Number (16), Float/Double (1), Bool/Boolean (8), String (2), Identifier (7)}` — strictly excluding `Timestamp`, `Null`, `List`, `Set`, `Tuple`, and `Map`.
2. **Conservative Declared `Int32` Validation (`Integer`/`Int`/`Number` `ADD`):**
   - Under the conservative Phase 3.1 default validation policy (`src/types.py`), an explicit non-`None`, non-`OMITTED` default for top-level declared `Integer`/`Int`/`Number` MUST be an **exact ordinary Python `int` (`type(v) is int`)** within `INT32_MIN..INT32_MAX` (`[-(2**31), 2**31 - 1]`), explicitly **rejecting both `bool` AND `bson.Int64`** (`e.g., bson.Int64(1)` MUST NOT pass top-level `Integer` validation only to be serialized silently as BSON `Int64`).
   - Other scalar declarations: `Float`/`Double` requires `type(v) in (int, float)` with `math.isfinite` (rejecting `bool`, `bson.Int64`, `NaN`, and `+/-Inf`, while preserving `-0.0` vs `+0.0` cleanly as IEEE `float`); `Bool`/`Boolean` requires `type(v) is bool`; `String` requires valid UTF-8 `str`; `Identifier` requires explicit `bson.ObjectId` (`OMITTED` rejected); `Null` permits only `OMITTED` or `None`.
3. **Explicit `Timestamp` Policy (Preserving Intended `src/types.py` Semantics):**
   - Preserving the intended behavior in `src/types.py`, **an explicit `None` default (`default_value=None`) IS permitted for a declared `Timestamp` `ADD` attribute (storing `{"$literal": None}` -> BSON `null`), whereas `OMITTED` (implicit default) and any non-`None` explicit default (`bson.Timestamp`, `int`, etc.) are rejected with `ValueError`**, and `Timestamp` remains forbidden as a `CAST` target (`code 241`).
4. **Declared Containers (`LIST`, `SET`, `TUPLE`, `MAP`) & Recursive BSON Encodability ($\mathcal{V}_{\text{adm}}$):**
   - Supported container declarations remain strictly **`LIST`, `SET`, `TUPLE`, and `MAP`** (no unmodeled Python container types or domain expansion): under the deterministic **Ordered-`list` Policy** preserved from Phase 2.2 in `src/types.py`, **`LIST`, `SET`, and `TUPLE` all require Python `list` inputs** (explicitly rejecting unordered Python `set` and `tuple` defaults so element ordering stays reproducible across processes and matches BSON `array` serialization), while `MAP` requires `dict` and encodes as an ordered embedded BSON document.
   - Because `LogicalSchema` carries no nested element/member schema, container items and nested sub-values are validated recursively against $\mathcal{V}_{\text{adm}}$:
     - `None`, `bool`, finite `float` (`math.isfinite`, preserving signed zero sign bit), valid UTF-8 `str`, `bson.ObjectId`, `bson.Int64`, and Python `int` within **signed 64-bit `Int64` range `[-(2**63), 2**63 - 1]`** (for example: nested `2**40` is valid BSON `Int64`, whereas `2**63` or `-(2**63) - 1` raises `ValueError` upfront during validation rather than leaking to `bson.encode`).
     - Nested `dict` keys at every level MUST be valid UTF-8 `str`, non-duplicate, and **free of embedded NUL (`"\x00"` not in `k`)**.
     - Non-finite floats (`NaN`, `+/-Inf`), non-deterministic/unsupported types inside `ADD` containers, reference cycles (`visiting: set[int]`, while permitting shared non-cyclic sibling container references), and excessive nesting (`depth > 32`) are rejected immediately with `ValueError` / `SchemaValidationError`.
5. **Immutable Container Snapshotting:** Validated `LIST`/`SET`/`TUPLE`/`MAP` defaults MUST be **deep-copied and recursively frozen** (`FrozenBsonArray`/`FrozenBsonMap` in [types.py](file:///C:/DBMS/mongodb-optimizer/src/types.py) and `OperationSnapshot` in [occurrences.py](file:///C:/DBMS/mongodb-optimizer/src/occurrences.py)) upon validation and plan construction (`Completed in Phase 3.1`), ensuring post-validation mutation by caller references cannot corrupt stored defaults or emitted updates.

### 4.3 Operational Semantics of the Four Supported SCOs

All operations check common scope preconditions (`for_all=False`, `c != "*"`, `selector_variations=()`, $c \in \text{dom}(\Sigma)$, target fields $\in \mathcal{F}_{\text{legal}}$). On document map $\mu$ (preserving all other keys $k \in \text{dom}(\mu)$ untouched):

| SCO Occurrence | Schema Precondition ($Pre_\Sigma$) | Schema Postcondition ($\delta_\Sigma$) | Native (`B1`/`B2`) Update Spec & `upsert` | Pipeline Stage Translation (`C1`–`P1`) | Abstract Document State Transition $\llbracket o \rrbracket(\mu)$ |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`ADD_ATTR`** `(c, a, τ, v₀)` | $a \notin \text{dom}(\Sigma_c)$ | $\Sigma'_c = \Sigma_c \cup \{a \mapsto \tau\}$ | `[{"$addFields": {a: {"$literal": v_lit}}}]`, `upsert=True` | `({"$addFields": {a: {"$literal": v_lit}}},)` (`upsert=True` iff sole op) | $\mu[a \mapsto v_{\text{lit}}]$ (`$literal` prevents `"$..."` expression eval) |
| **`DELETE`** `(c, A)` distinct | $A \subseteq \text{dom}(\Sigma_c)$ | $\Sigma'_c = \Sigma_c \setminus A$ | `{"$unset": {a: 1 for a in A}}` *(native modifier)*, `upsert=False` | `({"$unset": list(A)},)`, `upsert=False` | $\mu \setminus A$ (absent fields unchanged) |
| **`RENAME`** `(c, src, dst)` `src != dst` | $src \in \text{dom}(\Sigma_c) \land dst \notin \text{dom}(\Sigma_c)$ | $(\Sigma_c \setminus \{src\}) \cup \{dst \mapsto \Sigma_c(src)\}$ | `{"$rename": {src: dst}}` *(native modifier)*, `upsert=False` | Stage 0: `{"$set": {dst: $cond($type($src)!="missing", $src, $cond($type($dst)!="missing", $dst, $$REMOVE))}}`; Stage 1: `{"$unset": [src]}` | If $src \in \text{dom}(\mu)$: $(\mu \setminus \{src\})[dst \mapsto \mu(src)]$ (preserves `Null`). Else: $\mu$ (preserves any stray physical `dst`). |
| **`CAST_ATTR`** `(c, B, τ_t)` distinct | $B \subseteq \text{dom}(\Sigma_c)$ & $\tau_t \in \mathcal{T}_{\text{cast}}$ | $\Sigma'_c(b) = \tau_t \;\forall b \in B$ | `[{"$set": {b: {"$convert": {"input": f"${b}", "to": code}}}}]`, `upsert=False` | Identical 1-stage `$set` (`upsert=False`) | $\forall b \in B$ in parallel: missing/`Null` $\mapsto$ `Null`; convertible $\mapsto$ converted BSON scalar; else runtime failure (`code 241`). |

---

## 5. Formal Footprints and Conservative `RENAME` Physical Read-Set Correction

For each occurrence $e_i = (i, op_i)$ on collection $c$, define its physical/schema footprint:

$$\mathcal{F}(e_i) = \big(R(op_i),\; W(op_i),\; Create(op_i),\; Remove(op_i),\; ReqExist(op_i),\; ReqAbsent(op_i)\big),$$

$$Touch(op_i) = R(op_i) \cup W(op_i) \cup Create(op_i) \cup Remove(op_i) \cup ReqExist(op_i) \cup ReqAbsent(op_i).$$

| SCO | $R(op)$ | $W(op)$ | $Create(op)$ | $Remove(op)$ | $ReqExist(op)$ | $ReqAbsent(op)$ | $Touch(op)$ |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`ADD(a)`** | $\emptyset$ | $\{a\}$ | $\{a\}$ | $\emptyset$ | $\emptyset$ | $\{a\}$ | $\{a\}$ |
| **`DELETE(A)`** | $\emptyset$ | $A$ | $\emptyset$ | $A$ | $A$ | $\emptyset$ | $A$ |
| **`RENAME(src, dst)`** | **$\{src, dst\}$** *(corrected)* | $\{src, dst\}$ | $\{dst\}$ | $\{src\}$ | $\{src\}$ | $\{dst\}$ | $\{src, dst\}$ |
| **`CAST(B)`** | $B$ | $B$ | $\emptyset$ | $\emptyset$ | $B$ | $\emptyset$ | $B$ |

### Audit Resolution (`RENAME` Read Set)

- **Why $R(\text{RENAME}(src, dst)) = \{src, dst\}$:** Stage 0 of the pipeline translation evaluates `{"$ne": [{"$type": f"${dst}"}, "missing"]}` and returns `f"${dst}"` whenever `$src` is physically absent in a document. Because `dst` can be physically present in schemaless documents outside $\Sigma_c$, physical execution genuinely reads `$dst`.
- **Effect on Hazard Classification vs. Edge Topology:** Correcting `R(RENAME)` to `{src, dst}` fixes formal data-flow classifications—for example, `DELETE dst -> RENAME src->dst` gains `RAW` ($W \cap R = \{dst\}$), `RENAME src->dst -> DELETE dst` gains `WAR` ($R \cap W = \{dst\}$), and `RENAME a->tmp -> RENAME b->a` gains `RAW` ($W \cap R = \{a\}$). However, **it does NOT alter edge topology** in the dependency graph because `dst` already belonged to $W(\text{RENAME}) \subseteq Touch(\text{RENAME})$. Notice also that for all four current SCOs:

$$R(op) \subseteq W(op) = Touch(op).$$

---

## 6. Mechanically Derived $4 \times 4$ Operation-Pair Dependency Matrix

Let earlier occurrence $e_i$ ($i < j$) and later occurrence $e_j$ target the **same collection** $c$. Distinct-collection pairs have zero dependency edges in this restricted model.

### 6.1 Formal Edge and Hazard Rules (`analyze_pair_dependency`)

Given $(e_i, e_j)$ with $i < j$ on collection $c$:
- `RAW`: $W_i \cap R_j \neq \emptyset$
- `WAR`: $R_i \cap W_j \neq \emptyset$
- `WAW`: $W_i \cap W_j \neq \emptyset$
- `SCHEMA_CREATE_USE`: $Create_i \cap ReqExist_j \neq \emptyset$
- `SCHEMA_REMOVE_CREATE`: $Remove_i \cap ReqAbsent_j \neq \emptyset$
- `SCHEMA_COLLISION`: $(ReqAbsent_i \cap Create_j) \cup (ReqExist_i \cap Remove_j) \cup (Create_i \cap Create_j) \neq \emptyset$
- **Conservative Edge Existence Rule:** An ordering edge $i \to j$ exists **if and only if** $Touch(e_i) \cap Touch(e_j) \neq \emptyset$. Under the 4-SCO model ($R \subseteq W = Touch$), `WAW` already holds on **every** overlapping same-collection pair (`W_i ∩ W_j ≠ ∅`); explicit schema predicates emit `SCHEMA_COLLISION` only for actual schema collisions, while `if shared and not categories:` in `analyze_pair_dependency` acts strictly as a defensive fallback for future read-only SCOs.

### 6.2 Exhaustive $4 \times 4$ Overlapping-Field Matrix (Mechanically Verified via Formal Rules)

When $Touch(e_i) \cap Touch(e_j) = \emptyset$, all 16 SCO-type combinations produce **No Edge** (`Independent`, commuting cleanly in the abstract model).  
When $Touch(e_i) \cap Touch(e_j) \neq \emptyset$, **every case below receives a Conservative Ordering Edge ($i \to j$)**; the table strictly separates **(1) Logical Adjacency Validity**, **(2) Exact Formal Hazard Set**, and **(3) Ordering Edge**:

| Earlier $e_i$ $\backslash$ Later $e_j$ | `ADD(b)` | `DELETE(B)` | `RENAME(s2, d2)` | `CAST(B, τ₂)` |
| :--- | :--- | :--- | :--- | :--- |
| **`ADD(a)`** | **`a=b`:**<br>1. *Adj. Valid:* **No** (valid only with intermediate `DELETE a`).<br>2. *Hazards:* `{WAW, SCHEMA_COLLISION}`.<br>3. *Edge:* **Yes ($i \to j$)**. | **`a ∈ B`:**<br>1. *Adj. Valid:* **Yes**.<br>2. *Hazards:* `{WAW, SCHEMA_CREATE_USE}`.<br>3. *Edge:* **Yes ($i \to j$)**. | **Case `a=s2`:** *Adj. Valid:* **Yes**; *Hazards:* `{RAW, WAW, SCHEMA_CREATE_USE}`; *Edge:* **Yes**.<br>**Case `a=d2`:** *Adj. Valid:* **No** (needs intermediate `DEL a`); *Hazards:* `{RAW, WAW, SCHEMA_COLLISION}`; *Edge:* **Yes**. | **`a ∈ B`:**<br>1. *Adj. Valid:* **Yes**.<br>2. *Hazards:* `{RAW, WAW, SCHEMA_CREATE_USE}`.<br>3. *Edge:* **Yes ($i \to j$)**. |
| **`DELETE(A)`** | **`b ∈ A`:**<br>1. *Adj. Valid:* **Yes**.<br>2. *Hazards:* `{WAW, SCHEMA_REMOVE_CREATE}`.<br>3. *Edge:* **Yes ($i \to j$)**. | **`A ∩ B ≠ ∅`:**<br>1. *Adj. Valid:* **No** (valid with intermediate `ADD`/`REN`).<br>2. *Hazards:* `{WAW, SCHEMA_COLLISION}`.<br>3. *Edge:* **Yes ($i \to j$)**. | **Case `s2 ∈ A`:** *Adj. Valid:* **No**; *Hazards:* `{RAW, WAW, SCHEMA_COLLISION}`; *Edge:* **Yes**.<br>**Case `d2 ∈ A`:** *Adj. Valid:* **Yes**; *Hazards:* `{RAW, WAW, SCHEMA_REMOVE_CREATE}`; *Edge:* **Yes**. | **`A ∩ B ≠ ∅`:**<br>1. *Adj. Valid:* **No** (valid only with intermediate field restoration).<br>2. *Hazards:* `{RAW, WAW}`.<br>3. *Edge:* **Yes ($i \to j$)**. |
| **`RENAME(s1, d1)`** | **Case `b=s1`:** *Adj. Valid:* **Yes**; *Hazards:* `{WAR, WAW, SCHEMA_REMOVE_CREATE}`; *Edge:* **Yes**.<br>**Case `b=d1`:** *Adj. Valid:* **No**; *Hazards:* `{WAR, WAW, SCHEMA_COLLISION}`; *Edge:* **Yes**. | **Case `s1 ∈ B`:** *Adj. Valid:* **No**; *Hazards:* `{WAR, WAW, SCHEMA_COLLISION}`; *Edge:* **Yes**.<br>**Case `d1 ∈ B`:** *Adj. Valid:* **Yes**; *Hazards:* `{WAR, WAW, SCHEMA_CREATE_USE}`; *Edge:* **Yes**. | **1. Chain (`d1=s2`):** *Adj. Valid:* **Yes**; *Hazards:* `{RAW, WAR, WAW, SCHEMA_CREATE_USE}`.<br>**2. Slot Reuse (`s1=d2`):** *Adj. Valid:* **Yes**; *Hazards:* `{RAW, WAR, WAW, SCHEMA_REMOVE_CREATE}`.<br>**3. Inverse (`s1=d2 ∧ d1=s2`):** *Adj. Valid:* **Yes**; union of (1)+(2).<br>**4. Same src (`s1=s2`) or Same dst (`d1=d2`):** *Adj. Valid:* **No**; *Hazards:* `{RAW, WAR, WAW, SCHEMA_COLLISION}`.<br>All cases: *Edge:* **Yes**. | **Case `d1 ∈ B`:** *Adj. Valid:* **Yes**; *Hazards:* `{RAW, WAR, WAW, SCHEMA_CREATE_USE}`; *Edge:* **Yes**.<br>**Case `s1 ∈ B`:** *Adj. Valid:* **No** (unless restored in between); *Hazards:* `{RAW, WAR, WAW}`; *Edge:* **Yes**. |
| **`CAST(A, τ₁)`** | **`b ∈ A`:**<br>1. *Adj. Valid:* **No** (needs intermediate `DEL`/`REN` of `b`).<br>2. *Hazards:* `{WAR, WAW}`.<br>3. *Edge:* **Yes ($i \to j$)**. | **`A ∩ B ≠ ∅`:**<br>1. *Adj. Valid:* **Yes**.<br>2. *Hazards:* `{WAR, WAW, SCHEMA_COLLISION}`.<br>3. *Edge:* **Yes ($i \to j$)**. | **Case `s2 ∈ A`:** *Adj. Valid:* **Yes**; *Hazards:* `{RAW, WAR, WAW, SCHEMA_COLLISION}`; *Edge:* **Yes**.<br>**Case `d2 ∈ A`:** *Adj. Valid:* **No** (unless `d2` removed in between); *Hazards:* `{RAW, WAR, WAW}`; *Edge:* **Yes**. | **`A ∩ B ≠ ∅`:**<br>1. *Adj. Valid:* **Yes** (strictly non-commutative for distinct targets like `"3.9"->Double->Int` vs `Int->Double`; commutes for same canonical target on clean domain).<br>2. *Hazards:* `{RAW, WAR, WAW}`.<br>3. *Edge:* **Yes ($i \to j$)**. |

---

## 7. Commutativity Conditions and Conservative Ordering Policy

### 7.1 Cross-Collection Abstract Commutativity

Within the restricted top-level 4-SCO abstract model (`for_all=False`, explicit collection targets $c_1 \neq c_2$, no cross-collection SCOs), schema state $\Sigma$ and abstract document state $D$ factor across collections. Therefore, adjacent occurrences targeting distinct collections commute with respect to final logical schema and abstract document maps. This property does **not** extend to concurrent writers, cross-collection constraints, database triggers, or wildcard selectors.

### 7.2 Intra-Collection Disjoint-Footprint Commutativity

Let consecutive same-collection valid occurrences $e_1, e_2$ satisfy $Touch(e_1) \cap Touch(e_2) = \emptyset$. In the abstract model:
1. Modifying fields in $Touch(e_1)$ leaves $Pre_\Sigma(e_2)$ and schema writes of $e_2$ invariant (and symmetrically), yielding identical schema postconditions.
2. Since $R(e_1) \cup W(e_1) \subseteq Touch(e_1)$ is disjoint from $R(e_2) \cup W(e_2) \subseteq Touch(e_2)$, neither operation reads or overwrites fields read or written by the other. Every untouched physical field remains identically untouched, and modified fields receive identical typed BSON values regardless of swap order (excluding root-level key order).

### 7.3 Conservative Ordering of Shared-Field Operations

Whenever $Touch(e_i) \cap Touch(e_j) \neq \emptyset$ within a collection, the dependency analyzer **conservatively emits an ordering edge $i \to j$** preserving original relative script order. We explicitly do **not** claim that every overlapping conflict pair is universally non-commutative: for example, repeated `CAST` operations on the same field targeting equivalent canonical BSON types (`Int`/`Integer`/`Number` or identical scalar targets) commute on their successful domain, and particular pairs may agree on restricted document populations. Note also (`§5`) that correcting `RENAME`'s physical read set from `{src}` to `{src, dst}` changes formal hazard classifications (`RAW`/`WAR` labels) without altering edge topology in the restricted model because `dst` already belonged to $W(\text{RENAME})$. **The conservative overlap predicate may prevent some semantically valid reorderings or consolidation opportunities. This deliberate trade-off prioritizes soundness, uniformity, implementation simplicity and reproducibility rather than completeness or globally optimal stage reduction.**

---

## 8. Baseline Executions (`B1`, `B2`, and `C1`)

### 8.1 `B1` — Sequential Native Execution (`src/executor.py`, Config `A`)

Validates $S$ sequentially against `initial_schema`, verifies target collections exist and are non-empty, and executes one `db[c].update_many({}, update_spec, upsert=cmd.upsert)` call per occurrence in original index order $0, 1, \dots, n-1$.
- `ADD_ATTR` emits a 1-stage pipeline (`[{"$addFields": ...}]`) with `upsert=True`; `CAST_ATTR` emits a 1-stage pipeline (`[{"$set": ...}]`) with `upsert=False`.
- `DELETE` emits a **native update modifier** (`{"$unset": {a: 1, ...}}`) with `upsert=False`; `RENAME` emits a **native update modifier** (`{"$rename": {src: dst}}`) with `upsert=False`.

### 8.2 `B2` — Adapted Orion Consecutive Ordered `bulkWrite` (*Completed in Phase 3.2A — `src/execution_plans.py`*)

Models Orion's inspected `Orion2MongoDB.xtend` (`169–208`) and `OrionUtils.haveSameSelector` (`29–35`) batching without global grouping, cross-run reordering, pipeline fusion, or stage consolidation (`build_b2_execution_plan`, `execute_b2_migration`, `OrderedBulkExecutor`, `partition_contiguous_runs`):
1. Validate full occurrence sequence once upfront (`LogicalSchemaValidator`) and check all required target collections for existence and non-empty state prior to the first write.
2. Partition $S$ into maximal **contiguous runs** $R_1, \dots, R_r$ sharing the same `collection`, preserving exact original order and original occurrence indices `0..n-1`.
3. For each run $R_k$ on collection $c_k$ (including singleton runs), generate standard per-occurrence native modifiers (`DELETE`/`RENAME`) or 1-stage pipelines (`ADD`/`CAST`) via `generate_mongodb_operation` (without fusion) wrapped into immutable `FrozenUpdateEntry` payloads, materialize detached `UpdateMany({}, cmd.update_spec, upsert=cmd.upsert)` entries, and execute `db[c_k].bulk_write(entries, ordered=True)`.
   - Structural accounting (`PlanAccounting`) records `planned_client_call_count = r`, `planned_update_entry_count = n`, `displaced_occurrence_count = 0`, `fused_operation_count = 0`, and counts native `DELETE`/`RENAME` modifiers separately with `0` aggregation pipeline stages.
   - Ordered bulk failure raises `PlanExecutionError(..., rolled_back=False)` preserving `BulkWriteError` `writeErrors`/partial counts, aborts subsequent calls without automatic retry or fallback, and PyMongo automatically chunks runs exceeding server `maxWriteBatchSize` (`100,000`) or `maxMessageSizeBytes` (`48 MB`).
   - Verified empirically via `CommandListener` on PyMongo `4.20.2` / MongoDB `8.0.38`: contiguous runs (both multi-op and singleton) dispatch `ordered: True`, mixed `upsert` flags, and exact native-vs-pipeline representations.

### 8.3 `C1` — Original-Order Pipeline Fusion (`Config B`)

Partitions $S$ into maximal contiguous same-collection runs $R_1, \dots, R_m$ without reordering, builds an unconsolidated aggregation pipeline per run (`build_fused_pipeline`, `upsert=True` iff single `AddAttrOp` else `False`), and executes `1` `update_many` per contiguous run.

---

## 9. Stable Collection Grouping (`C2` / `G2` Control — `src/grouping.py`)

`C2` deterministically partitions indexed occurrences $S$ into per-collection lists `buckets[c]` preserving exact relative order within each collection (ordered `first_seen` across collections by default), validates both original and grouped sequences once, builds unconsolidated fused pipelines per collection (`K` `update_many` calls total), and verifies scheduled indices form an exact collection-grouped permutation of `0..n-1`. Under restricted 4-SCO scope, `C2` already achieves the minimum client/command update count ($K = |\text{distinct collections}|$).

---

## 10. Dependency Graph Representations and Occurrence Verification (`src/dependency.py`)

For an indexed immutable-snapshot occurrence list $S = [(0, op_0), \dots, (n-1, op_{n-1})]$:

1. **Explicit Full-DAG Builder (`dependency.py`):** Computes per-occurrence footprints (`read_set = {src, dst}` for `RENAME`), iterates pairs $0 \le i < j < n$ on the same collection, adds edge $i \to j$ iff $Touch(e_i) \cap Touch(e_j) \neq \emptyset$ labeled with all satisfied `DependencyKind`s, and checks acyclicity via Kahn's algorithm using `collections.deque.popleft()` (no operation deletion on unexpected cycles).
2. **Occurrence-Indexed, Provenance & Trusted-Input Verification Contract (`Phase 3.1` + `Phase 3.1R` `F1`/`F2`):** Schedule and configuration validators (`verify_occurrence_sequence`, `verify_dependency_order_preserved`, `verify_dependency_order_graph_free`, and [feasibility_configs.py](file:///C:/DBMS/mongodb-optimizer/src/feasibility_configs.py)) operate on **independently retained trusted `IndexedOccurrence` sequences (`0..n-1`)** carrying raw typed provenance (`OperationSnapshot`) plus deterministically derived `resolved_default_value`:
   - Assert `[occ.original_index for occ in scheduled]` is an **exact bijection / permutation of `{0, ..., n-1}`** (`len == n` and `set(...) == set(range(n))`).
   - Assert **raw typed provenance correspondence (`operation_snapshots_equal`):** for every `occ` in `scheduled`, `occ.operation_snapshot == trusted_occurrences[occ.original_index].operation_snapshot` under exact BSON-typed equality AND recomputed/verified `resolved_default_value` correspondence—substituting normalized defaults (such as `OMITTED` vs `None`, `int(1)` vs `float(1.0)` for `Double`, `OMITTED` vs `0` for `Int`, `DataType.INTEGER` vs `DataType.INT`, signed zeros, or reordered maps) MUST fail even when emitted MongoDB values agree.
   - Assert for every directed edge $(u \to v)$, `pos[u] < pos[v]`, and in `plan_configuration` / `execute_configuration` retain authoritative `trusted_occurrences` and `trusted_graph` rather than trusting scheduler-returned graphs/counts. For legacy Phase 2.4 A–E compatibility, `PlannedConfiguration.batches` remains preserved while `execute_configuration` rebuilds/verifies batches internally. In **Phase 3.2A–3.2R** ([execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py) & [policy_check.py](file:///C:/DBMS/mongodb-optimizer/src/policy_check.py)), `ReusableExecutionPlan` eliminates mutable command dictionaries cleanly using canonical wire-BSON-backed `FrozenUpdateEntry` payloads, `ClientCallGroup`, `FrozenLogicalSchema` / `FrozenLogicalCollection` (using canonical order-independent equality/hashing across dict insertion orders plus strict database name checks in `_assert_frozen_schemas_equal`, with detached `.initial_schema` / `.final_schema` copies), `PlanAccounting`, unified workflow helpers (`ExecutionPlanExecutor`, `execute_migration`), request-bound planning attempts (`PlanningAttemptContext`), mandatory independent exact-policy verification (`verify_candidate_policy_independently`), and pre-dispatch weakref-identity admission (`_ACCEPTED_PLAN_RECORDS`). Under the Phase 3.2R Final Patch trust-boundary contract:
     - `build_execution_plan` independently retains `trusted_occurrences`, runs mandatory graph-free exact-policy verification (`verify_candidate_policy_independently`, deriving stage families and field touches directly from authoritative `OperationSnapshot` provenance rather than calling `scheduler._consolidation_family`) **both** inside `_revalidate_reordered_candidate` prior to schema revalidation/fallback authorization **and** in `build_execution_plan` prior to `_AcceptedPlanRecord` admission (`0` extra DAGs across `C4`, `P1(explicit_dag)`, and `P1(prefix_ready)`).
     - `execute_execution_plan` unconditionally passes `expected_database_name=db.name` and `require_accepted=True` so external, copied (`dataclasses.replace`), substituted-database, or unaccepted plans fail in $O(1)$ identity lookup prior to any write.
     - `ExecutionPlanExecutor.execute` and `execute_migration` / `execute_*_migration` forward `expected_initial_schema`, `expected_operations`, `expected_config`, and `expected_p1_representation` so coherently substituted plans for another request/config/representation cannot bypass execution verification.
     - On **repeated live execution** of an already-accepted plan (`execute_execution_plan` / `execute_accepted_plan_measured`, `Phase 3.4A+`), `_verify_accepted_plan_for_dispatch` performs only $O(1)$ weakref identity admission (`_ACCEPTED_PLAN_RECORDS`), `_verify_accepted_record_header_invariants`, target database check, `_GenuineFallbackEvidence` check on fallback plans, acknowledged `write_concern` enforcement (`w >= 1`), and optional raw `OperationSnapshot` provenance check ($O(n + S_{\text{payload}})$ when `expected_operations` is passed) **without** re-running schedulers, DAGs, fault validators, `G2` grouping, command builders, or wire-BSON re-derivation on the timed dispatch path. *(Historically in Phase 3.2R, `execute_execution_plan` invoked `_verify_execution_plan_impl`, which re-checked `G2`, derived commands, and canonical wire BSON; since Phase 3.4A `Audit A8`, that full re-derivation remains strictly confined to the non-timed offline diagnostic `verify_execution_plan(...)` API, with optional `verify_policy_schedule=True` verifying `verify_candidate_policy_independently` and `dag_edge_count` for external `P1(explicit_dag)` without granting execution admission.)*
   - Count displaced occurrences using `pos != orig_idx`.
3. **Sparse Per-Field Graph (Proved Theoretical Design Alternative):** Within each collection, linking each occurrence touching field $f$ solely to the *next* occurrence touching `(c, f)` produces $\le F = \sum |Touch(e_i)|$ edges while preserving the exact same transitive closure and step-by-step ready sets as the explicit full DAG (`Section 11.3`). Retained as theoretical design analysis unless empirical Phase 4 scale warrants enabling it; not added as a separate database execution configuration.

---

## 11. `P1` Scheduling Policy: Explicit-DAG vs. Prefix-Ready Equivalence

`P1` defines **one deterministic scheduling policy** paired with the shared stage consolidation engine (Section 13). Explicit full-DAG `P1` and prefix-ready `P1` are two algorithmic implementations/representations of this **exact same policy `P1`**, evaluated planner-only rather than as separate database configurations.

### 11.1 Shared `P1` Stage-Family Mapping and Priority Rule

Map each SCO to its consolidation family: `"SET_ADD"` for `AddAttrOp` / `CastAttrOp`, `"UNSET"` for `DeleteFeatureOp`, and `"RENAME"` for `RenameFeatureOp`.

At each scheduling step over the set `ready` of unscheduled occurrences whose intra-collection predecessors are all already scheduled:
1. **Collection locality:** Filter `same_coll = [i in ready | coll(i) == current_coll]`.
2. **Stage-family affinity (within `same_coll`):**
   - If `active_family` matches at least one `i in same_coll`, pick $\min(\text{same\_fam})$ (by smallest original occurrence index `i`).
   - Otherwise, pick $\min(\text{same\_coll}, \text{key}=i \mapsto (1 \text{ if family}(i) == \text{"RENAME"} \text{ else } 0,\; i))$.
3. **Collection switch / start (`same_coll` empty):** Pick $\min(\text{ready})$ (smallest original occurrence index, which preserves `first_seen` collection continuity because distinct collections share zero edges).

### 11.2 Two Equivalent Implementations of `P1`

- **Representation 1 — Explicit Full-DAG `P1`:** Builds all forward same-collection edges $i \to j$, initializes `in_deg`, maintains `ready`, and decrements `in_deg[nxt]` on `adj[chosen]`.
- **Representation 2 — Prefix-Ready `P1` (Graph-Free):** Groups per collection `L_c` preserving original occurrence indices `(orig_idx, op)`. To compute `ready` within the remaining unscheduled list `rem` of collection `c`: scan left-to-right maintaining `prefix_touched = set()`; occurrence $j$ is ready iff `Touch(j).isdisjoint(prefix_touched)`, **then ALWAYS add `Touch(j)` to `prefix_touched` across ALL earlier remaining occurrences in `rem` (`including blocked occurrences`)** so blocking propagates monotonically to every subsequent occurrence. Apply the identical priority key above to select the next occurrence. *(Note: distinct collection buckets share zero cross-collection edges.)*

### 11.3 Formal Proposition & Proof Outline: Explicit-DAG vs. Prefix-Ready `P1`

**Theorem (Representation Equivalence under Current 4-SCO Model):** For every valid occurrence sequence $S$ in the restricted 4-SCO model, explicit full-DAG `P1`, prefix-ready `P1`, and sparse per-field `P1` yield **identical `ready` sets at every step** and emit **the exact same scheduled occurrence sequence** (once indexed by `0..n-1` rather than Python `id(op)`).

**Proof Outline:**
1. *Exact Edge Equivalence:* For any two occurrences $i < j$ on collection $c$, `analyze_pair_dependency` emits directed edge $i \to j$ **if and only if** $Touch(i) \cap Touch(j) \neq \emptyset$ (every hazard category implies shared touched fields, and any shared touched field triggers either a named category or conservative `SCHEMA_COLLISION`).
2. *Ready-Set Equivalence Invariant:* Let $U \subseteq \{0, \dots, n-1\}$ be the set of remaining unscheduled occurrences at step $t$. In the explicit DAG, occurrence $j \in U$ (on collection $c$) satisfies `in_deg[j] == 0` iff no unscheduled predecessor $i \in U_c$ with $i < j$ has an edge to $j$, which by (1) holds iff:
   $$\forall i \in U_c \text{ with } i < j:\; Touch(i) \cap Touch(j) = \emptyset \iff Touch(j) \cap \Big(\bigcup_{i \in U_c,\; i < j} Touch(i)\Big) = \emptyset.$$
   This right-hand condition is the exact prefix-union condition checked by prefix-ready `P1` across ALL earlier remaining occurrences (`blocked or ready`) in $U_c$. Similarly, in the sparse consecutive-per-field graph, any $i < j$ on $f$ has a path through all intermediate touches $i \to k_1 \to \dots \to j$ on $f$, so if any earlier touch of $f$ remains in $U$, the immediate predecessor of $j$ on $f$ also remains in $U$, keeping `in_deg_sparse[j] > 0`.
3. *Step-by-Step Induction:* At step $0$, $U = \{0, \dots, n-1\}$ yields equal ready sets across all three representations. Assuming identical remaining sets $U_t$ and state `(current_coll, active_family)` at step $t$, all three compute the exact same `ready` set and apply the exact same deterministic minimum selection key, choosing identical occurrence `chosen` and entering identical $U_{t+1}$. $\blacksquare$

**Production & Audit Cross-Check (`audit-probes-167ed75d/schedule_probe.py` & Phase 3.2B `verify_phase3_2b_equivalence.py`):** Originally cross-checked across **`810` planner inputs** (`800` seeded random valid scripts + `10` fixed/demo scripts) in the standalone audit probes; reproduced in **Phase 3.2B** against the production implementations (`schedule_operations` vs. graph-free `schedule_operations_prefix_ready` via `compare_p1_representations` / `assert_p1_representations_equivalent`), confirming 8-level representation equivalence across `800` random scripts (`+ 10` fixed/demo scripts including `K1`, `K2`, `empty`), `3` aliasing cases, and all `24` blocked-middle permutations. *(Historical `schedule_probe.compare` retains `id(op)` indexing untouched; `scripts/verify_phase3_2b_equivalence.py` invokes its pure reference policy functions cleanly via an index-aware adapter.)*

**Explicit Proof Boundaries:** This equivalence theorem **ceases to hold** if future extensions introduce:
- read-only SCOs (where $R(op) \not\subseteq W(op)$ permits read-after-read commutation across operations touching a common field),
- expression reads outside `Touch(op)` (e.g., cross-field computed expressions referencing unmodeled fields),
- nested-path ancestry conflicts (`"user"` vs `"user.address"`),
- cross-collection dependencies or global multi-collection invariants/validators.

**Planner-Only Benchmarking Rule:** Because `explicit-DAG P1` (`P1Representation.EXPLICIT_DAG`) and `prefix-ready P1` (`P1Representation.PREFIX_READY`) are two representations of policy `P1`, Phase 3/4 instruments their planning times separately (`planner-only ablation`), asserts `P1RepresentationEquivalenceReport.plans_equivalent` (`assert_p1_representations_equivalent`), and **executes the resulting MongoDB plan once**.

---

## 12. `C4` — Simple Dependency-Preserving Greedy Scheduler (*Implemented in Phase 3.2B; Verified `C2` Fallback Orchestrator Active in Phase 3.2C*)

`C4` (**`C2`/`G2` + Rolling-Barrier Batch Flusher + Shared Stage Consolidation**) is preserved as a genuinely distinct greedy heuristic (`schedule_c4_rolling_barrier` in `src/scheduler.py`, `deque`-based with `0` DAG calls, `no` explicit ready frontier recomputation across batches, shared `consolidate_pipeline_stages` engine). When post-reorder logical schema revalidation rejects a reordered candidate (`SchemaValidationError` excluding `UnsupportedOperationError`/`ReorderedScheduleSchemaRejectionError`), `schedule_c4_rolling_barrier` and `schedule_operations_prefix_ready` (plus `schedule_operations(..., raise_on_revalidation_failure=True)`) explicitly raise `ReorderedScheduleSchemaRejectionError`, which production `build_execution_plan` (`src/execution_plans.py`) intercepts strictly to build a freshly reconstructed and verified `C2` fallback plan (`§14.2`). `C4`'s rolling-barrier priorities MUST NOT be altered solely to tune isolated `K1` or `K2` counterexamples.

### 12.1 Algorithm Specification (`C4`)

```text
ALGORITHM C4_ROLLING_BARRIER_GREEDY(initial_schema, indexed_occurrences S):
  1. Group S stably by collection into per-collection lists buckets[c] preserving original (orig_idx, op).
  2. For each collection c in first_seen order:
       work <- deque/index-cursor view over remaining (orig_idx, op) in buckets[c]
       reordered_c <- []
       While work is non-empty:
         seed_idx, seed_op <- work[0]
         target_fam <- family(seed_op)
         If target_fam == "RENAME":
           reordered_c.append((seed_idx, seed_op))
           work <- remaining items after index 0
           Continue
         batch <- [(seed_idx, seed_op)]
         deferred <- []
         blocked_fields <- set()   # Union of Touch(d) for all operations currently in deferred
         For (idx, op) in work[1:]:
           t_op <- Touch(op)
           If family(op) == target_fam and is_disjoint(t_op, blocked_fields):
             batch.append((idx, op))
           Else:
             deferred.append((idx, op))
             blocked_fields.update(t_op)
         reordered_c.extend(batch)
         work <- deferred
  3. Verify exact bijection of indices 0..n-1 + immutable original snapshot correspondence per index,
     and revalidate via LogicalSchemaValidator; apply the explicit pre-write fallback contract
     (Section 14.2: fallback to validated C2 if expected verification rejection occurs).
  4. Build fused pipeline per collection and apply shared consolidate_pipeline_stages (Section 13).
```

### 12.2 Structural Behavior Comparison (`C4` vs. `P1`)

- **Opposite Constructive Cases (`K1` vs. `K2`):**
  - `K1`: `[DEL d1, RENAME a->b, ADD x, CAST b]` -> `C4` emits `4` pipeline stages (`DEL d1`, `RENAME(2)`, merged `$set{x, b}`), beating current `P1` (`5` stages, because `P1` delays `RENAME` behind `ADD x`).
  - `K2`: `[RENAME a->b, ADD x, CAST b, RENAME c->d, ADD y, CAST d]` -> `P1` emits `5` stages (drains both `RENAME`s before merging all `4` `SET_ADD`s), beating `C4` (`6` stages).
- **Codex Synthetic Audit Comparison (`800` Seeded Valid Random Scripts):**
  Across `800` generated valid scripts evaluating planner output stage counts between `C4` and `P1`:
  - **`632` ties** (identical final stage count),
  - **`122` cases where `C4` emitted fewer pipeline stages**,
  - **`46` cases where `P1` emitted fewer pipeline stages**.
  - **Methodological Boundary:** These counts characterize structural planner outputs on one generator-specific synthetic audit sample **only**. They are **NOT** MongoDB execution runtime evidence, **NOT** evidence of real-world migration workload prevalence, and **NOT** proof of general superiority of either scheduler.

---

## 13. Operation Fusion and Shared Stage Consolidation (`C3`, `C4`, `P1`)

`C3`, `C4`, and `P1` invoke the identical `consolidate_pipeline_stages` pass over `OperationTranslation` stages produced by `build_fused_pipeline`:

1. **Protected Boundary:** Stages originating from `RENAME` have `is_protected=True` and never merge with adjacent stages.
2. **Disjoint `$unset` Merge:** Adjacent `$unset` stages merge into `{"$unset": u1 + u2}` iff `set(u1).isdisjoint(u2)`.
3. **Disjoint Independent `$addFields` / `$set` Merge:** Adjacent `$addFields`/`$set` stages merge into `{merged_op: merged_mapping}` (`"$addFields"` if both `$addFields`, else `"$set"`) iff $W_1 \cap W_2 = \emptyset$ and $W_1 \cap R_2 = \emptyset$ (where `extract_referenced_fields` ignores opaque `"$literal"` payloads and `"$$..."` system variables; no arbitrary expression rewrites are performed).
4. **Multi-Attribute Atomicity:** Multi-field `DeleteFeatureOp` / `CastAttrOp` translations stay atomic units (never partially split).
5. **Completed in Phase 3.2B — Incremental Mutable Accumulation (`Audit A6` / Complexity `E10` in [stage_consolidation.py](file:///C:/DBMS/mongodb-optimizer/src/stage_consolidation.py)):** Historical Phase 2.4/3.1 copied `{**m1, **m2}`, concatenated `u1 + u2`, and concatenated `left.source_kind + "+" + right.source_kind` at every merge step ($O(k^2)$ copying over $k$ merged stages). In **Phase 3.2B**, `_StageAccumulator` maintains mutable staging state directly and finalizes output buffers **once per emitted stage**:
   - incrementally updated **written field set (`written_fields: set[str]`)** ($O(1)$ per newly added key),
   - single-pass **read field extraction** (`right_reads` scanning only `right_mapping.values()` over AST nodes $S_{\text{expr}}$ before each merge),
   - mutable **stage content buffers** (`content_map: dict[str, Any]` for `$set`/`$addFields` updated in place, `unset_fields: list[str]` extended in place for `$unset`), finalized into fresh stage dicts once finished, and
   - mutable **provenance parts list** (`provenance_parts: list[str]`), joined once (`"+".join(...)`) per emitted stage into `ConsolidatedPipeline.stage_provenances` while recording intermediate `ConsolidationDecision.left_kind = acc.provenance_parts[-1]` (**latest contributor** in $O(1)$ rather than historical cumulative concatenation; confirmed no existing codebase consumer requires cumulative `left_kind`), and
   - **Overlap Diagnostic Sorting Qualification (`Phase 3.2R`):** While accepted stage merges avoid quadratic copying, **refused** overlapping comparisons (`sorted(self.written_fields.intersection(right_list))`, `sorted(self.written_fields.intersection(right_written))`, and `sorted(self.written_fields.intersection(right_reads))` in [stage_consolidation.py](file:///C:/DBMS/mongodb-optimizer/src/stage_consolidation.py)) sort each conflicting overlap field set $O_{\text{err}}$ in $O(|O_{\text{err}}| \log |O_{\text{err}}|)$ to format deterministic diagnostic messages, and `ConsolidationDecision`/`TaggedStage`/`ConsolidatedPipeline` block repeat `__init__` and mutation (`@_guard_frozen_dataclass_reinit`).
   - **Honest Complexity Statement:** Stage consolidation runtime is $O(n + F + S_{\text{expr}} + S_{\text{payload}} + \sum_{\text{refused}} |O_{\text{err}}| \log |O_{\text{err}}|)$, depending strictly on actual stage contents, touched-field mentions $F$, expression traversal size $S_{\text{expr}}$, literal payload size $S_{\text{payload}}$, and refused overlap diagnostics—never claiming pure linear time in SCO count $n$ alone when field widths and literal payloads are unbounded.

---

## 14. Error, Fallback, and Workload Feasibility Contracts

### 14.1 Error, Preflight, and Failure Matrix (Pre-Dispatch vs. Server Write)

| Failure Stage / Cause | Detection & Dispatch Boundary | Database State Guarantee |
| :--- | :--- | :--- |
| **Input, schema, or default validation error** (`SchemaValidationError`, `UnsupportedOperationError`, `FusionRejectionError`, `GroupingRejectionError`, `DependencyAnalysisError`) | Raised during validation/planning **before any migration write is issued** (`read-only collection/preflight metadata RPCs may occur where preflight checks precede failure, zero mutating writes`). | `0` migration writes dispatched; clean pre-migration DB state. |
| **Preflight collection-state read / empty-collection rejection** (`require_non_empty_collections` check) | Executes lightweight read RPCs (`find_one` / collection presence check) **before any migration write is dispatched** (tracked in `preflight_read_time_ms`). | `0` migration writes dispatched if preflight rejects (`K3` clean). |
| **Client BSON encoding or message-size error** (`InvalidDocument`, `OverflowError`, `RecursionError`, `DocumentTooLarge`, e.g. `8.5MB + 8.5MB` update command) | Raised inside Python/PyMongo **prior to wire dispatch of that specific failing command** (once recursive default validation runs upfront, most scalar/depth/NUL default bugs fail earlier during planning). | **Strictly command-scoped:** establishes `0` server modification *from that particular non-dispatched command* only—never generalized to prior already-committed commands in multi-command plans (`B1`/`B2`/multi-collection) or server write errors. |
| **Server-side MongoDB write error** (`$convert` `code 241`, `$expr`/schema validator `code 121`, `16 MB` persisted doc `code 10334`, `1,001` stages `code 7749501`) | Wrapped as `MigrationExecutionError(..., rolled_back=False)` / `FusionExecutionError` / `BulkWriteError`. Execution aborts immediately upon error. | **Non-atomic (`rolled_back=False`):** Prior committed collections/commands/documents/bulk sub-operations remain modified. Never attempt automatic retry/fallback after server write dispatch. *(Cited error codes are local `MongoDB 8.0.38` observations, not universal version guarantees.)* |

**Distinction Among MongoDB Size and Execution Limits:** Specifications and Phase 4 reports MUST distinguish:
1. **Maximum persisted BSON document size** (`16,777,216` bytes / `16 MB` on MongoDB `8.0.38` for the final document—NOT a universal upper bound on transient intermediate pipeline documents, as `9MB + 9MB` with trailing `$unset` succeeded locally despite ~18 MB intermediate stage state!).
2. **BSON command encoding limit** (`DocumentTooLarge` client-side on single command object serialization, e.g., `8.5MB + 8.5MB`).
3. **Wire message size limit** (`maxMessageSizeBytes = 48,000,000` bytes / `48 MB`).
4. **Write batch count limit** (`maxWriteBatchSize = 100,000` operations per `bulk_write` wire `update` RPC before driver splitting).
5. **Aggregation pipeline stage ceiling** (`1,000` stages succeeded vs `1,001` rejected with local code `7749501`).

### 14.2 Expected Pre-Write Fallback Contract (`C4` & `P1`), Independent Policy Gate, Request-Bound Rejection Lifecycle & Trust Boundaries (*Independently Release-Approved in Phase 3.2R; Reused Without Regression in Phase 3.4A*)

1. **Accepted vs. Unaccepted Candidate Plans (`F1` — Weakref Exact-Identity Admission Registry) & Mandatory Independent Policy Gate (`Blocker A`):**
   - **Mandatory Graph-Free Independent Policy Check ([policy_check.py](file:///C:/DBMS/mongodb-optimizer/src/policy_check.py)):** Prior to entering post-reorder fallback authorization inside `_revalidate_reordered_candidate` ([scheduler.py](file:///C:/DBMS/mongodb-optimizer/src/scheduler.py)) **and** prior to registering any `C4`/`P1` candidate inside `build_execution_plan` ([execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py)), `verify_candidate_policy_independently` validates the candidate schedule against **independently retained `trusted_occurrences`** (`0..n-1`):
     - Derives consolidation stage families directly from authoritative `OperationSnapshot.operation_kind` (`independent_stage_family`, never reusing `scheduler._consolidation_family`),
     - Extracts and cross-checks field touches directly from `OperationSnapshot` + `validate_sco_scope` + `compute_footprint` (`independent_touched_fields`),
     - Enforces exact index permutation, raw `OperationSnapshot` equality, resolved default correspondence (`verify_occurrence_sequence`), and graph-free intra-collection dependency preservation (`verify_dependency_order_graph_free`),
     - Independently computes and asserts exact `C4` rolling-barrier (`deque`) or shared graph-free `P1` (`prefix_touched` blocked-middle propagation + `(same_family, RENAME_last, smallest_orig_idx)`) policy adherence (`0` extra DAGs across `C4`, `P1(prefix_ready)`, and `P1(explicit_dag)`),
     - Verifies result class/representation correspondence and final logical schema agreement (`_assert_frozen_schemas_equal`).
     - Any dependency-preserving yet off-policy candidate raises `DependencyAnalysisError` / `PlanIntegrityError` immediately with `0` fallback reconstruction calls, `0` registration, and `0` MongoDB writes.
   - **Weakref Exact-Identity Admission (`_ACCEPTED_PLAN_RECORDS`):** Only `build_execution_plan` admits verified `ReusableExecutionPlan` instances into `_ACCEPTED_PLAN_RECORDS` (`dict[int, tuple[weakref.ref[ReusableExecutionPlan], _AcceptedPlanRecord]]`), strictly *after* internal verification (`_verify_execution_plan_impl`) succeeds (failed builds register nothing). Lookup matches exact live object identity (`ref() is plan` and `record.matches_plan(plan)`), avoiding `WeakKeyDictionary` structural `==` collisions on `dataclasses.replace` copies, defending against stale `id()` reuse via weakref cleanup callbacks, and preventing strong-reference leaks.
   - **Diagnostic Verification vs. Execution Admission:** Public diagnostic `verify_execution_plan(..., require_accepted=False)` / `plan.verify()` checks plan invariants (and optionally `verify_policy_schedule=True` via the independent policy checker) *without* admitting external/copied plans into `_ACCEPTED_PLAN_RECORDS`. All public dispatch paths (`execute_execution_plan`, `ExecutionPlanExecutor.execute_plan`, `OrderedBulkExecutor.execute_plan`) enforce `require_accepted=True`, rejecting copied, structurally equal external, or off-policy candidate instances with `PlanIntegrityError` (`0` MongoDB writes), while keeping genuinely accepted plans reusable across repeated executions with `0` scheduler or DAG rebuilds.
2. **Request-Bound Planning Attempt Context, Rejection-Evidence Lifecycle & Narrow Boundary (`F2`–`F3` + `Blocker B`):**
   - **Per-Invocation `PlanningAttemptContext` (`ContextVar` Lifecycle):** Each `build_execution_plan` call allocates a unique `attempt_id` (`PlanningAttemptContext`) binding `attempt_id`, `requested_config`, `requested_scheduler_representation`, `expected_config_label`, `canonical_schema_signature(initial_schema)` (including `db.name`, collections, fields, and declared types), `expected_final_schema_signature`, and immutable `trusted_occurrences` (`occurrence_tuples_equal` enforcing exact raw `OperationSnapshot` and raw typed `resolved_default_value` BSON equality). `planning_attempt_scope` activates the context via `contextvars.ContextVar` and guarantees cleanup in `finally` (restoring outer attempts cleanly on nested calls and calling `_purge_attempt_rejections(attempt_id)` so unconsumed tokens cannot outlive the originating invocation).
   - **Evidence Issuance & Rejection Conditions:** Fallback to `C2` is permitted **only** when (i) an active `PlanningAttemptContext` is live (`standalone` public scheduler invocations with `active_attempt is None` raise `ReorderedScheduleSchemaRejectionError` cleanly without minting production tokens), (ii) the candidate first passes mandatory permutation, provenance, dependency, context correspondence, and exact-policy verification (`PolicyVerificationEvidence`), (iii) the actual post-reorder `validate_and_apply_sequence` call inside `_revalidate_reordered_candidate` raises an authentic `SchemaValidationError` (excluding `UnsupportedOperationError`, `ReorderedScheduleSchemaRejectionError`, `DependencyAnalysisError`, `PlanIntegrityError`), minting a one-shot `_AuthenticRevalidationRejection` token bound to `(attempt_id, config, rep, config_label, initial_schema_signature, expected_final_schema_signature, trusted_occurrences, rejected_candidate_occurrences, policy_evidence, error_type, error_message)`, and (iv) `_consume_authentic_revalidation_rejection` verifies and consumes every field before `C2` reconstruction. All of the following abort cleanly with `PlanIntegrityError` (`0` `stable_group_by_collection` calls, `0` writes):
     - rejections captured from standalone scheduler calls,
     - rejections transferred from another request (even with identical operation count),
     - rejections transferred across separate planning attempts even with identical operation contents,
     - swapped initial/final schemas (`db.name`), configurations, representations, or candidates,
     - repeated consumption of a previously consumed (or mismatch-invalidated) rejection,
     - early `ReorderedScheduleSchemaRejectionError` throws before `_revalidate_reordered_candidate`, and
     - strict `P1(explicit_dag)` `ScheduleResult(fell_back_to_original=True)` returns (`raise_on_revalidation_failure=False` retained solely for historical Phase 2.4 `A–E` compatibility).
   - **Authenticated Fallback Provenance (`_GenuineFallbackEvidence`):** Accepted `C2` fallback records bind `_GenuineFallbackEvidence` (capturing `attempt_id`, `requested_config`, `requested_scheduler_representation`, `fallback_reason`, and `_AuthenticRevalidationRejection`) onto `_AcceptedPlanRecord`. Consequently, **both** `execute_execution_plan` and diagnostic `verify_execution_plan` (`verify_policy_schedule=True` or `False`) reject fabricated or copied fallback plans immediately, while genuine accepted fallback plans remain reusable without re-running fault-injected validators.
   - **Theoretical Reachability vs. Controlled Testing:** Under the conservative dependency-preserving model, valid reordered scripts preserve logical schema validity, so expected fallback is unreachable on uncorrupted valid workloads and is exercised strictly via controlled fault injection at `_revalidate_reordered_candidate`.
3. **Fresh Verified `C2` Fallback Reconstruction (`src/execution_plans.py`):**
   - Discard the rejected candidate schedule, any derived DAG counts (`dag_node_count = 0`, `dag_edge_count = 0`), and never derive fallback commands from the rejected optimizer schedule.
   - Reconstruct a fresh **unconsolidated** `C2` (`stable_group_by_collection(..., order_mode="first_seen")`) plan directly from the independently retained `trusted_occurrences` and `frozen_initial.to_logical_schema()`.
   - Verify occurrence permutation/provenance, graph-free dependency ordering, final schema, canonical wire BSON commands, accounting, and fallback metadata (`_verify_execution_plan_impl`) before registering and returning **only** that accepted plan.
   - Record unambiguous requested-vs-actual metadata across `ReusableExecutionPlan` and `ExecutedPlanResult`:
     - `requested_config` (`C4` or `P1`), `actual_config` (`C2`),
     - `requested_scheduler_representation` (`None` for `C4`; `"explicit_dag"` / `"prefix_ready"` for `P1`),
     - `scheduler_representation` (strictly `None` when `actual_config != P1` so emitted `C2` commands cannot be misread as `P1` output),
     - `fallback_used = True`,
     - `fallback_reason` (canonical prefix `reordered_schedule_schema_revalidation_rejected[<config_label>]: <reason>`),
     - `actual_emitted_occurrence_indices` (matching `C2` `first_seen` grouping order),
     - `PlanAccounting` describing **actual `C2` execution** (`aggregation_stages_eliminated == 0`, `dag_node_count == 0`, `dag_edge_count == 0`).
   - If `C2` fallback validation or execution fails (`GroupingRejectionError` / `PlanExecutionError`), **abort loudly**—never cascade to `B1` and never execute alternative fallback plans automatically.
   - **Never attribute fallback runs as successful optimizer speedups** of `C4` or `P1` (`exclude from ordinary optimizer performance wins` and report fallback counts separately in §20).
4. **Ordinary Python API Trust Boundary & Nested Immutability (`F4`):**
   - `ConsolidationDecision`, `TaggedStage`, `ConsolidatedPipeline`, `ClientCallExecutionRecord`, `ExecutedPlanResult`, and `P1RepresentationEquivalenceReport` are guarded with `@_guard_frozen_dataclass_reinit` (blocking repeat `__init__`, attribute assignment, and deletion), and `FrozenUpdateEntry.__post_init__` enforces exact `type(dec) is ConsolidationDecision`.
   - **Trust Boundary Qualification:** Admission registries, fallback provenance records, and frozen-dataclass guards enforce strict contracts across **ordinary public Python API usage**. As an in-process Python library, these guarantees do **not** defend against deliberate CPython interpreter/bytecode/private-global tampering (e.g., `object.__setattr__`, direct stack/frame mutation, or mutating module-private registries).
5. **Invariant Violations, Schema Drift, & No Post-Write Retry:** Original input validation, occurrence bijection, snapshot equality, dependency checks, schema drift checks (`_verify_reordered_schema_matches` raising `DependencyAnalysisError`), command derivation, and internal verification execute outside the fallback catch handler. Fallback is **strictly pre-write**: runtime write failures raise `PlanExecutionError(..., rolled_back=False)` and abort without retry or cascading fallback.

### 14.3 Workload Feasibility & Server-Limit Handling Policy

1. **Naturally Executable Primary Suite:** All primary paired Phase 4 workloads MUST be naturally executable across all seven active configurations (`B1..P1`) within MongoDB limits without special-case splitting.
2. **Boundary / Excluded Workloads Reported Separately:** Workloads exceeding server constraints (stage count, document/command size, validator rejection) are logged cleanly in a separate boundary-feasibility register rather than omitted silently.
3. **No Artificial Stage Cap or Asymmetric Partitioning:** No artificial stage ceiling below server constraints may be imposed, and no single configuration may receive special chunking/partitioning logic creating an unfair structural or timing advantage.
4. **Uniform Policy if Partitioning Is Later Studied:** Should batch chunking for oversized scripts ever be studied separately, it MUST apply one shared, order-preserving policy at **whole-SCO boundaries** across all pipeline configurations and record every extra client call, wire command, update entry, and pipeline stage incurred.

---

## 15. Formal Correctness Argument (Separated Abstract Theorem & Concrete Corollary)

### 15.1 Theorem 15.1 — Abstract Semantic Equivalence Theorem

**Statement:** Let $S = [(0, op_0), \dots, (n-1, op_{n-1})]$ be a finite sequence of identified SCO occurrences valid against initial logical schema $\Sigma^{(0)}$ within the restricted top-level 4-SCO scope, operating on an abstract initial state $D^{(0)}$ whose values satisfy clean `$convert` admissibility (zero conversion errors). Let $\pi(S)$ be any schedule produced by `B1`, `B2`, `C1`, `C2`, `C3`, `C4`, or `P1` that preserves the relative order of every pair of occurrences $(e_i, e_j)$ ($i < j$) targeting the same collection and sharing any field ($Touch(e_i) \cap Touch(e_j) \neq \emptyset$). Then:
1. $\pi(S)$ is valid against $\Sigma^{(0)}$ and produces the identical final logical schema $\Sigma_{\pi} = \Sigma_{S}$, and
2. Applying the Section 4.3 translations and Section 13 shared stage consolidation rules yields a final abstract document map $D_{\pi}$ satisfying:

$$(\Sigma_\pi, D_\pi) \;\equiv_{\text{final}}\; (\Sigma_S, D_S)$$

with identical document counts, `_id`s, field presence sets, scalar values, BSON type tags, array orders, embedded-document key orders, and exact preservation of all untouched physical fields.

**Proof Outline:**
1. *Permutation Equivalence (`B2`, `C1`, `C2`, `C4`, `P1`):* Any collection-preserving / dependency-preserving permutation $\pi(S)$ decomposes into finite adjacent commuting swaps across distinct collections (`Section 7.1`) or disjoint-touch same-collection pairs (`Section 7.2`), preserving both $\delta_\Sigma$ and all physical document fields outside root key serialization order.
2. *Single-Collection Translation & Composition (`C1`–`P1`):* Under non-empty clean domain, each per-SCO translation preserves exact per-document behavior of its abstract transition (including missing vs. `Null` handling in `RENAME` and `$literal` in `ADD`), and pipeline stage sequencing composes per-document transitions inductively across runs.
3. *Consolidation Equivalence (`C3`, `C4`, `P1`):* Disjoint `$unset` merging removes identical key sets ($(\mu \setminus U_1) \setminus U_2 = \mu \setminus (U_1 \cup U_2)$). Disjoint `$addFields`/`$set` merging with $W_1 \cap W_2 = \emptyset$ and $W_1 \cap R_2 = \emptyset$ guarantees expressions in stage 2 read unmodified pre-stage-1 inputs on $R_2$ ($E_2(\mu_1) = E_2(\mu)$) and write disjoint targets $W_2$, matching parallel `$set` semantics cleanly while leaving protected `RENAME` boundaries intact. $\blacksquare$

### 15.2 Corollary 15.2 — Conditional Concrete MongoDB Execution Corollary

**Statement:** Given a valid sequence $S$, suppose concrete plans $\Pi_1, \Pi_2$ (drawn from `{B1, B2, C1, C2, C3, C4, P1}` for the same initial admissible MongoDB database $D^{(0)}$ with $\ge 1$ document per target collection and exclusive single-writer execution):
1. are both syntactically and structurally legal for the evaluated MongoDB server instance,
2. encode cleanly within client/wire/document BSON limits,
3. satisfy all deployed collection validators, index/unique constraints, and server limits, and
4. **both complete successfully without runtime write/conversion/network abort**.

Then executing $\Pi_1$ and $\Pi_2$ produces final persisted database states satisfying the Section 3.3 recursive BSON equivalence oracle ($\equiv_{\text{final}}$). Conversely, logical schema validity does **not** guarantee conditions (1)–(4), and failure-state, rollback, or transactional equivalence is explicitly **excluded**.

### 15.3 Local MongoDB `8.0.38` Execution Boundary Evidence (*Observed Local Findings, Not Universal Theorems*)

Empirically observed locally on standalone MongoDB Community Server `8.0.38` + PyMongo `4.20.2`:
- **Pipeline Length Boundary (`probe_limits.py`):** An `update_many` pipeline with `1,000` `$set` stages succeeded locally; `1,001` stages was rejected locally with `WriteError` code `7749501` (`"Pipeline length must be no longer than 1000 stages."`).
- **Collection Validator Boundary (`probe_audit_checks.py`):** Under an `$expr` validator requiring fields `x` and `y` to be jointly present or jointly missing, sequential `ADD x` failed (`WriteError` code `121`: `"Document failed validation"`), whereas merged `$addFields: {x: 1, y: 2}` succeeded locally.
- **Size-Boundary Ordering Probe (`probe_audit_checks.py`, `probe_size_boundary.py`):** On a document containing a `9 MB` `old_big` field executing independent `ADD new_big(9 MB)` and `DELETE old_big`:
  - Sequential two-command `[ADD 9MB, DELETE old_big]` failed at write boundary 1 (`WriteError` code `10334`: `BSONObj size: 18874410`),
  - Reordered `[DELETE old_big, ADD 9MB]` succeeded (`~9 MB`), and
  - Single fused pipeline `[{"$addFields": {"new_big": 9MB}}, {"$unset": ["old_big"]}]` also succeeded locally (`9 MB` persisted final doc despite `~18 MB` transient intermediate stage).
  - Separately, combining two `8.5 MB` `ADD` literals in a single `update_many` command failed client-side (`DocumentTooLarge: update command document too large`), whereas sequentially issuing two `8.5 MB` commands reached the server and failed on doc size (`code 10334`).

---

## 16. Counterexample Analysis and Audited Phase 3.1/3.1R Resolutions

| ID | Construction / Test Case | Observed Behavior & Technical Lesson |
| :--- | :--- | :--- |
| **K1** | `[DEL d1, RENAME a->b, ADD x, CAST b]` | `C4` emits **`4`** pipeline stages vs. **`5`** in `P1` (due to `P1`'s `1 if RENAME else 0` family-switch delay). |
| **K2** | `[RENAME a->b, ADD x, CAST b, RENAME c->d, ADD y, CAST d]` | `P1` emits **`5`** pipeline stages vs. **`6`** in `C4` (`P1` drains both ready `RENAME`s together). |
| **K3** | `[ADD a(1), ADD b(2)]` on 0-doc collection (`require_non_empty=False`) | `B1`/`B2` `upsert=True` inserts `1` doc; multi-op fused pipelines (`upsert=False`) leave `0` docs. |
| **K4** | `CAST v("3.9") -> Double -> Int` vs `Int -> Double` | Distinct-target casts are non-commutative, illustrating **operation-order-dependent conversion results OR success-vs-failure divergence** (not two guaranteed successes: `"3.9"->Double->Int` yields `Int32(3)` whereas `"3.9"->Int->Double` fails on MongoDB with `code 241`). |
| **K5** | **Corrected Default Audit:** `LIST([2**40])` vs `LIST([2**63])`, `MAP({"a\x00b": 1})`, `bson.Int64(1)` on `Integer` `ADD`, explicit `None` vs non-`None` `Timestamp`, cyclic list, mutable default mutation | **Resolved in Phase 3.1 (`Audit A5` in `types.py`):** `2**40` inside `LIST`/`MAP` is valid BSON `Int64`; `2**63`, `\x00`/invalid-UTF-8 map keys, top-level `bson.Int64(1)` or `bool` on declared `Int32`, unordered Python `set`/`tuple` for `SET`/`TUPLE`, cyclic containers, and `depth > 32` are rejected cleanly, while `FrozenBsonArray`/`FrozenBsonMap` deep snapshots isolate defaults against post-validation mutation; explicit `None` on `Timestamp` `ADD` remains allowed (`null`) while `OMITTED` and non-`None` `Timestamp` raise `ValueError`. |
| **K6** | Doc `{_id: "d", dst: "keep"}` (missing `src`) under `RENAME(src, dst)` | **Resolved in Phase 3.1 (`Audit A1`):** `compute_footprint` sets $R(\text{RENAME}) = \{src, dst\}$, reflecting stage-0 reads of `$dst` when `$src` is missing. |
| **K7** | `1,001` `$set` stages (`probe_limits.py`) | Local `8.0.38` rejects at `1,001` (`code 7749501`), succeeds at `1,000`. |
| **K8** | `[{"$redact": "$$KEEP"}]` in `update_many` | Local `8.0.38` rejects (`code 72`); only `$addFields`/`$set`, `$project`/`$unset`, `$replaceRoot`/`$replaceWith` work in update pipelines. |
| **K9** | `[ADD new_f(1), DELETE exist_f, ADD exist_f(2)]` + invalid `$convert` | Top-level BSON key serialization order and partial non-atomic failure counts differ from `B1`. |
| **K10** | Reusing the same frozen Python op instance (`[reused, Add, reused]` or `[cast_a, cast_a]`, probed separately from the `800` random non-aliased trials) | **Resolved in Phase 3.1 (`Audit A3` / `occurrences.py`):** Replaced `id(op)` keying across `dependency.py`, `grouping.py`, `scheduler.py`, `fusion_feasibility.py`, `executor.py`, and `feasibility_configs.py` with `IndexedOccurrence(0..n-1)` + `OperationSnapshot` verification and `collections.deque.popleft()`. |
| **K11** | `$expr` collection validator (`K11a`) & `9 MB` existing field + `[ADD 9MB, DEL old_big]` (`K11b`) | Empirically shows valid SCO scripts can diverge cleanly in concrete server pass/fail behavior (`code 121`, `code 10334`, `DocumentTooLarge`) even when transient pipeline intermediates (`~18 MB`) stay below final persisted output (`9 MB`). |

*Evidence-Set Separation Note:* The **`63` frozen Phase 2.4 pytest tests**, the **`810` Codex planner cross-check inputs** (`800` seeded random scripts + `10` fixed/demo scripts in `schedule_probe.py`), the **Codex Phase 3.1 independent audit baseline (`76` tests in `3.59s` + probes exposing `F1–F7`)**, the **Phase 3.1R remediation baselines (`88` initial / `93` post-patch tests)**, the **Phase 3.2A baseline (`101` tests)**, the **Phase 3.2B baseline (`107` tests + `verify_phase3_2b_equivalence.py` + `planner.py`)**, the **Phase 3.2C baseline (`113` tests + `76` consolidation checks + `100` scheduler checks)**, the **Phase 3.2R initial baseline (`122` tests)**, and the **Phase 3.2R Final Release Patch verification baseline (`127` tests: `75` unit + `52` live integration + `verify_phase_3_2r_patch.py`)** are distinct evidence sets and are reported separately (`feasibility_configs.py` historical `A–E` vs. `execution_plans.py` production `B1..P1`).

### Phase 3.1 – Phase 3.4A Foundations vs. Deferred Roadmap (`Phase 3.4B–5`)

- **Completed in Phase 3.1 (Foundation Hardening & BSON Oracle):**
  1. **Occurrence Identity & Acyclicity Queue (`Audit A3` / `K10`):** Indexed occurrences (`0..n-1`) without `id(op)`, `collections.deque.popleft()` in `_verify_acyclic`, and loud invariant checks outside scheduler fallback `except`.
  2. **`RENAME` Read Set (`Audit A1` / `K6`):** `read_set = frozenset({src, dst})` in `compute_footprint` and aligned `tests/test_reordering_unit.py:51`.
  3. **Unified Identifier/Scope Validation & Snapshot Intake (`Task D`):** Single-source-of-truth helpers (`validate_collection_name`, `validate_top_level_field_name`, `validate_distinct_attribute_list`, `validate_sco_scope`, `LogicalSchemaValidator.validate_and_snapshot_sequence`) shared across `schema.py`, `fusion_feasibility.py`, and `generator.py`.
  4. **Default Validation (`Audit A5` / `K5`):** Strict `type(v) is int` for top-level `Int32`, explicit-`None`-only `Timestamp` `ADD`, ordered-`list` `SET`/`LIST`/`TUPLE`, recursive $\mathcal{V}_{\text{adm}}$, and `FrozenBsonArray`/`FrozenBsonMap` in `src/types.py`.
- **Remediated in Phase 3.1R (`F1–F7` Targeted Correctness Fixes):**
  1. **`F1` Provenance Separation:** `OperationSnapshot` retains exact raw caller provenance while `IndexedOccurrence` computes/verifies `resolved_default_value` (`to_execution_operation()`) separately (`schema.py`, `occurrences.py`, `dependency.py`).
  2. **`F2` Trusted Input & Scheduler Verification:** `feasibility_configs.py` retains independent `trusted_occurrences`/`trusted_graph` and rebuilds/wire-verifies batches internally prior to dispatch without replacing `trusted_graph` with scheduler metadata.
  3. **`F3` Complete-State Coverage & `F7` Schema Pair/Iterator Contracts:** `bson_equivalence.py` enforces unified initial/final/schema/`target_collections` domains and full unprojected schema equality in strict mode (never allowing `target_collections` projection or absent target collections to report `complete_migration_verified=True`), treats absent `touched_fields_by_coll` entries as empty sets, enforces paired schemas, materializes iterator targets once, and keeps weaker/scoped `require_complete_verification=False` comparisons explicitly non-complete (`complete_migration_verified=False`).
  4. **`F4` Raw BSON Wire Authoritativeness:** `bson_equivalence.py` scans & decodes `RawBSONDocument` bytes directly via `decode_raw_bson_document`, preserving `{"$ref": ..., "$id": ...}` as ordered `dict`, validating and stripping the 4-byte `<i` inner length prefix on `Binary` subtype `2`, supporting the full signed 64-bit `UTC Datetime` ms range (`datetime` + `bson.datetime_ms.DatetimeMS` without float precision loss while keeping `ADD ATTR` $\mathcal{V}_{\text{adm}}$ unchanged), and rejecting excluded BSON tags (`0x06`, `0x0e`, etc.) before lossy decoding.
  5. **`F5` Snapshot Immutability & `F6` Declared-Type Unification:** Immutable `_Frozen*` holders (blocking repeat `__init__` and `__delattr__` across `_Frozen*`, `FrozenBsonArray`, `FrozenBsonMap`, `OperationSnapshot`, and `IndexedOccurrence`) with detached BSON accessors, cycle-guarded `thaw_bson_value`, tuple-copied metadata, intake re-canonicalization, exact `type(v)` non-coercing raw snapshots, and upfront `validate_declared_add_type`/`validate_cast_target_type` across all entry points.
- **Completed in Phase 3.2A (Immutable Execution Plans & `B2` Ordered Bulk):**
  - Implemented immutable schema/command plan architecture ([execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py)): `FrozenLogicalSchema`, `FrozenUpdateEntry` (canonical wire BSON `bytes` detaching fresh payloads), `ClientCallGroup`, `PlanAccounting`, `ReusableExecutionPlan` (ready metadata for `scheduler_representation`/`fallback_*`), `build_execution_plan`, `verify_execution_plan`, `execute_execution_plan`, `ExecutionPlanExecutor`.
  - Implemented `MigrationConfig.B2` (`build_b2_execution_plan`, `execute_b2_migration`, `OrderedBulkExecutor`, `partition_contiguous_runs`) over maximal contiguous runs (`ordered=True`, native modifiers = `0` aggregation stages, fail-fast abort without fallback or rollback).
- **Completed in Phase 3.2B (`Audit A6`, `C4`, `Prefix-Ready P1`, & 8-Level `P1` Equivalence):**
  - Resolved **`Audit A6`** in [stage_consolidation.py](file:///C:/DBMS/mongodb-optimizer/src/stage_consolidation.py) via `_StageAccumulator`, adding `ConsolidatedPipeline.stage_provenances` (`"+".join(...)` once per emitted stage) and $O(1)$ `ConsolidationDecision.left_kind`, verified differentially against the pre-refactor reference.
  - Implemented graph-free rolling-barrier **`C4`** (`schedule_c4_rolling_barrier`, `C4ScheduleResult`, `ReorderedScheduleSchemaRejectionError`) and graph-free **`prefix-ready P1`** (`schedule_operations_prefix_ready`, `PrefixReadyScheduleResult`, `P1Representation`, optional `record_ready_sets=False` default) in [scheduler.py](file:///C:/DBMS/mongodb-optimizer/src/scheduler.py).
  - Integrated `MigrationConfig.C4`, `build_c4_execution_plan`, `execute_c4_migration`, `P1Representation` routing (`build_p1_execution_plan`, `execute_p1_migration`), and `compare_p1_representations` / `assert_p1_representations_equivalent` (`P1RepresentationEquivalenceReport`) into [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py), along with order-independent canonical `FrozenLogicalSchema` / `FrozenLogicalCollection` equality/hashing and database identity enforcement in `_assert_frozen_schemas_equal`.
- **Completed in Phase 3.2C & Hardened in Phase 3.2R (`Unified 7-Config Orchestration, Execution-Plan Trust, Fallback Provenance & Dataclass Immutability`):**
  - **Phase 3.2C:** Unified seven-configuration (`B1..P1`) public workflow via `ExecutionPlanExecutor`, `execute_migration`, `build_execution_plan`, `verify_execution_plan`, and `execute_execution_plan`, exposing accepted-plan & fallback metadata on `ExecutedPlanResult`, separated `requested_scheduler_representation` vs `scheduler_representation`, introduced canonical `FALLBACK_REASON_PREFIX`, enforced unconditional `expected_database_name=db.name` and optional `expected_config`/`expected_p1_representation`/`dag_edge_count` checks, and ensured fail-fast post-write abort (`PlanExecutionError(..., rolled_back=False)`).
  - **Phase 3.2R (`F1–F4` Audit Remediation across `execution_plans.py`, `scheduler.py`, `stage_consolidation.py`):**
    - **`F1` Accepted-Plan Registry:** Weakref-bound exact-identity admission (`_ACCEPTED_PLAN_RECORDS` keying by `id(plan)` + `weakref.ref` + `ref() is plan` + `matches_plan`, registered strictly after `_verify_execution_plan_impl`), so copied/external/off-policy plans fail dispatch (`require_accepted=True`), diagnostic `verify_execution_plan` never grants admission, and genuinely accepted plans remain GC-clean and reusable across repeated executions with `0` scheduler/DAG rebuilds.
    - **`F2` Authenticated Fallback Provenance:** `_GenuineFallbackEvidence` binds authentic post-reorder revalidation provenance onto `_AcceptedPlanRecord`, causing BOTH `execute_execution_plan` and diagnostic `verify_execution_plan(..., verify_policy_schedule=True|False)` to reject fabricated or copied fallback metadata while keeping genuine fallback plans reusable without re-running fault validators.
    - **`F3` Narrow Fallback Origin:** `_revalidate_reordered_candidate` (`_REVALIDATION_REJECTIONS`) mints one-shot boundary tokens strictly for post-invariant `SchemaValidationError`; early `ReorderedScheduleSchemaRejectionError` raises and strict `P1(explicit_dag)` `ScheduleResult(fell_back_to_original=True)` returns abort with `PlanIntegrityError` (`0` `C2` grouping calls, `0` writes), preserving `raise_on_revalidation_failure=False` solely for historical Phase 2.4 `A–E` compatibility.
    - **`F4` Nested & Plan/Result Dataclass Immutability:** Added `@_guard_frozen_dataclass_reinit` to `ConsolidationDecision`, `TaggedStage`, `ConsolidatedPipeline`, `ClientCallExecutionRecord`, `ExecutedPlanResult`, and `P1RepresentationEquivalenceReport`, plus exact `type(dec) is ConsolidationDecision` enforcement in `FrozenUpdateEntry.__post_init__` (within the ordinary public Python API trust boundary), alongside qualified complexity (`sorted(...)` on refused overlap diagnostics and $O(r \cdot |\Sigma|)$ per-run schema copies) and exact `planning_time_ms` boundary documentation (`§17.2`).
- **Phase 3.2R + Final Release Patch (`Completed — Independently Release-Approved`):** Closed execution-plan trust, independent exact-policy gate, attempt-bound fallback provenance, and nested dataclass immutability (`C:\DBMS\audit32r-e934\release.py`, `127` pytest tests passed).
- **Phase 3.3 (`Completed`):** Executed comprehensive 7-configuration correctness verification over the unmodified Phase 3.2 production core (`src/*.py`) across `26` deterministic matrix workloads (`D01–D26`), `20` deterministic seeded workloads (`S01–S20`, seeds `3301–3320`), and `49` negative/boundary checks (`N01–N12`: `33` expected invalid-input rejections + `13` runtime/server-limit boundary checks + `3` explicitly marked `fault_injected` pre-write `C2` fallbacks), with `322/322` complete-state independent + `B1` passes, `46/46` `P1` 8-level representation equivalence passes, `0` unexpected failures, and `178/178` passing pytest tests archived in `results/phase_3_3_*`.
- **Phase 3.4A (`Completed`):** Delivered `Audit A8` complete single-build planning timing (`measure_plan_build` / `PlannedBuildMeasurement`), single-DAG `P1(explicit_dag)`, separated `planning_time_ms` / `preflight_read_time_ms` / `execution_time_ms` / `end_to_end_time_ms` (`MeasuredMigrationResult`), direct non-replanning dispatch (`_verify_accepted_plan_for_dispatch`, fixed `w >= 1` acknowledged write concern, no `skip_validation`), and partial execution failure detail capture on `PlanExecutionError`.
- **Phase 3.4B (`Completed — Awaiting Focused Independent Measurement Verification`):** Implemented reproducible workload generator (`benchmarks/workload_generator.py`, families `A..H` + `K1/K2`, type-preserving `.bson` artifacts, full conflict-DAG dependency density outside timing), lightweight scoped `CommandListener` 13-metric telemetry (`benchmarks/telemetry.py`, separating `ok: 1` command replies from `writeErrors` / `writeConcernErrors` / `ordered=True` unattempted trailing entries plus separate size-1 initial-state `explain("executionStats")`), and automated 7-config `BenchmarkRunner` (`benchmarks/runner.py`, `scripts/run_benchmarks.py`).
  - **Phase 4:** Preliminary pilot calibration, **`Document 09 — Experimental Design`**, and formal controlled experiments.
  - **Phase 5:** Conference paper writing (`related work`, empirical results, limitations). *(GUI remains optional; extra SCO types out of scope.)*

---

## 17. MongoDB 8.0.38 Constraints, Clean Timing Architecture, and Strict Metric Separation

### 17.1 Verified Local Server Thresholds & Diagnostic Visibility

- **Permitted Update Pipeline Stages:** `$addFields` (`$set`), `$project` (`$unset`), `$replaceRoot` (`$replaceWith`).
- **Observed Local Thresholds (`8.0.38`):** `1,000`-stage pipeline limit (`code 7749501` at `1,001`), `maxBsonObjectSize = 16,777,216` bytes (`16 MB`), `maxMessageSizeBytes = 48,000,000` bytes (`48 MB`), `maxWriteBatchSize = 100,000`. *(Local environment observations only.)*
- **`explain("update")` Limitation:** `db.command({"explain": {"update": ...}, "verbosity": "executionStats"})` returns scan/modification cursor estimates (`UPDATE -> COLLSCAN`, `totalDocsExamined`, `nWouldModify`) without revealing internal lowered pipeline stages. Furthermore, MongoDB `8.0.38` rejects multi-entry `updates` arrays in `explain` with `code 16` (`'explained write batches must be of size 1'`), so diagnostic `explain` executes **per individual `FrozenUpdateEntry`** (`size 1`) **against the unmutated initial dataset** (earlier entries do not persist state between explained calls; `explain_scope="per_entry_initial_state_dry_run"`). **`explain_n_would_modify` and `explain_total_docs_examined` are per-entry initial-state dry-run diagnostics only—NEVER actual persisted modification counts or live multi-step execution scan counts**, and whether external stage reduction affects execution cost remains an unresolved empirical Phase 4 timing question.

### 17.2 Phase 3.4A + 3.4B + 3.4R Clean Timing, Non-Replanning Dispatch, and Telemetry Architecture (`Audit A8`, Aligned with Document 08 §21.1–21.2)

The legacy `feasibility_configs.py` harness MUST NOT be used for Phase 4 timing because it builds `build_dependency_graph` inside the timed block for *every* configuration `A..E`, constructs `P1`'s graph *twice* (`feasibility_configs.py` + `scheduler.py`), and re-plans `B1` inside `SequentialExecutor`.

In **Phase 3.4A, Phase 3.4B, and Phase 3.4R**, [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py) and [benchmarks/](file:///C:/DBMS/mongodb-optimizer/benchmarks/runner.py) enforce clean timing, non-replanning dispatch, trusted provenance, DB ownership, durable persistence, and wire-metric integrity:

1. **Authoritative Complete Single-Build Planning Measurement (`measure_plan_build` / `PlannedBuildMeasurement`):**
   - Benchmark repetitions obtain authoritative `planning_time_ms` exclusively from `measure_plan_build(...)` (`ExecutionPlanExecutor.plan_measured`), which times the **complete** single build using `time.perf_counter_ns()` across input normalization, `FrozenLogicalSchema.from_logical_schema`, initial schema/default validation & raw/resolved snapshotting, collection grouping or `C4`/`P1` scheduling, single-DAG construction on `P1(explicit_dag)` (`0` DAGs for `B1..C4` and `P1(prefix_ready)`), mandatory `verify_candidate_policy_independently`, any authentic pre-write `C2` fallback reconstruction, `_derive_calls_and_accounting` command/consolidation/wire-BSON encoding, `ReusableExecutionPlan` creation, internal `_verify_execution_plan_impl`, and `_register_accepted_plan`, without copying or mutating the accepted plan.
2. **Independent Checks Strictly Outside Timed Paths (`F2`):**
   - Diagnostic `verify_execution_plan`, `compare_measured_p1_plans` / `assert_p1_representations_equivalent`, independent expected-state calculation (`compute_independent_expected_state`), dataset generation, conflict-DAG dependency density (`compute_dependency_density`), dataset resets (`restore_and_verify_collections`), post-execution recursive BSON database checks (`compare_complete_migration_states` deriving `touched_fields_by_coll` exclusively from original indexed SCO footprints with empty sets `set()` for untouched collections, and forbidding failed matched-repetition `B1` baselines from letting configs pass differential checks), and per-entry initial-state `explain("executionStats")` (`collect_plan_explain_diagnostics`) execute strictly **outside** `planning_time_ms`, `preflight_read_time_ms`, and `execution_time_ms`.
3. **Strict `Planning -> Preflight -> Execution` Sequencing & Partial Failure Preservation:**
   - Preflight non-emptiness checks (`_verify_target_collections_non_empty`) run **once per execution run** inside isolated `preflight_read_time_ms` (`None` when unreached/failed preflight), aborting with `0` client write calls and `0` wire update commands on empty collections.
   - Live execution (`execute_execution_plan` / `execute_accepted_plan_measured`) validates exact weakref plan admission (`_ACCEPTED_PLAN_RECORDS`), target DB identity, authentic fallback provenance, fixed acknowledged write concern (`w >= 1`, disallowing `w=0`), and optional raw `OperationSnapshot` correspondence via `_verify_accepted_plan_for_dispatch`, then materializes detached payloads and dispatches via `_dispatch_accepted_plan_calls` with **zero** replanning, schema re-validation, scheduler/DAG reruns, policy replay, or command re-derivation (`execution_time_ms` = client-observed `prep_ns + dispatch_ns`, never exposing `skip_validation`).
   - Successful runs satisfy exact identity `end_to_end_time_ms = planning_time_ms + preflight_read_time_ms + execution_time_ms`. Failed/unreached phase intervals remain `None` (never disguised as `0.0`), while `PlanExecutionError` populates separated `partial_docs_matched`, `partial_docs_modified`, `failed_call_index`, `partial_completed_calls`, and error counts without masking unknown full-run totals (`docs_matched = None`, `docs_modified = None`).
4. **`P1` Planner-Only Dual-Representation Comparison & Exact Measured-Pair Verification (`F3`):**
   - Both `explicit-DAG P1` and `prefix-ready P1` are measured independently via `measure_plan_build` into separate `p1_planner_observations` rows and equivalence-checked directly against THOSE exact two `PlannedBuildMeasurement` objects via `compare_measured_p1_plans` (verifying accepted-plan identity, DB/initial-schema/request provenance matching, emitted sequence/provenance, final schema, unconsolidated/consolidated pipelines, canonical commands, and non-DAG `PlanAccounting`—ignoring graph metrics and planning times). Mismatches abort before DB execution (`status="failed_p1_equivalence"`, `0` writes) without rebuilding a substitute pair; equivalent `P1` plans execute on MongoDB **only once** per repetition under the selected representation.
5. **Scoped Lightweight `CommandListener` Wire Telemetry (`F4`, `benchmarks/telemetry.py`):**
   - `ScopedMigrationTelemetryListener` captures wire `update` RPCs strictly inside an active `capture_window(target_db, scoped_collections)` window without storing command payloads, correlating `started` -> `succeeded`/`failed` events via `(command_name, database_name, connection_id, server_connection_id, request_id)` and excluding setup, reset, `ping`, `hello`, `listCollections`, `count`, and `explain` RPCs.
   - Command-level `ok: 1` replies (`wire_update_command_succeeded`) are explicitly separated into clean write success (`wire_update_command_clean_write_success`) vs. error-bearing replies (`wire_update_command_with_errors`, normalizing both server wire singular `writeConcernError` and client-side plural `writeConcernErrors` without double-counting alongside `writeErrors`), command failures (`wire_update_command_failed`), and incomplete started RPCs (`wire_update_command_incomplete`). `wire_reply_docs_matched = max(0, n - len(upserted))` separates matched documents from `wire_reply_docs_upserted` (matching PyMongo `matched_count` semantics). Transmitted wire entries (`actual_wire_update_entry_count`) partition disjointly across clean succeeded entries, attempted entries before a batch error, error entries, `ordered=True` unattempted trailing entries (`wire_entries_ordered_unattempted`), command-failed entries, and unknown-outcome entries.
6. **DB Ownership, Configuration-Specific Feasibility, Immutable Workloads & Durable Persistence (`F1`, `F5`, `F6`, `F7`):**
   - `BenchmarkRunner` snapshots **all** pre-existing DB collections before execution, allocates strictly disjoint runner collection names (`created_colls`-strict drop assertions), preserves pre-existing sentinel documents/counts regardless of naming prefix, and refuses to overwrite non-empty output directories before opening DB calls.
   - Workload feasibility (`_classify_feasibility`) evaluates stored doc size (`16 MiB`), single update command/spec size (`16 MiB` vs `bulk_write` `48 MiB` wire chunking), and `1,000`-stage limits **per configuration**, separating `partial_config_feasible` (e.g., `B1`/`B2` executable when fused pipelines exceed `16 MiB` or `1,000` stages) from `feasible` (`matched_comparison_eligible=True`) and `exceeds_server_limit`, without artificially capping multi-document offline `.bson` bundles at `16 MiB`.
   - `GeneratedWorkload` freezes attributes, detaches inputs into canonical BSON bytes, returns freshly decoded `SchemaChangeOperation`/doc copies on every access, and verifies stored SHA256 fingerprints and `WorkloadActualMetrics` on construction and `load_workload_bson_bundle`.
   - `BenchmarkRunner` isolates per-run failures cleanly, persists every run/event incrementally to `observations_journal.jsonl` / `p1_journal.jsonl` / `boundary_journal.jsonl`, distinguishes `pending_b1` from finalized correctness verdicts, flushes final CSV/JSON/`summary_report.json` inside `finally:`, and `scripts/run_benchmarks.py` returns nonzero exit status on any failed feasible run or unexpected boundary control outcome.

### 17.3 Strict Metric Separation (All 13 Tracked Quantities Aligned with Document 08 §21.2)

| # | Metric Name | Definition | Key Integrity & Separation Rule |
|---:|---|---|---|
| 1 | **`logical_sco_count`** | Input SCO occurrences $n$. | Constant across `B1..P1`. |
| 2 | **`planned_client_call_count`** | Pre-execution PyMongo calls expected by the built plan. | Distinct from actual calls if aborted early. |
| 3 | **`actual_client_api_call_count`** | Actual runtime `update_many` / `bulk_write` Python calls dispatched. | Tracked by runner at dispatch time. |
| 4 | **`native_modifier_entry_count`** | Modifier dict specs (`$unset`, `$rename` in `B1`/`B2`). | **Never counted as pipeline stages.** |
| 5 | **`pipeline_update_entry_count`** | Pipeline list specs (`ADD`/`CAST` in `B1`/`B2`; runs in `C1–P1`). | Separated from modifier entries. |
| 6 | **`aggregation_stage_count`** | Sum of `len(u)` across **pipeline-valued** entries only. | **`0` from native modifiers;** structural metric only (no scan inference). |
| 7 | **`planned_update_entry_count`** | Total update entries emitted by planner (`native + pipeline`). | $n$ (`B1`/`B2`), `|runs|` (`C1`), $K$ (`C2..P1`). |
| 8 | **`actual_wire_update_entry_count`** | Total entries transmitted inside wire `update` `updates` arrays. | Observed via `CommandListener` across chunked batches. |
| 9 | **`wire_update_command_attempts`** | Actual wire `update` commands sent (`CommandListener`, excluding `ping`/`hello`/`explain`). | Do not assume `1` wire cmd per `bulk_write`. |
| 10 | **`wire_update_command_succeeded` / `_failed`** | Wire `update` commands whose command reply succeeded vs. failed (`Phase 3.4`). | **`ok: 1` command replies ≠ write success:** replies can still carry `writeErrors` or `writeConcernErrors`, and under `ordered: True` errors leave trailing batch entries unattempted—inspect reply error arrays explicitly. |
| 11 | **`fallback_used` / `_reason` / `actual_emitted_occurrence_indices`** | Pre-write fallback audit flags (`C4`/`P1` -> `C2`). | Excluded from ordinary optimizer wins. |
| 12 | **`docs_matched` / `docs_modified`** | Actual `matchedCount` / `modifiedCount` from MongoDB replies. | Real persisted write telemetry. |
| 13 | **`explain_total_docs_examined` / `explain_n_would_modify` / stages** | Separate dry-run `explain` diagnostics (outside timed runs). | **`nWouldModify` is diagnostic only** (not real writes or correctness proof). |

---

## 18. Configuration Mapping (`A–E` $\leftrightarrow$ `B1–P1`)

- **Preserved Historical Feasibility Snapshot (`Phase 2.4`):** Historical labels `A_B1_sequential` through `E_dag_reorder_consolidation` and `results/phase_2_4_*` remain untouched; historical `StgPre/StgPost = 11` for `A_B1_sequential` is noted as a legacy Phase 2.4 convention (`feasibility_configs.py:162`) prior to separating native modifiers from pipeline stages.
- **Active Research Configuration Set (Strictly 7 Database Configs + Planner-Only `P1` Representation Check):**
  `A -> B1`, *New* `-> B2`, `B -> C1`, `C -> C2`, `D -> C3`, *New* `-> C4`, `E -> P1` (with `explicit-DAG P1` and `prefix-ready P1` representing two planner implementations of `P1`, executing once when emitted plans match).

---

## 19. Honest Complexity and Overhead Analysis

### 19.1 Explicit Complexity Parameters

Let:
- $n = |S|$: total SCO occurrences; $n_c$: occurrences targeting collection $c$ ($\sum_c n_c = n$).
- $F = \sum_{i=0}^{n-1} |Touch(e_i)|$: total touched-field mentions across $S$; $F_c$: touched-field mentions in collection $c$.
- $U = |\bigcup_{i=0}^{n-1} \{(coll(e_i), f) \mid f \in Touch(e_i)\}|$: distinct `(collection, field)` pairs ($U_c$ per collection).
- $E \le \sum_c \binom{n_c}{2} \le \binom{n}{2}$: explicit forward dependency edges across all collections.
- $H = \sum_{(u \to v) \in E} |Touch(u) \cap Touch(v)| + |Kinds(u \to v)|$: total shared-field and `DependencyKind` hazard metadata retained across edges.
- $|\Sigma|$: logical schema snapshot size (collections + fields + declared type entries).
- $S_{\text{payload}}$: total size of serialized literal default / payload values (`Bytes` / recursive nodes); $S_{\text{expr}}$: total expression AST nodes traversed during `$convert`/`$set` reference scanning (`extract_referenced_fields`); $B_{\text{wire}}$: canonical wire BSON encoded/decoded bytes across emitted `ClientCallGroup` command entries.
- $B_{\text{fam}, c} \le n_c$: number of greedy rolling-barrier flush batches executed for collection $c$ in `C4`; $K$: number of distinct target collections.

**Explicit Removal of Small-$n$ Negligibility Assumption:** We make **no** assumption that planning overhead is negligible for $n \le 50$, and we state complexity across *all* actual cost drivers (`n, F, U, E, H, |\Sigma|, S_payload, S_expr, B_wire`), never in $n$ alone.

### 19.2 Current Codebase vs. Staged Phase 3.2/3.4 Complexity Table

| Component / Configuration | Asymptotic Time (Current Post-Phase 3.2R Behavior -> Staged Targets) | Auxiliary Memory & Copy Drivers |
| :--- | :--- | :--- |
| **Schema, Provenance & Default Validation (`LogicalSchemaValidator`, `types.py`, `occurrences.py`)** | **Current (`Phase 3.4A`):** Single upfront schema working copy in `validate_and_snapshot_sequence` ($O(|\Sigma| + n + F + S_{\text{payload}})$) plus repeated $O(r \cdot |\Sigma|)$ `LogicalSchema` working copies across $r$ contiguous runs (`build_fused_pipeline` in `_derive_calls_and_accounting`), measured end-to-end inside `measure_plan_build` (`PlannedBuildMeasurement`) and never re-run during live plan dispatch. | Schema working copies $O(r \cdot |\Sigma|)$ across $r$ runs ($r \le n$ in `C1`, $r = K$ in `C2..P1`) + raw provenance/derived snapshots $O(n + S_{\text{payload}})$. |
| **Explicit-DAG `P1` Planning (`dependency.py` + `scheduler.py` + `execution_plans.py`)** | **Actual Full-DAG Construction (`dependency.py` `build_dependency_graph`, `1` build inside `schedule_operations` reused via `sched.graph`):** $O(|\Sigma| + n^2 + \sum_c n_c^2 \cdot f_{\max,c} + E \cdot f_{\max} \log f_{\max} + S_{\text{payload}})$: the global `for i < j` loop iterates all $\binom{n}{2} = \Theta(n^2)$ pairs across collections (including cross-collection pairs), computes same-collection field set intersections (`W_i ∩ R_j`, `R_i ∩ W_j`, `W_i ∩ W_j`, schema sets), sorts shared fields per edge (`sorted(shared)`), and traverses snapshots/payloads $O(n + F + S_{\text{payload}})$ (**never** linear-time graph construction). **Scheduler Dispatch (`scheduler.py`):** `_verify_acyclic` uses $O(n + E)$ `deque.popleft()`, while per-step `ready.sort()` dispatch remains $O(n^2 \log n + E)$ worst case. | Occurrence + dual provenance/resolved snapshots $O(n + S_{\text{payload}})$, footprints $O(F)$, **sorted shared-field + category hazard metadata storage $O(E + H)$**. |
| **Prefix-Ready `P1` Planning *(Implemented in Phase 3.2B)*** | `schedule_operations_prefix_ready`: **zero explicit-DAG or sparse-graph calls (`0` for $E, H$)**. Scans per-collection remaining occurrences (propagating `prefix_touched` across blocked middle occurrences as well as ready ones): **honest worst-case scan bound $O(|\Sigma| + \sum_c n_c \cdot F_c + S_{\text{payload}}) \subseteq O(|\Sigma| + n \cdot F + S_{\text{payload}})$** (plus optional step `ready_sets` tuple recording only when `record_ready_sets=True`). | **Zero pairwise edge/hazard graph (`0` for $E, H$);** stores occurrences $O(n)$, footprints $O(F)$, per-step `prefix_touched` sets $O(U_c)$, and payload references $O(S_{\text{payload}})$. |
| **Rolling-Barrier Greedy `C4` Planning *(Implemented in Phase 3.2B)*** | `schedule_c4_rolling_barrier`: **zero dependency graph**. Uses `collections.deque` cursor passes without `work[1:]` list slicing: **honest worst-case $O(|\Sigma| + \sum_c B_{\text{fam}, c} \cdot F_c + S_{\text{payload}}) \subseteq O(|\Sigma| + n \cdot F + S_{\text{payload}})$** (near-linear when $B_{\text{fam}, c} = O(1)$; quadratic in $n_c$ on alternating barrier chains). | **Zero edge/hazard graph;** stores occurrences $O(n)$, footprints $O(F)$, `blocked_fields` sets $O(U_c)$, `batch`/`deferred` buffers $O(n_c)$, and payload references $O(S_{\text{payload}})$. |
| **Operation Fusion & Shared Consolidation (`C3, C4, P1`)** | **Resolved (`Phase 3.2B` `Audit A6`; qualified `Phase 3.2R`):** Across $r$ contiguous runs (`build_fused_pipeline`), schema validation copies `initial_schema` $r$ times ($O(r \cdot |\Sigma|)$). Within `_StageAccumulator`, accepted merges avoid quadratic dict/list/string copying ($O(n + F + S_{\text{expr}} + S_{\text{payload}})$ via one `right_mapping.values()` pass, in-place buffers finalized once into `stage_provenances`, and $O(1)$ latest-contributor `ConsolidationDecision.left_kind`), while refused overlap checks sort conflicting fields (`sorted(...)` over $O_{\text{err}}$), yielding **$O(r \cdot |\Sigma| + n + F + S_{\text{expr}} + S_{\text{payload}} + \sum_{\text{refused}} |O_{\text{err}}| \log |O_{\text{err}}|)$** across fused runs (compared to historical $O(\sum_c k_c^2 \cdot w_{\text{avg}})$ merge copying). | Per-run schema copies $O(r \cdot |\Sigma|)$; incremental stage dicts/lists, `stage_provenances`, and immutable merge records $O(n + F + S_{\text{payload}})$. |
| **`B1` / `B2` / `C1` / `C2` Production vs. Legacy Paths** | **Production (`execution_plans.py`):** Graph-free single-build planning (`0` DAG calls) via linear validation + run partitioning (`B1`/`B2`/`C1`) or `G2` bucketing (`C2`/`C3`) in $O(r \cdot |\Sigma| + n + F + S_{\text{expr}} + S_{\text{payload}} + B_{\text{wire}})$, measured completely by `measure_plan_build` from schema freezing through `_register_accepted_plan`. **Legacy Historical Harness (`feasibility_configs.py` `A..E`):** Preserved for Phase 2.4 compatibility. | $O(n + S_{\text{payload}} + B_{\text{wire}})$ canonical BSON-backed command/entry payloads + weakref `_AcceptedPlanRecord` entry (`no` DAG). |
| **Independent Policy Gate & Attempt Binding (`policy_check.py`) *(Phase 3.2R Final Patch)*** | Graph-free independent replay during mandatory `C4`/`P1` planning and `_revalidate_reordered_candidate`: **$O(n + |\Sigma| + \sum_c B_{\text{fam},c} \cdot F_c)$ for `C4`** and **$O(n + |\Sigma| + \sum_c n_c \cdot F_c)$ for `P1`** (shared across `explicit_dag` and `prefix_ready` with **`0` extra DAG builds**), plus $O(n + |\Sigma|)$ `PlanningAttemptContext` signature/occurrence provenance matching before fallback (`0` extra work on repeated execution of accepted plans). | Immutable `PlanningAttemptContext` / `PolicyVerificationEvidence` ($O(n + |\Sigma|)$), `first_seen` buckets & prefix/blocked touch sets ($O(n + U_c)$); zero DAGs (`0` for $E, H$). |
| **Live Plan Dispatch Admission (`_verify_accepted_plan_for_dispatch`) vs. Diagnostic Verification (`verify_execution_plan`)** | **Live Dispatch (`execute_execution_plan` / `execute_accepted_plan_measured`, `Phase 3.4A`):** $O(1)$ weakref exact-identity lookup in `_ACCEPTED_PLAN_RECORDS`, `_verify_accepted_record_header_invariants`, DB identity check, explicit `write_concern.acknowledged == True` guard (`w=0` disallowed), and optional raw `OperationSnapshot` correspondence check ($O(n + S_{\text{payload}})$ when `expected_operations` is supplied), dispatching detached payloads directly with **zero** schema/grouping/scheduler/DAG/policy/fusion/command re-derivation (`0` replanning), plus $O(1)$ per-wire-RPC lock/counter tracking inside `ScopedMigrationTelemetryListener` (`Phase 3.4B`). **Diagnostic `verify_execution_plan(...)`:** Full offline re-derivation, optional `verify_policy_schedule=True` check, and canonical wire-BSON comparison ($O(r \cdot |\Sigma| + n + F + S_{\text{expr}} + S_{\text{payload}} + B_{\text{wire}})$) outside timed execution without granting admission. | Weakref `_ACCEPTED_PLAN_RECORDS` / `_GenuineFallbackEvidence` / `PolicyVerificationEvidence` metadata; detached dispatch buffers only on call (`$O(S_{\text{payload}} + B_{\text{wire}})$`) + compact per-RPC integer slots (`0` retained command bodies). |

*Note on Sparse Per-Field Graph (`O(n + F)` edges):* Retained strictly as theoretical design analysis showing $O(F)$ forward chain edges preserve identical `ready` frontiers to the full $O(E + H)$ graph, without introducing a second graph implementation into production benchmarks unless scale evidence requires it later.

---

## 20. Evidence-Based Algorithm Selection Rule and Staged Project Roadmap

1. **Gate 1 — Mandatory Correctness (`Non-Negotiable`):**
   - Any unexpected semantic mismatch under recursive BSON equality ($\equiv_{\text{final}}$), occurrence provenance/resolved verification (`§10`), or internal invariant assertion failure disqualifies affected results and blocks selection.
   - **Expected pre-write safe fallback** (`fallback_used=True` -> verified `C2`, `§14.2`) MUST be reported separately as a fallback event rather than automatically labeled a correctness mismatch—and is strictly excluded from successful optimizer runtime attributions of `C4`/`P1`.
2. **Gate 2 — Structural vs. Runtime Verification:** Lower structural stage counts (`C3`/`C4`/`P1` vs `C2`) do NOT select an optimizer unless Phase 4 controlled benchmarks establish practical end-to-end or execution benefits on MongoDB `8.0.38`.
3. **Gate 3 — Multi-Criterion Comparison Without Pre-Chosen Winners:**
   Compare all correct and feasible candidates (**`B1`, `B2`, `C1`, `C2`, `C3`, `C4`, `P1`**) across end-to-end runtime, server execution runtime, planning overhead, measurement uncertainty/dispersion, workload characteristics, and algorithmic/implementation complexity:
   - Neither `P1` nor `C4` nor `C2` is required to win globally or selected solely from preliminary structural stage counts.
   - Prefer `P1` over `C4` *only if* `P1` demonstrates practically meaningful end-to-end advantages after accounting for planning cost and uncertainty.
   - Prefer `C4` (or `C2`/`C3`/`B2`/`B1`) if simpler machinery matches or beats `P1` end-to-end on target workload classes, reporting workload crossover boundaries cleanly.
   - Evaluate **`explicit-DAG P1`** vs. **`prefix-ready P1`** strictly on planner runtime, memory overhead, and code simplicity while preserving identical emitted plans.
   - Preserve historical random audit structural counts (**`632` ties, `122` fewer stages under `C4`, `46` fewer stages under `P1` across `800` generator-specific synthetic trials**) strictly as planner-audit context on one synthetic generator—never as runtime metrics, real-world frequency estimates, or proof of algorithm superiority.

### Staged Deliverables Checklist (`Phase 3.1`–`Phase 5`)

Inside `C:\DBMS\mongodb-optimizer`:
1. **Completed in Phase 3.1 & Phase 3.1R (`Foundation Hardening, Oracle & Remediation`):**
   - Refactored `dependency.py`, `grouping.py`, `scheduler.py`, `fusion_feasibility.py`, `executor.py`, and `feasibility_configs.py` around `IndexedOccurrence(0..n-1)`, separated raw provenance (`OperationSnapshot`) vs derived `resolved_default_value` (`src/occurrences.py`), updated `RENAME` `read_set = frozenset({src, dst})` (`Audit A1` / `K6`), aligned `tests/test_reordering_unit.py:51`, replaced `pop(0)` with `collections.deque.popleft()`, enforced loud invariant failures outside fallback recovery, and retained trusted `trusted_occurrences`/`trusted_graph` across `feasibility_configs.py` (`F1`, `F2`).
   - Tightened `types.py` (`Audit A5` / `K5`, `F5`, `F6`): upfront `validate_declared_add_type` / `validate_cast_target_type` before `OMITTED`/`None`, exact `type(v) is int` for top-level `Int32`, explicit-`None`-only `Timestamp` `ADD`, ordered-`list` `SET`/`LIST`/`TUPLE`, recursive $\mathcal{V}_{\text{adm}}$, immutable `_Frozen*` wrapper storage with detached accessors, and cycle-guarded `thaw_bson_value`.
   - Unified scope/identifier/type validation (`validate_sco_scope`, `validate_and_snapshot_sequence` in `src/schema.py`) across validator, fusion, generator, snapshot intake, executor, and planner.
   - Implemented & remediated recursive exact-BSON differential oracle (`src/bson_equivalence.py`, `F3`, `F4`, `F7`) with raw wire BSON decoding (`decode_raw_bson_document` preserving ordered `$ref`/`$id` docs and rejecting excluded wire tags `0x06`/`0x0e`/etc.), initial-vs-final domain checks, collection-specific untouched-field verification (absent entry = empty set), paired schema checks, materialized target coverage, and explicit distinction between weak two-state and complete migration verification.
2. **Completed in Phase 3.2A:** Delivered immutable BSON-backed reusable execution plans (`ReusableExecutionPlan`, `FrozenUpdateEntry`, `FrozenLogicalSchema`, `ClientCallGroup`, `PlanAccounting`, `verify_execution_plan`, `execute_execution_plan`) and `B2` ordered bulk batching (`MigrationConfig.B2`, `OrderedBulkExecutor`, `partition_contiguous_runs`) in [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py).
3. **Completed in Phase 3.2B:** Refactored [stage_consolidation.py](file:///C:/DBMS/mongodb-optimizer/src/stage_consolidation.py) with incremental `_StageAccumulator` buffers & `stage_provenances` (`Audit A6`), implemented graph-free rolling-barrier **`C4`** (`schedule_c4_rolling_barrier`, `ReorderedScheduleSchemaRejectionError`) and graph-free **`prefix-ready P1`** (`schedule_operations_prefix_ready`, `P1Representation`) in [scheduler.py](file:///C:/DBMS/mongodb-optimizer/src/scheduler.py), and integrated exact `P1` 8-level equivalence checking (`compare_p1_representations` / `assert_p1_representations_equivalent`), order-independent `FrozenLogicalSchema` canonical equality, and DB-identity verification in [execution_plans.py](file:///C:/DBMS/mongodb-optimizer/src/execution_plans.py).
4. **Completed & Independently Release-Approved (`Phase 3.2C` & `Phase 3.2R + Final Release Patch`):** Unified seven-configuration (`B1..P1`) public workflow, verified pre-write `C4`/`P1` -> `C2` fallback on `_revalidate_reordered_candidate` rejections, weakref-bound exact-identity `_ACCEPTED_PLAN_RECORDS` admission, mandatory graph-free independent exact-policy verification (`src/policy_check.py`) before both fallback issuance and admission, `ContextVar`-scoped `PlanningAttemptContext` binding and `finally` purge of unconsumed tokens, `_GenuineFallbackEvidence` checks across both dispatch and diagnostic verification, strict `P1(explicit_dag)` abort on `fell_back_to_original=True`, `@_guard_frozen_dataclass_reinit` across `ConsolidationDecision`/`TaggedStage`/`ConsolidatedPipeline`/`ClientCallExecutionRecord`/`ExecutedPlanResult`/`P1RepresentationEquivalenceReport` (`ordinary Python API trust boundary`), qualified consolidation/schema-copy complexity (`sorted(...)` on refused overlaps and $O(r \cdot |\Sigma|)$ per-run copies), and `planning_time_ms` boundary clarification (`127` pytest tests verified in `C:\DBMS\audit32r-e934\release.py`; complete single-build timing subsequently resolved in `Phase 3.4A`).
5. **Completed (`Phase 3.3` — Comprehensive Correctness Verification):** Verified all seven active configurations (`B1..P1`) on the unmodified Phase 3.2 production core (`src/*.py`) across `26` deterministic matrix workloads (`D01–D26`), `20` deterministic seeded workloads (`S01–S20`, seeds `3301–3320`), and `49` negative/boundary checks (`N01–N12`: `33` expected invalid-input rejections + `13` runtime/server-limit boundary checks + `3` explicitly marked `fault_injected` pre-write `C2` fallbacks), with `322/322` complete-state independent + `B1` passes, `46/46` `P1` 8-level representation equivalence passes, `0` unexpected failures, and `178/178` passing pytest tests archived in `results/phase_3_3_*`.
6. **Completed (`Phase 3.4A` — `Audit A8` Clean Single-Build Timing & Direct Accepted-Plan Execution):** Implemented complete monotonic single-build planning timing (`measure_plan_build`, `PlannedBuildMeasurement`), removed duplicate `P1(explicit_dag)` DAG construction, implemented direct non-replanning accepted-plan dispatch (`_verify_accepted_plan_for_dispatch`, disallowing `w=0`, exposing no `skip_validation`), isolated `preflight_read_time_ms`, and added `MeasuredMigrationResult` partial failure fields (`partial_docs_matched`, `partial_docs_modified`, `failed_call_index`, error arrays) while keeping unavailable full-run totals strictly `None`.
7. **Completed (`Phase 3.4B` — Reproducible Workload Generation, 13-Metric Wire Telemetry & Seven-Configuration Benchmark Runner):** Implemented deterministic workload generator (`benchmarks/workload_generator.py`), lightweight scoped `CommandListener` 13-metric + offline per-entry initial-state `explain("executionStats")` telemetry (`benchmarks/telemetry.py`), and `BenchmarkRunner` / `scripts/run_benchmarks.py` with verified initial resets, separate `P1` planner-only representation comparisons, full post-run BSON/schema parity outside timing, separated boundary/fallback logs, and CSV/JSON raw archives.
8. **Completed (`Phase 3.4R` — Targeted Benchmark Infrastructure Remediation — *Awaiting Targeted Independent Codex Recheck*):** Fixed DB collection ownership & pre-run output reservation (`F1`), SCO-footprint `touched_fields_by_coll` & strict `B1` reference failure enforcement (`F2`), direct measured-pair `P1` verification (`compare_measured_p1_plans`, `F3`), singular wire `writeConcernError` + `wire_reply_docs_matched`/`_upserted` upsert correction (`F4`), configuration-specific feasibility separating `partial_config_feasible` without blocking >16 MiB multi-doc `.bson` bundles or cross-collection scripts (`F5`), canonical BSON-backed immutable `GeneratedWorkload` & strict bundle verification (`F6`), durable incremental JSONL journaling + `pending_b1` tracking + strict CLI boundary/exit code checks (`F7`), weakref GC key assertion stability (`Minor A`), explicit `explain` initial-state dry-run labeling (`Minor B`), and §10 live vs. diagnostic dispatch clarification (`Minor C`).
9. **Deferred to Phase 4 & Phase 5:** Independent Codex recheck of Phase 3.4A+3.4B+3.4R, pilot calibration, **`Document 09`**, formal benchmarking experiments (`Phase 4`), and conference paper writing (`Phase 5`). *(GUI optional; additional SCO types out of scope.)*

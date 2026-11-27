# Document 10 — Formal Algorithm Specification

**Status:** Draft — Pending Independent Technical Review  
**Project:** Dependency-Aware Reordering and Fusion of Schema Change Operations in MongoDB  
**Parent Paper:** Hernández Chillón et al., *"A Generic Schema Evolution Approach for NoSQL and Relational Databases"*, IEEE Transactions on Knowledge and Data Engineering (TKDE), 2024 (`DOI: 10.1109/TKDE.2024.3362273`)  
**Prototype Root:** `C:\DBMS\mongodb-optimizer`  
**Verified Baseline Snapshot:** Python `3.13.2`, PyMongo `4.20.2`, `pytest 9.2.0`, MongoDB Community Server `8.0.38` (`63 passed` existing tests prior to Phase 3 implementation)

---

## 1. Purpose, Scope, and Explicit Non-Claims

This document establishes the formal algorithmic, semantic, and dependency specification for Phase 3 prototype completion (`B2`, `C4`, audit fixes, and controlled benchmark instrumentation) prior to modifying optimization runtime code or running formal performance evaluations.

### 1.1 Restricted Research Scope

The algorithms specified here operate over a strictly defined subset of Orion Schema Change Operations (SCOs):

- **Supported SCOs:** `ADD ATTR` (`AddAttrOp`), `DELETE` (`DeleteFeatureOp`, single or multi-attribute), `RENAME` (`RenameFeatureOp`), and `CAST ATTR` (`CastAttrOp`, single or multi-attribute).
- **Target Schema Shape:** Top-level fields of explicitly named collections inside a single MongoDB database, excluding `_id`, nested dot-paths (`.`), `$`-prefixed field names, wildcard selectors (`*` / `for_all`), structural variation selectors (`selector_variations`), and cross-collection operations (`Reference`, `Copy`, `Move`, `Morph`).
- **Deterministic Data & Cast Policy:** Implicit defaults for `ADD ATTR` omit non-deterministic constructors (`ObjectId()`, `Date.now()`); `ADD` with `Identifier` or `Timestamp` requires an explicit value (or explicit `None` where allowed). `CAST ATTR` targets only verified `$convert` scalar BSON codes `{16, 1, 8, 2, 7}`, explicitly excluding `Timestamp` (`17`, rejected on MongoDB `8.0.38` with error code `241`).

### 1.2 Explicit Non-Claims

To preserve methodological rigor (per Document 08 Section 25 and Section 27):

1. **No General Orion Equivalence Claim:** Commutativity and grouping rules established here apply strictly to the restricted top-level 4-SCO scope above and do **not** generalize to arbitrary Orion scripts containing wildcards, variation predicates, nested subdocuments, or cross-collection data movement.
2. **No Intermediate-State Equivalence:** Fused single-pipeline plans (`C1`, `C2`, `C3`, `C4`, `P1`) alter intermediate observable database states relative to multi-request execution (`B1`, `B2`).
3. **No Atomic Failure / Transaction Equivalence:** Non-transactional `update_many` and `bulk_write(..., ordered=True)` do not roll back earlier collections or previously modified documents if a later `$convert` error aborts execution. Failure order and partially modified state may differ across `B1`, `B2`, and fused configurations.
4. **No Concurrent-Write Equivalence:** All configurations assume exclusive single-writer migration execution without concurrent application readers/writers.
5. **No Top-Level BSON Key-Order Equivalence:** As established empirically in Phase 2.3/2.4 (`test_bson_field_ordering_differs_when_delete_add_follows_new_field`), deleting an existing field and re-adding it after adding a new field can change top-level BSON key ordering between sequential `B1` and single-pipeline execution.
6. **No Premature Performance or Novelty Claims:** Fewer `update_many` calls or fewer emitted aggregation pipeline stages are structural metrics only; whether they reduce physical collection scans or server execution latency on MongoDB `8.0.38` remains an empirical question for Phase 3/4 experiments.

---

## 2. Architectural Overview, Orion Ancestry, and Implementation Audit

### 2.1 System Layering (Orion Snapshot vs. Python Research Prototype)

In the inspected Orion ZIP snapshot (`uschema-engineering-main`), `Orion2MongoDB.xtend` (lines `169–208`) groups only *consecutive* operations sharing the same selector (via `OrionUtils.haveSameSelector`, lines `29–35`) into `bulkWrite` calls while preserving script order and emitting separate update operations inside the batch (`B2` ancestor). Reordering across collections, intra-collection dependency DAG analysis, multi-SCO aggregation update-pipeline fusion, and stage consolidation were not found in the inspected Orion snapshot.

Our independent Python/PyMongo prototype separates responsibilities across modules in `C:\DBMS\mongodb-optimizer\src\`:

| Layer | Module(s) | Status at End of Phase 2.4 | Phase 3 Spec Alignment |
| :--- | :--- | :--- | :--- |
| **SCO Model & Defaults** | `operations.py`, `types.py` | Implemented | Shallow `list`/`dict` default check audit finding |
| **Schema State & Guards** | `schema.py` | Implemented | Clean baseline validator shared by all configs |
| **Orion-Style Command Gen** | `generator.py`, `executor.py` | `B1` implemented; `B2` not implemented | Add `B2` ordered `bulk_write` executor |
| **Pipeline Fusion** | `fusion_feasibility.py` | Implemented (`C1`) | Shared per-SCO stage translation for `C1–P1` |
| **Collection Grouping** | `grouping.py` | Implemented (`C2` / G2 control) | Shared across `C2`, `C3`, `C4` |
| **Dependency DAG** | `dependency.py` | Implemented (for `P1`) | Audit `RENAME` `read_set`, `pop(0)`, `id(op)` |
| **Schedulers** | `scheduler.py` (`P1`); *missing* (`C4`) | `P1` implemented; `C4` missing | Add `C4`; version & document `P1` heuristic `K1` |
| **Stage Consolidation** | `stage_consolidation.py` | Implemented (shared `C3`/`P1`) | Reuse identically across `C3`, `C4`, `P1` |
| **Orchestration** | `feasibility_configs.py` | Implements `A–E` | Extend/map cleanly to `B1, B2, C1, C2, C3, C4, P1` |

### 2.2 Technical Audit Summary of Phase 2.2–2.4 Source Code

Inspection of the current `src/*.py` modules and unit tests identified six concrete technical findings (explored further in Sections 5, 11, and 16):

| Audit ID | Location | Observed Behavior | Classification & Severity |
| :--- | :--- | :--- | :--- |
| **A1** | `src/dependency.py` (`compute_footprint`, lines `135–151`) | `RenameFeatureOp` sets `read_set = {src}` (omitting `dst`), whereas pipeline `RENAME` reads `$dst` when `$src` is missing, and `test_reordering_unit.py` line `51` asserts `frozenset({"src"})`. | **Model inconsistency (Medium):** Edge topology unchanged (since `dst` is already in `write_set` / `touched_fields`), but physical `RAW`/`WAR` hazard classification is inaccurate. |
| **A2** | `src/dependency.py` (`analyze_pair_dependency`, lines `205–212`) | Symmetric fallback adds `SCHEMA_COLLISION` whenever `touched_fields` overlap (`earlier.touched_fields & later.touched_fields`). | **Design choice (Low):** Safe conservative approximation; blocks reordering even for idempotent `CAST a->T; CAST a->T`. |
| **A3** | `src/dependency.py` (`_verify_acyclic`, line `267`; `verify_dependency_order_preserved`, line `285`); `src/grouping.py` (line `39`) | `_verify_acyclic` uses `list.pop(0)` ($O(n^2)$). Order verification & displacement counting key on `id(op)` object identity rather than positional index handles. | **Ergonomic fragility (Low):** Fails if callers reconstruct/retarget dataclass instances between validation and verification. |
| **A4** | `src/scheduler.py` (lines `95–143`) | Inner `while ready:` sorts `ready` every step and uses tie-breaker `1 if RENAME else 0` when switching stage families. | **Heuristic suboptimality (`K1`, Medium):** Delays an unblocked `RENAME` behind `ADD`, splitting a newly unlocked `CAST` across the `RENAME` barrier (empirically `5` stages vs `4` optimal). |
| **A5** | `src/types.py` (`resolve_add_default`, lines `207, 217`) | Validates top-level container type (`list`, `dict`) and top-level map keys (`str`), without recursing into nested elements (`[2**40]`, `{"nested": object()}`). | **Validation gap (Medium):** Confirmed empirically via `probe_phase25.py`; permits out-of-range integers or non-BSON objects into command generation. |
| **A6** | `src/stage_consolidation.py` (line `185`) | Marks both `RENAME` stages (`$set` and `$unset`) with `is_protected=True`, forbidding adjacent merges even on completely disjoint fields (`ADD c` + `RENAME.$set`, or `RENAME.$unset` + `DELETE d`). | **Conservative missed consolidation (Low/Planned):** Preserved intentionally across `C3`, `C4`, `P1` for baseline fairness; noted as bounded future optimization. |
| **A7** | `src/fusion_feasibility.py` / `src/feasibility_configs.py` (`upsert`) | Multi-op fused pipelines set `upsert=False`, whereas `B1` (`AddAttrOp`) sets `upsert=True`. | **Edge-case boundary (Low under default policy):** Guarded by `require_non_empty_collections=True`; diverges on 0-document collections if guard is disabled (`K3`). |

---

## 3. Abstract Database, Document, and Logical Schema State Model

### 3.1 Logical Schema State

Let $\mathcal{F}$ denote the set of valid top-level user field names: non-empty trimmed UTF-8 strings $f \in \Sigma_{\text{str}}$ satisfying:

$$f = \text{trim}(f), \quad f \neq \text{""}, \quad f \neq \text{"\_id"}, \quad \text{"."} \notin f, \quad f[0] \neq \text{"\$"}.$$

Let $\mathcal{T} = \mathcal{T}_{\text{scalar}} \cup \mathcal{T}_{\text{struct}} \cup \{\bot_{\text{untyped}}\}$ denote the `DataType | None` domain, where:

- **Supported `$convert` scalar targets:** $\mathcal{T}_{\text{cast}} = \{\text{Integer/Int/Number } (16),\; \text{Float/Double } (1),\; \text{Bool/Boolean } (8),\; \text{String } (2),\; \text{Identifier } (7)\}$.
- **Excluded / non-cast types:** `Timestamp` ($17$), `List`, `Set`, `Tuple`, `Map`, `Null`.

A **Logical Schema State** is a pair $\Sigma = (\text{db}, \Phi)$ where:
- $\text{db}$ is the database name,
- $\Phi : \mathcal{C} \to (\mathcal{F} \rightharpoonup \mathcal{T})$ maps each known collection name $c \in \mathcal{C}$ to a partial map $\Sigma_c$ associating active field names $f \in \text{dom}(\Sigma_c) \subseteq \mathcal{F}$ with declared logical types $\Sigma_c(f) \in \mathcal{T}$.

### 3.2 Physical Document and Collection State

MongoDB collections are schemaless physically. A **document** $d$ in collection $c$ is modeled as a pair $(\text{id}, \mu)$ where $\text{id} \in \mathcal{V}_{\text{BSON}}$ (`_id`) and $\mu : \mathcal{F} \rightharpoonup \mathcal{V}_{\text{BSON}}$ maps *physically present* non-`_id` fields to typed BSON values $(v, \beta)$ with BSON type tag $\beta \in \text{BSONTypes}$.

Crucially, the formal model distinguishes three states for any field $f \in \mathcal{F}$ on document $d$:

1. **Present Non-Null:** $f \in \text{dom}(\mu)$ and $\mu(f) = (v, \beta)$ with $\beta \neq \text{null}$ (`"null"`).
2. **Present Null:** $f \in \text{dom}(\mu)$ and $\mu(f) = (\text{None}, \text{null})$. Evaluated by `{"$type": "$f"} == "null"`.
3. **Physically Missing:** $f \notin \text{dom}(\mu)$. Evaluated by `{"$type": "$f"} == "missing"`, yet in aggregation pipeline semantics `$$REMOVE` unsets a field cleanly while `$convert({"input": "$f", "to": T})` on a missing field materializes `null` (verified in Phase 2.2/2.3).

Logical membership $f \in \text{dom}(\Sigma_c)$ and physical membership $f \in \text{dom}(\mu)$ need **not** be identical in heterogeneous or partially evolved MongoDB collections (`test_raw_mongodb_edge_cases_separate_from_valid_migrations` and `u3` in `demo_reordering_feasibility.py` missing `age_s`). Therefore, correctness proofs must account for physically missing fields and stray physical values cleanly.

A physical **Database State** is $D = \{c \mapsto M_c \mid c \in \mathcal{C}\}$, where $M_c : \mathcal{V}_{\text{BSON}} \rightharpoonup (\mathcal{F} \rightharpoonup \mathcal{V}_{\text{BSON}})$ indexes documents cleanly by unique `_id` per collection.

### 3.3 Final-State Equivalence Definition

Two execution plans $\Pi_1, \Pi_2$ are **finally equivalent** ($\Pi_1 \equiv_{\text{final}} \Pi_2$) over clean (non-failing) initial pair $(\Sigma^{(0)}, D^{(0)})$ satisfying $|D^{(0)}_c| \ge 1$ for every target collection $c$ iff executing $\Pi_1$ and $\Pi_2$ produces $(\Sigma_1, D_1)$ and $(\Sigma_2, D_2)$ such that:

1. **Logical Schema Equality:** $\Sigma_1 = \Sigma_2$ (identical collections, field sets, and `DataType | None` assignments).
2. **Collection & Identity Bijection:** $\text{dom}(D_1) = \text{dom}(D_2)$ and $\forall c,\; \text{dom}(D_{1,c}) = \text{dom}(D_{2,c})$.
3. **Field-Presence, Value, and BSON Type Equality:** For every collection $c$, document $\text{id} \in \text{dom}(D_{1,c})$, and field $f \in \mathcal{F}$:
   - $f \in \text{dom}(D_{1,c}[\text{id}]) \iff f \in \text{dom}(D_{2,c}[\text{id}])$, and
   - If present, $D_{1,c}[\text{id}][f] = D_{2,c}[\text{id}][f]$ with identical BSON type tag $\beta$ (e.g., `int` $32$ vs `double` $1$ vs `long` $18$ vs `bool` $8$ vs `null` $10$ verified via Python `type(av) is type(ev)` and aggregation `$type`).
4. **Excluded Relation:** Top-level BSON key serialization order inside a document object is explicitly excluded from $\equiv_{\text{final}}$.

---

## 4. Formal SCO Syntax, Validation Rules, and Operational Semantics

Every SCO $o$ carries `(collection: c, selector_variations: tuple, for_all: bool)`. Validation first checks scope invariants: `for_all == False`, `c != "*"`, `len(selector_variations) == 0`, $c \in \text{dom}(\Sigma)$, and all referenced fields belong to $\mathcal{F}$.

### 4.1 `ADD ATTR`: `AddAttrOp(c, a, data_type, default_value)` ($\tau, v_0$)

- **Default Resolution:** `v_lit = resolve_add_default(data_type, default_value)`:
  - If $v_0$ is `OMITTED`: `Integer/Int/Number -> 0`, `Float/Double -> 0.0`, `Bool/Boolean -> False`, `String -> ""`, `List/Set/Tuple -> []`, `Map -> {}`, `Null/None -> None`; rejects `Identifier` and `Timestamp`.
  - If $v_0$ is `None`: returns `None`.
  - If $v_0$ is explicit scalar/container: checks bounds (`INT32_MIN <= val <= INT32_MAX`, `bool` separated from `int`, finite float, `ObjectId` for `Identifier`, `str` keys for `Map`). *(See Audit A5 for nested container gap.)*
- **Schema Precondition ($Pre_\Sigma$):** $c \in \text{dom}(\Sigma)$ and $a \notin \text{dom}(\Sigma_c)$ (conservative policy forbidding silent duplicate overwrite).
- **Schema Transition ($\delta_\Sigma$):** $\Sigma'_c = \Sigma_c \cup \{a \mapsto \tau\}$.
- **MongoDB Physical Representations:**
  - *`B1` / `B2`:* `filter={}`, `update=[{"$addFields": {a: {"$literal": v_lit}}}]`, `upsert=True`.
  - *Pipeline translation:* `[ {"$addFields": {a: {"$literal": v_lit}}} ]` (`upsert=True` iff sole operation in batch, else `False`).
- **Document Semantics ($\llbracket o \rrbracket(\mu)$):**

$$\llbracket \text{ADD}(a, v_{\text{lit}}) \rrbracket(\mu) = \mu[a \mapsto v_{\text{lit}}]$$

Adding `v_lit` wrapped in `{"$literal": v_lit}` unconditionally assigns the exact literal even when `v_lit` is a `"$..."`-prefixed string or a `dict` containing `$`-keys.

### 4.2 `DELETE`: `DeleteFeatureOp(c, A)` where $A = (a_1, \dots, a_k),\; k \ge 1$

- **Validation:** Elements $a_r \in \mathcal{F}$ must be pairwise distinct (`len(set(A)) == len(A)`).
- **Schema Precondition ($Pre_\Sigma$):** $A \subseteq \text{dom}(\Sigma_c)$.
- **Schema Transition ($\delta_\Sigma$):** $\Sigma'_c = \Sigma_c \setminus A$.
- **MongoDB Physical Representations:**
  - *`B1` / `B2`:* `filter={}`, `update={"$unset": {a_1: 1, ..., a_k: 1}}`, `upsert=False`.
  - *Pipeline translation:* `[ {"$unset": [a_1, ..., a_k]} ]`, `upsert=False`.
- **Document Semantics ($\llbracket o \rrbracket(\mu)$):**

$$\llbracket \text{DELETE}(A) \rrbracket(\mu) = \mu \setminus A$$

Each field $a_r \in A$ is removed from $\text{dom}(\mu)$ if physically present and leaves $\mu$ unchanged if absent.

### 4.3 `RENAME`: `RenameFeatureOp(c, src, dst)`

- **Validation:** $src, dst \in \mathcal{F}$ and `src != dst` (self-rename rejected).
- **Schema Precondition ($Pre_\Sigma$):** $src \in \text{dom}(\Sigma_c)$ and $dst \notin \text{dom}(\Sigma_c)$.
- **Schema Transition ($\delta_\Sigma$):** $\Sigma'_c = (\Sigma_c \setminus \{src\}) \cup \{dst \mapsto \Sigma_c(src)\}$ (preserves original `DataType | None`).
- **MongoDB Physical Representations:**
  - *`B1` / `B2`:* `filter={}`, `update={"$rename": {src: dst}}`, `upsert=False`.
  - *Pipeline translation (two stages):*
    - Stage 0: `{"$set": {dst: {"$cond": {"if": {"$ne": [{"$type": f"${src}"}, "missing"]}, "then": f"${src}", "else": {"$cond": {"if": {"$ne": [{"$type": f"${dst}"}, "missing"]}, "then": f"${dst}", "else": "$$REMOVE"}}}}}}`
    - Stage 1: `{"$unset": [src]}`
- **Document Semantics ($\llbracket o \rrbracket(\mu)$):**
  Notice why the nested conditional on `$type` against `"missing"` is mandatory to match MongoDB `$rename`:
  $$\llbracket \text{RENAME}(src, dst) \rrbracket(\mu) = \begin{cases} (\mu \setminus \{src\})[dst \mapsto \mu(src)], & \text{if } src \in \text{dom}(\mu) \text{ (even if } \mu(src) = \text{Null)} \\ \mu, & \text{if } src \notin \text{dom}(\mu) \end{cases}$$
  Crucially:
  - Unlike `$ifNull`, checking `{"$type": f"${src}"} != "missing"` preserves an explicit `Null` value moved from `src` to `dst`.
  - Unlike unconditional `dst: "$src"`, the `else` branch preserves any stray physical `dst` if `src` is physically missing, and returns `$$REMOVE` if both `src` and `dst` are physically missing (matching native `$rename` no-op behavior verified in Phase 2.3).

### 4.4 `CAST ATTR`: `CastAttrOp(c, B, target_type)` ($\tau_{\text{target}}$) where $B = (b_1, \dots, b_k),\; k \ge 1$

- **Validation:** Elements $b_r \in \mathcal{F}$ pairwise distinct; $\tau_{\text{target}} \in \mathcal{T}_{\text{cast}}$ with `bson_code = get_cast_bson_type_code(target_type)` $\in \{16, 1, 8, 2, 7\}$.
- **Schema Precondition ($Pre_\Sigma$):** $B \subseteq \text{dom}(\Sigma_c)$.
- **Schema Transition ($\delta_\Sigma$):** $\Sigma'_c(f) = \tau_{target}$ for $f \in B$, unchanged otherwise.
- **MongoDB Physical Representations:**
  - *`B1` / `B2` & Pipeline translation:* `filter={}`, `upsert=False`, `[{"$set": {b_r: {"$convert": {"input": f"${b_r}", "to": bson_code}} for b_r in B}}]`.
  - No `onError` or `onNull` clause is added (matches Orion `TypeConverter` + fail-fast policy).
- **Document Semantics ($\llbracket o \rrbracket(\mu)$):**
  For each $b_r \in B$ independently (parallel evaluation within single `$set` stage):
  - If $b_r \notin \text{dom}(\mu)$ or $\mu(b_r) = \text{Null}$: $\mu'(b_r) = \text{Null}$ (`"null"` materialization).
  - Else if `$convert(\mu(b_r), \text{bson\_code})` succeeds: $\mu'(b_r) = \text{converted value}$.
  - Else: update aborts server-side (e.g., error code `241` for malformed numeric string or overflow), leaving subsequent operations/documents unexecuted (`MigrationExecutionError`).

---

## 5. Read Sets, Write Sets, Schema Footprints, and Conservative `RENAME` Audit

### 5.1 Formal Footprint Definition

For an SCO $op$ on collection $c$, define its physical/schema footprint tuple:

$$\mathcal{F}(op) = \big(R(op),\; W(op),\; Create(op),\; Remove(op),\; ReqExist(op),\; ReqAbsent(op)\big)$$

and total touched field set:

$$Touch(op) = R(op) \cup W(op) \cup Create(op) \cup Remove(op) \cup ReqExist(op) \cup ReqAbsent(op).$$

| SCO | `R(op)` (Audit Target) | `W(op)` | `Create(op)` | `Remove(op)` | `ReqExist(op)` | `ReqAbsent(op)` | `Touch(op)` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `ADD(a, τ, v)` | $\emptyset$ | $\{a\}$ | $\{a\}$ | $\emptyset$ | $\emptyset$ | $\{a\}$ | $\{a\}$ |
| `DELETE(A)` | $\emptyset$ | $A$ | $\emptyset$ | $A$ | $A$ | $\emptyset$ | $A$ |
| `RENAME(src, dst)` **Current Code** | $\{src\}$ | $\{src, dst\}$ | $\{dst\}$ | $\{src\}$ | $\{src\}$ | $\{dst\}$ | $\{src, dst\}$ |
| `RENAME(src, dst)` **Formal Physical Spec** | $\{src, dst\}$ | $\{src, dst\}$ | $\{dst\}$ | $\{src\}$ | $\{src\}$ | $\{dst\}$ | $\{src, dst\}$ |
| `CAST(B, τ)` | $B$ | $B$ | $\emptyset$ | $\emptyset$ | $B$ | $\emptyset$ | $B$ |

### 5.2 Audit of `RENAME` Read Set (`dst` Conservative Inclusion)

Inspection of `src/dependency.py` (`compute_footprint`, lines `143–144`) vs. `src/fusion_feasibility.py` (`test_fusion_unit.py` lines `45–47`) reveals an inconsistency (Audit **A1**):

1. **Physical Execution Reads `dst`:** In the pipeline translation of `RENAME(src, dst)`:
   ```json
   {
     "$set": {
       "<dst>": {
         "$cond": {
           "if": {"$ne": [{"$type": "$<src>"}, "missing"]},
           "then": "$<src>",
           "else": {"$cond": {"if": {"$ne": [{"$type": "$<dst>"}, "missing"]}, "then": "$<dst>", "else": "$$REMOVE"}}
         }
       }
     }
   }
   ```
   When `$src` is physically absent in a document while a stray physical `$dst` exists (schemaless collection heterogeneity), stage 0 explicitly **reads `$dst`**. Notice in `dependency.py` line `143`, `read_set` contains only `frozenset({src})`, omitting `dst`, whereas Document 08 Section 7 conservatively listed `a and conservatively b`.
2. **Why Phase 2.4 Edge Topology Remains Valid Today:** Because $dst \in W(op) \cup Create(op) \cup ReqAbsent(op)$, $dst \in Touch(\text{RENAME})$ already holds in `dependency.py`. Thus, any earlier or later operation touching `dst` (`ADD dst`, `DELETE dst`, `CAST dst`, `RENAME x->dst`, `RENAME dst->y`) already intersects `write_set` / `touched_fields` and generates a dependency edge (`WAW`, `SCHEMA_REMOVE_CREATE`, `SCHEMA_COLLISION`).
3. **Why Updating `read_set` to `{src, dst}` in Phase 3 Matters:** Consider `DELETE dst` followed by `RENAME src -> dst`. Physically, if a stray doc lacked `src` and possessed `dst`, failing to run `DELETE dst` first causes `RENAME` to read and preserve stale `dst`. Under `read_set = {src}`, `analyze_pair_dependency` emits `(WAW, SCHEMA_REMOVE_CREATE, SCHEMA_COLLISION)` without `RAW`. With `read_set = {src, dst}`, it accurately labels the `RAW` hazard (`W(DELETE) ∩ R(RENAME) = {dst}`) alongside schema categories, and aligns footprint documentation cleanly with Document 08 and physical execution. *(Note: Updating `src/dependency.py` requires simultaneously updating unit assertion `test_reordering_unit.py` line `51` in Phase 3.)*

---

## 6. Four-by-Four ($4 \times 4$) Operation-Pair Dependency Matrix

Let earlier operation $o_i$ ($i < j$) and later operation $o_j$ target the **same collection** $c$ (`o_i.coll == o_j.coll`). Across the four supported SCO types, there are $4 \times 4 = 16$ ordered pairs. Distinct-collection pairs ($c_i \neq c_j$) have zero edges under restricted 4-SCO scope.

### 6.1 Pair Dependency Detection Rules (`analyze_pair_dependency`)

For intra-collection $o_i \prec_{\text{orig}} o_j$, a directed edge $i \to j$ is created whenever any condition holds:

- **Data-flow hazards:**
  - `RAW`: $W(o_i) \cap R(o_j) \neq \emptyset$
  - `WAR`: $R(o_i) \cap W(o_j) \neq \emptyset$
  - `WAW`: $W(o_i) \cap W(o_j) \neq \emptyset$
- **Logical schema-transition hazards:**
  - `SCHEMA_CREATE_USE`: $Create(o_i) \cap ReqExist(o_j) \neq \emptyset$
  - `SCHEMA_REMOVE_CREATE`: $Remove(o_i) \cap ReqAbsent(o_j) \neq \emptyset$
  - `SCHEMA_COLLISION`: $\big(ReqAbsent(o_i) \cap Create(o_j)\big) \cup \big(ReqExist(o_i) \cap Remove(o_j)\big) \cup \big(Create(o_i) \cap Create(o_j)\big) \neq \emptyset$
- **Conservative fallback guard:** $Touch(o_i) \cap Touch(o_j) \neq \emptyset$.

### 6.2 Exhaustive $4 \times 4$ Intra-Collection Matrix (Assuming Shared Field(s) on Same Collection)

When $Touch(o_i) \cap Touch(o_j) = \emptyset$, **all 16 pairs have NO edge** (`Independent` — commute under valid non-failing inputs).  
When $Touch(o_i) \cap Touch(o_j) \neq \emptyset$, the table below gives schema validity (adjacent or via intermediate steps) and the triggered dependency categories (using corrected `RENAME` `read_set = {src, dst}`):

| Earlier $o_i$ $\backslash$ Later $o_j$ | `ADD(b)` | `DELETE(B)` | `RENAME(s2, d2)` | `CAST(B, τ₂)` |
| :--- | :--- | :--- | :--- | :--- |
| **`ADD(a)`** | **Adjacent invalid** (`a=b`, Duplicate ADD). Valid iff intermediate `DELETE(a)` exists (`[WAW, SCHEMA_COLLISION]`). | **Shared $a \in B$:** Valid (`[WAW, SCHEMA_CREATE_USE, SCHEMA_COLLISION]`). Cannot reorder (`ADD` must precede `DELETE`). | **Shared `a=s2`:** Valid (`[RAW, WAW, SCHEMA_CREATE_USE]`). **Shared `a=d2`:** Adjacent invalid (requires intermediate `DELETE(a)`; `[WAW, RAW*, SCHEMA_COLLISION]`). | **Shared $a \in B$:** Valid (`[RAW, WAW, SCHEMA_CREATE_USE]`). Example: `ADD age` then `CAST age`. |
| **`DELETE(A)`** | **Shared $b \in A$:** Valid (`[WAW, SCHEMA_REMOVE_CREATE, SCHEMA_COLLISION]`). Cannot reorder (`b` must be deleted before re-adding). | **Shared $A \cap B \neq \emptyset$:** Adjacent invalid (`nonexistent`). Valid iff intermediate `ADD`/`RENAME` restores field (`[WAW, SCHEMA_COLLISION]`). | **Shared $s_2 \in A$:** Adjacent invalid (`s2` missing after `DELETE`). **Shared $d_2 \in A$:** Valid (`[WAW, RAW*, SCHEMA_REMOVE_CREATE, SCHEMA_COLLISION]`). Reordering preserves stale `d2`. | **Shared $A \cap B \neq \emptyset$:** Adjacent invalid (`CAST` nonexistent). Valid iff intermediate `ADD`/`RENAME` restores field (`[WAW, SCHEMA_COLLISION]`). |
| **`RENAME(s1, d1)`** | **Shared `b=s1`:** Valid (`[WAR, WAW, SCHEMA_REMOVE_CREATE]`; frees `s1` then adds `b`). **Shared `b=d1`:** Adjacent invalid (`[WAW, SCHEMA_COLLISION]`). | **Shared $s_1 \in B$:** Adjacent invalid. **Shared $d_1 \in B$:** Valid (`[WAR*, WAW, SCHEMA_CREATE_USE, SCHEMA_COLLISION]`). Cannot swap. | **1. Chain `d1=s2`:** Valid (`[RAW, WAW, WAR*, SCHEMA_CREATE_USE]`).<br>**2. Swap slot `s1=d2` (`b` deleted/renamed earlier):** Valid (`[WAR, WAW, SCHEMA_REMOVE_CREATE]`, cf. `a->tmp; b->a`).<br>**3. Same dst `d1=d2` / same src `s1=s2`:** Adjacent invalid (`[WAW, SCHEMA_COLLISION]`). | **Shared $d_1 \in B$:** Valid (`[RAW, WAR*, WAW, SCHEMA_CREATE_USE]`).<br>**Shared $s_1 \in B$:** Adjacent invalid (unless `s1` restored in between; `[WAR, WAW, SCHEMA_COLLISION]`). |
| **`CAST(A, τ₁)`** | **Shared $b \in A$:** Adjacent invalid (`b` already exists). Valid iff intermediate `DELETE`/`RENAME` removes `b` (`[WAR, WAW, SCHEMA_COLLISION]`). | **Shared $A \cap B \neq \emptyset$:** Valid (`[WAR, WAW, SCHEMA_COLLISION]`). Reordering `DELETE` before `CAST` causes `CAST` error/schema fail. | **Shared $s_2 \in A$:** Valid (`[WAR, RAW, WAW, SCHEMA_COLLISION]`). **Shared $d_2 \in A$:** Adjacent invalid unless `d2` removed first. | **1. Distinct $\tau_1 \neq \tau_2$, $A \cap B \neq \emptyset$:** Valid, **strictly non-commutative** (`"3.9"->Double->Int = 3` vs `"3.9"->Int` fails code `241`; `[RAW, WAR, WAW]`).<br>**2. Identical $\tau_1 = \tau_2$:** Schema-valid, physically idempotent (`[RAW, WAR, WAW]` kept conservatively ordered). |

*\*Note:* `RAW*` / `WAR*` denote hazards recorded explicitly once Audit **A1** adds `dst` to `RENAME.read_set` (`dependency.py` currently catches these pairs via `WAW` / `SCHEMA_*` on `dst`). Notice also the classic 3-step swap (`a -> tmp; b -> a; tmp -> b`, tested in `test_dependency_categories_and_swap_edges`) produces edges `(0->1)` on `a`, `(0->2)` on `tmp`, and `(1->2)` on `b`, locking all three strictly into sequence while keeping `tmp` disjoint from `b` except transitively via `a`!

---

## 7. Commutativity Theorems and Algebraic Reordering Conditions

### 7.1 Cross-Collection Commutativity (Theorem 1 — Restricted Scope)

**Condition:** Let $o_1, o_2$ be valid SCOs in the restricted 4-SCO scope targeting collections $c_1 \neq c_2$.  
**Claim:** $o_1$ and $o_2$ commute cleanly with respect to $\equiv_{\text{final}}$:

$$\llbracket o_1; o_2 \rrbracket(\Sigma, D) \equiv_{\text{final}} \llbracket o_2; o_1 \rrbracket(\Sigma, D).$$

**Proof Sketch:** Under restricted scope (`for_all=False`, $c_1 \neq c_2$, no cross-collection SCOs), $\delta_\Sigma(o_k)$ modifies only $\Sigma_{c_k}$ and $Pre_\Sigma(o_k)$ inspects only $\Sigma_{c_k}$. Physically, `db[c_k].update_many(...)` reads and writes only collection $M_{c_k}$. Because $c_1 \neq c_2$, domain updates on $(\Sigma_{c_1}, M_{c_1})$ and $(\Sigma_{c_2}, M_{c_2})$ act on disjoint state partitions, hence $\llbracket o_1 \rrbracket$ and $\llbracket o_2 \rrbracket$ commute identically on all non-failing collections.  
**Non-Generalization Boundary:** Cross-collection commutativity fails immediately if concurrent writers, database triggers, cross-collection references/copies (`Move`, `Copy`, `Reference`), or wildcard (`*`) selectors are introduced.

### 7.2 Intra-Collection Commutativity (Theorem 2 — Disjoint Footprints)

**Condition:** Let $o_1, o_2$ operate on the **same collection** $c$ on clean (non-failing) input state $(\Sigma, D)$ where `$convert` succeeds on all document values of fields in `CAST`. If:

$$Touch(o_1) \cap Touch(o_2) = \emptyset,$$

then $o_2$ is valid immediately before $o_1$, $o_1$ is valid after $o_2$, $\delta_\Sigma(o_2 \circ o_1) = \delta_\Sigma(o_1 \circ o_2)$, and $\llbracket o_1; o_2 \rrbracket(D) \equiv_{\text{final}} \llbracket o_2; o_1 \rrbracket(D)$.

**Proof Sketch:**  
1. *Schema Independence:* Since $(Create(o_1) \cup Remove(o_1)) \subseteq Touch(o_1)$ is disjoint from $(ReqExist(o_2) \cup ReqAbsent(o_2) \cup Create(o_2) \cup Remove(o_2)) \subseteq Touch(o_2)$ (and symmetrically), modifying fields in $Touch(o_1)$ cannot alter whether $Pre_\Sigma(o_2)$ holds, and schema map writes apply to disjoint key subsets of $\Sigma_c$.  
2. *Physical Per-Document Independence:* For every document $(\text{id}, \mu) \in M_c$, let $\mu|_{S}$ denote $\mu$ restricted to field set $S$. Each SCO $o_k$ reads only fields in $R(o_k) \subseteq Touch(o_k)$, writes only fields in $W(o_k) \subseteq Touch(o_k)$, and leaves all fields $f \notin W(o_k)$ bit-for-bit and BSON-type identical. Because $Touch(o_1) \cap Touch(o_2) = \emptyset$, the outputs computed by $o_1$ depend only on $\mu|_{R(o_1)}$ (untouched by $o_2$), and outputs written by $o_2$ depend only on $\mu|_{R(o_2)}$ (untouched by $o_1$). Assuming both `$convert` operations succeed without aborting mid-collection, final field presence, scalar values, and BSON types on every document are identical regardless of execution order.  
3. *Non-Clamped BSON Key Order:* Because BSON serializes newly added fields at the tail of top-level keys (`ADD(a); ADD(b)` vs `ADD(b); ADD(a)`), top-level key order differs and is excluded by $\equiv_{\text{final}}$ (Section 3.3).

### 7.3 Note on Constrained Shared-Field Cases (`CAST` Idempotence)

The sole shared-field valid pair where $\llbracket o_1; o_2 \rrbracket \equiv_{\text{final}} \llbracket o_2; o_1 \rrbracket$ on clean data is identical repeated casting `CAST(a, τ); CAST(a, τ)`. Our formal dependency specification **retains** an ordering edge `i -> j` here (`WAW`) because dropping it yields zero stage-consolidation benefit (Section 13 refuses self-overlapping `$set` merges anyway) while weakening uniform simplicity of the $Touch(o_1) \cap Touch(o_2) = \emptyset$ invariant.

---

## 8. Baseline Algorithms (`B1`, `B2`, and `C1`)

All baselines validate `(initial_schema, operations)` upfront using `LogicalSchemaValidator` and enforce `require_non_empty_collections=True` before mutating MongoDB.

### 8.1 `B1` — Adapted Orion Sequential Executor (`src/executor.py`, Config `A`)

```text
ALGORITHM B1_SEQUENTIAL(db, initial_schema, operations):
  1. final_schema <- LogicalSchemaValidator.validate_and_apply_sequence(initial_schema, operations)
  2. Verify target collections exist in db and each has >= 1 document (unless check disabled).
  3. For each op in operations (preserving exact original order):
       cmd <- generate_mongodb_operation(op)
       result <- db[cmd.collection].update_many({}, cmd.update_spec, upsert=cmd.upsert)
       If PyMongoError: raise MigrationExecutionError(..., rolled_back=False)
  4. Return ExecutionResult(records, final_schema)
```

- **Profile:** $|operations|$ PyMongo `update_many` calls $\to$ $|operations|$ wire `update` commands (`updates` array length `1`). Note `ADD_ATTR` uses `upsert=True`, while `DELETE`, `RENAME`, and `CAST_ATTR` use `upsert=False`.

### 8.2 `B2` — Adapted Orion Consecutive `bulkWrite` Baseline (*Pending Phase 3 Implementation*)

`B2` faithfully models Orion's inspected `Orion2MongoDB.xtend` (lines `169–208`) and `OrionUtils.haveSameSelector` (lines `29–35`) grouping mechanism over the restricted 4-SCO domain:

```text
ALGORITHM B2_ORION_BULKWRITE(db, initial_schema, operations):
  1. final_schema <- LogicalSchemaValidator.validate_and_apply_sequence(initial_schema, operations)
  2. Verify target collections exist and are non-empty.
  3. Partition operations into maximal CONTIGUOUS runs R_1, R_2, ..., R_m
     such that within each run R_k, all operations target the same collection c_k
     (no reordering across runs; matches Orion consecutive same-selector check).
  4. For each contiguous run R_k targeting collection c_k:
       specs <- [UpdateMany({}, cmd.update_spec, upsert=cmd.upsert)
                 for cmd in (generate_mongodb_operation(op) for op in R_k)]
       Execute db[c_k].bulk_write(specs, ordered=True)
       # Note: For len(R_k) == 1, update_many vs bulk_write([1], ordered=True) produces identical
       # wire format {update: c_k, updates: [entry], ordered: True}; bulk_write uniformly handles all runs.
  5. Return B2ExecutionResult(run_records, bulk_call_count=m, logical_op_count=len(operations), final_schema)
```

- **Verified PyMongo `4.20.2` / MongoDB `8.0.38` Wire Behavior (from exploratory `CommandListener` probe):** `db[c].bulk_write([UpdateMany(...), ...], ordered=True)` sends **1 wire `update` command per contiguous run** (or chunked by `maxWriteBatchSize = 100,000` / `maxMessageSizeBytes = 48 MB` if exceeded), with `updates` array length equal to $|R_k|$ and `ordered: True`. Critically, unlike `C1`, **each SCO in `B2` remains a separate update entry (`updates[r]`)** executed sequentially on the server rather than fused into one aggregation update pipeline!
- **Equivalence to `B1`:** Executing `UpdateMany` entries sequentially with `ordered=True` produces identical document-by-document pass execution to `B1` (`ADD` keeps `upsert=True`, individual stage commands preserved).

### 8.3 `C1` — Original-Order Pipeline Fusion (`feasibility_configs.py`, Config `B`)

```text
ALGORITHM C1_ORIG_ORDER_FUSION(initial_schema, operations):
  1. Partition operations into maximal contiguous same-collection runs R_1, ..., R_m (no reordering).
  2. For each run R_k:
       (fusion_plan, next_schema) <- build_fused_pipeline(R_k, working_schema)
       # Concatenates translate_sco_to_pipeline_stages(op) without stage consolidation.
       # upsert = (len(R_k) == 1 and isinstance(R_k[0], AddAttrOp))
       Emit batch(c_k, fusion_plan.pipeline_stages, upsert=fusion_plan.upsert)
```

---

## 9. Stable Collection Grouping Algorithm (`C2` / `G2` Control — `src/grouping.py`)

`C2` isolates the effect of **cross-collection grouping + order-preserving pipeline fusion** without intra-collection reordering or stage consolidation:

```text
ALGORITHM C2_STABLE_GROUPING_AND_FUSION(initial_schema, operations, order_mode="first_seen"):
  1. original_final <- LogicalSchemaValidator.validate_and_apply_sequence(initial_schema, operations)
  2. Partition operations stably into per-collection lists:
       buckets <- ordered_dict()
       For op in operations:
         buckets[op.collection].append(op)
  3. collection_order <- keys(buckets) if order_mode == "first_seen" else sorted(keys(buckets))
  4. grouped_ops <- concatenate(buckets[c] for c in collection_order)
  5. grouped_final <- LogicalSchemaValidator.validate_and_apply_sequence(initial_schema, grouped_ops)
  6. For each collection c in collection_order:
       Build unconsolidated fused pipeline for buckets[c] via build_fused_pipeline(...)
       Emit exactly 1 batch update_many per target collection c.
```

- **Complexity:** $O(n + M)$ where $M = \sum |Touch(op_i)|$ (hash bucketing + two linear schema validation passes).
- **Structural Property:** Under the restricted 4-SCO scope, `C2` (`G2`) **already achieves the global minimum `update_many` count** ($K = |\text{distinct target collections}|$). Neither `C4` nor `P1` reduces `update_many` requests below `C2`.

---

## 10. Full Dependency Graph Construction (`src/dependency.py`)

Used by the full DAG configuration (`P1` / Phase 2.4 `E`) and as a structural validation oracle across Phase 3:

```text
ALGORITHM BUILD_DEPENDENCY_GRAPH(operations, initial_schema):
  1. Validate operations against initial_schema via LogicalSchemaValidator.
  2. For i = 0 to n - 1:
       fp[i] <- compute_footprint(i, operations[i])   # Recommended Phase 3 fix A1: RENAME.read_set = {src, dst}
  3. Initialize empty adjacency lists adj[0..n-1] and in_degree[0..n-1] = 0.
  4. For i = 0 to n - 1:
       For j = i + 1 to n - 1:
         If fp[i].collection != fp[j].collection: continue
         cats <- []
         If fp[i].write_set & fp[j].read_set: cats.append(RAW)
         If fp[i].read_set  & fp[j].write_set: cats.append(WAR)
         If fp[i].write_set & fp[j].write_set: cats.append(WAW)
         If fp[i].created_fields & fp[j].required_existing_fields: cats.append(SCHEMA_CREATE_USE)
         If fp[i].removed_fields & fp[j].required_absent_fields:   cats.append(SCHEMA_REMOVE_CREATE)
         If collision(fp[i], fp[j]): cats.append(SCHEMA_COLLISION)
         shared <- fp[i].touched_fields & fp[j].touched_fields
         If cats or shared:
           If not cats: cats.append(SCHEMA_COLLISION)
           Add directed edge (i -> j, categories=cats, shared_fields=sorted(shared))
           adj[i].append(j); in_degree[j] += 1
  5. Run Kahn acyclicity check (_verify_acyclic). Never drop operations; raise DependencyAnalysisError on cycle.
  6. Return DependencyGraph(footprints, edges, adj, in_degree).
```

- **Acyclicity Guarantee:** Every edge $(i \to j)$ satisfies $i < j$ by construction, so any edge set produced by Step 4 forms a topological order $(0, 1, \dots, n-1)$ and is guaranteed acyclic unless corrupted externally.
- **Complexity Note (Audit A2/A3):** Current all-pairs loop runs in $\Theta(n^2 \cdot f_{\max})$ time and stores $O(n^2)$ edges in dense conflict chains. (Section 19 analyzes sparse per-field chaining optimization cleanly for Phase 3.)

---

## 11. Deterministic Dependency-Aware Topological DAG Scheduler (`P1` / Phase 2.4 `E`)

### 11.1 Stage-Family Mapping

Define `_consolidation_family(op)` reflecting compatible MongoDB aggregation pipeline stages:

$$\text{family}(op) = \begin{cases} \text{"SET\_ADD"} & \text{if } op \in \{\text{AddAttrOp}, \text{CastAttrOp}\} \\ \text{"UNSET"} & \text{if } op = \text{DeleteFeatureOp} \\ \text{"RENAME"} & \text{if } op = \text{RenameFeatureOp} \end{cases}$$

### 11.2 Current `scheduler.py` Specification (`P1-Baseline`)

```text
ALGORITHM P1_DAG_SCHEDULE(operations, initial_schema):
  1. original_final <- LogicalSchemaValidator.validate_and_apply_sequence(initial_schema, operations)
  2. graph <- build_dependency_graph(operations, initial_schema)
  3. in_deg <- copy(graph.in_degrees)
     ready <- sorted([i for i in 0..n-1 if in_deg[i] == 0])
     scheduled <- []; current_coll <- None; last_family <- {}
  4. While ready is non-empty:
       same_coll <- [i for i in ready if fp[i].collection == current_coll]
       If same_coll is non-empty:
         active_fam <- last_family.get(current_coll)
         same_fam <- [i for i in same_coll if active_fam is not None and family(op[i]) == active_fam]
         If same_fam is non-empty:
           chosen <- min(same_fam)
         Else:
           # Prefer SET_ADD or UNSET over RENAME barriers; break ties by smallest original index
           chosen <- min(same_coll, key=lambda i: (1 if family(op[i]) == "RENAME" else 0, i))
       Else:
         chosen <- min(ready)   # Collection switch or initial pick: smallest original index
       Remove chosen from ready; append chosen to scheduled
       current_coll <- fp[chosen].collection
       last_family[current_coll] <- family(op[chosen])
       For nxt in graph.adjacency[chosen]:
         in_deg[nxt] -= 1
         If in_deg[nxt] == 0: ready.append(nxt)
       sort(ready)
  5. Post-check: verify_dependency_order_preserved(graph, scheduled_ops) AND
     revalidate scheduled_ops via LogicalSchemaValidator. On any exception, fall back to original operations.
  6. Fuse per collection and consolidate via shared consolidate_pipeline_stages(...) (Section 13).
```

### 11.3 Proven Invariant: Minimal Collection Switching (`first_seen` Continuity)

**Proposition:** Under the restricted 4-SCO model, `P1_DAG_SCHEDULE` visits each collection **in a single contiguous run** ordered identically to `C2` (`first_seen` collection order).  
**Proof:** All DAG edges satisfy $\text{coll}(i) = \text{coll}(j)$. While unscheduled operations exist in `current_coll`, the collection sub-DAG is finite and acyclic, so at least one remaining node in `current_coll` has zero unscheduled predecessors and therefore resides in `ready`, preventing `same_coll` from ever becoming empty before `current_coll` finishes. When `current_coll` finishes, every untouched collection $c'$ still has its first original operation $\min\{i \mid \text{coll}(i) = c'\}$ in `ready` (since it had zero earlier same-collection operations), so `min(ready)` always selects the next collection in `first_seen` order.

### 11.4 Critical Behavioral Finding (`K1` Heuristic Suboptimality)

In `scheduler.py` lines `118–123`, forcing `RENAME` last during a stage-family switch causes a verified suboptimality (`K1`, empirically confirmed in `probe_phase25.py`):

- On `[DEL d1, RENAME a->b, ADD x, CAST b]`: `P1` emits `[DEL d1, ADD x, RENAME a->b, CAST b]` $\to$ **`5` pipeline stages** (it places `ADD x` before `RENAME a->b`, splitting `CAST b` behind `RENAME`). Executing `RENAME a->b` before `ADD x` yields **`4` pipeline stages** (`DEL d1`, `RENAME(2)`, merged `$set{x, b}`).
- Conversely, when multiple independent `RENAME`s precede `CAST`s interleaved with `ADD` (`K2`: `[RENAME a->b, ADD x, CAST b, RENAME c->d, ADD y, CAST d]`), `P1`'s `active_fam == "RENAME"` clustering runs both `RENAME`s first and merges all four `SET_ADD`s into one `$set` (`5` stages vs `6` in `C4`).

**Phase 3 Versioning Rule:** Any improved DAG priority heuristic (e.g., lookahead preferring `RENAME` when it immediately unblocks an op of the next non-empty family before entering that family, or exact shortest-stage dynamic programming within single collections) must be versioned separately (e.g., `P1b`) so `P1` (`scheduler.py`) comparisons remain transparent and reproducible.

---

## 12. Simple Dependency-Preserving Greedy Scheduler (`C4` — *New Phase 3 Specification*)

### 12.1 Design Goals & Fairness Constraints

Per Document 08 Section 25, `C4` must:
1. **Avoid artificial weakening:** exploit cross-collection grouping (`G2`) and safe intra-collection stage-family clustering whenever disjoint fields allow reordering;
2. **Preserve genuine algorithmic simplicity:** construct **zero** pairwise `DependencyGraph`, `DependencyEdge` objects, `adjacency` lists, or Kahn in-degree arrays;
3. **Share the exact consolidation engine:** invoke the identical `consolidate_pipeline_stages(...)` implementation (Section 13) used by `C3` and `P1`.

### 12.2 Algorithm: `G2` + Rolling-Barrier Batch Flusher (`C4`)

```text
ALGORITHM C4_SIMPLE_GREEDY_SCHEDULER(initial_schema, operations):
  1. original_final <- LogicalSchemaValidator.validate_and_apply_sequence(initial_schema, operations)
  2. Group operations stably by collection using C2 (first_seen buckets):
       buckets[c] <- [op for op in operations if op.collection == c]
  3. scheduled_batches_ops <- {}
     For each collection c in collection_order:
       work <- list(buckets[c])
       reordered_c <- []
       While work is non-empty:
         seed <- work[0]
         target_fam <- family(seed)
         If target_fam == "RENAME":
           reordered_c.append(seed)
           work <- work[1:]
           Continue
         batch <- [seed]
         deferred <- []
         blocked_fields <- empty_set()   # Union of Touch(d) for all skipped operations in deferred
         For op in work[1:]:
           t_op <- Touch(op)   # ADD:{attr}, DELETE:set(attrs), CAST:set(attrs), RENAME:{src, dst}
           If family(op) == target_fam and is_disjoint(t_op, blocked_fields):
             batch.append(op)   # Safely advances past EVERY operation currently in deferred
           Else:
             deferred.append(op)
             blocked_fields.update(t_op)
         reordered_c.extend(batch)
         work <- deferred
       scheduled_batches_ops[c] <- reordered_c
  4. scheduled_ops <- concatenate(scheduled_batches_ops[c] for c in collection_order)
  5. Revalidate scheduled_ops against initial_schema via LogicalSchemaValidator.
     (Fallback to C2 stable-grouped sequence on any unexpected validation exception.)
  6. For each collection c in collection_order:
       plan, _ <- build_fused_pipeline(scheduled_batches_ops[c], working_schema)
       cons <- consolidate_pipeline_stages(plan.per_operation_translations)
       Emit batch(c, cons.stages_after, upsert=plan.upsert)
```

### 12.3 Formal Soundness and Termination Proof for `C4`

- **Termination:** In every `while work:` iteration, at least `seed = work[0]` is removed from `work`, so $|work|$ decreases strictly by $\ge 1$; the loop executes at most $|buckets[c]|$ iterations.
- **Dependency & Order Preservation:** Inside a single pass, `work` is partitioned preserving relative order into `batch` (`work[0]` plus matching-family operations) followed by `deferred`. Suppose $op_b \in \text{batch}$ originally appeared after $op_d \in \text{deferred}$ (`idx(op_d) < idx(op_b)`). At the moment $op_b$ was added to `batch`, $op_d$ was already inside `deferred`, hence $Touch(op_d) \subseteq \text{blocked\_fields}$ and $Touch(op_b) \cap Touch(op_d) = \emptyset$. By Theorem 2 (Section 7.2), $op_b$ commutes past $op_d$. Moreover, relative order among any two operations both in `batch` (e.g., `ADD tier` then `CAST tier` when `DELETE d1` sat between them) or both in `deferred` is strictly preserved. By induction over batches, every `reordered_c` is reachable from `buckets[c]` via a sequence of valid disjoint-footprint adjacent swaps, preserving every dependency edge and exact final equivalence $\equiv_{\text{final}}$!
- **Strength Check (`C4` vs `P1`):** Across standard workloads interleaving independent `ADD`, `CAST`, `DELETE` and chained `ADD->CAST` (`demo_reordering_feasibility.py` and Scenarios `01–15` in `test_reordering_integration.py`), `C4` reproduces `P1`'s stage count; on `K1` (`[DEL d1, RENAME a->b, ADD x, CAST b]`) `C4` actually achieves `4` stages vs `5` in current `P1`, whereas on dual-`RENAME` barrier workload `K2`, `P1` achieves `5` stages vs `6` in `C4`. Thus `C4` is a genuinely strong, unweakened baseline.

---

## 13. Operation Fusion and Shared Pipeline Stage Consolidation (`C3`, `C4`, `P1`)

### 13.1 Fused Pipeline Construction (`src/fusion_feasibility.py`)

For a contiguous single-collection sequence `ops = [o_0, ..., o_{m-1}]`, `build_fused_pipeline`:
1. Validates scope and schema preconditions sequentially if `initial_schema` is provided.
2. Concatenates `translate_sco_to_pipeline_stages(o_k)` into an ordered stage array.
3. Sets `upsert = (len(ops) == 1 and isinstance(ops[0], AddAttrOp))` (note Audit **A7**).

### 13.2 Shared Adjacent-Stage Consolidation (`src/stage_consolidation.py`)

Shared identically by `C3` (Phase 2.4 `D`), `C4`, and `P1` (Phase 2.4 `E`):

Each translated stage is tagged `(source_kind, stage_dict, is_protected)` with `is_protected = (source_kind == "RENAME")`. A left-to-right greedy pass attempts to merge `out[-1]` (`left`) with `nxt` (`right`):

1. **Protected Boundary Check:** If `left.is_protected or right.is_protected`, refuse merge (`RENAME` `$set` + `$unset` stay separate).
2. **`$unset` + `$unset` Rule:** Let $U_1, U_2$ be the field lists of `left["$unset"]` and `right["$unset"]`. Merge into `{"$unset": U_1 + U_2}` iff $U_1 \cap U_2 = \emptyset$.
3. **`$addFields`/`$set` Rule:** Let $op_1, op_2 \in \{\text{"\$addFields"}, \text{"\$set"}\}$ with field-expression mappings $M_1, M_2$.
   - Write set $W_k = \text{dom}(M_k)$.
   - Read set $R_2 = \bigcup_{expr \in M_2.\text{values}()} \text{extract\_referenced\_fields}(expr)$, where `extract_referenced_fields` recursively collects `"$field"` root names (splitting at `"."`), ignores `"$$..."` system variables, and **returns $\emptyset$ immediately for any dict containing key `"$literal"`**.
   - Refuse if $W_1 \cap W_2 \neq \emptyset$ (write-write conflict / overwrite, e.g., `CAST v` + `CAST v`, `ADD age` + `CAST age`).
   - Refuse if $W_1 \cap R_2 \neq \emptyset$ (read-after-write hazard, e.g., merged stage would evaluate `$set` expressions in parallel against pre-update fields rather than post-`left` fields).
   - Otherwise merge into `{merged_op: {**M_1, **M_2}}` where `merged_op = "$addFields"` if `op_1 == op_2 == "$addFields"`, else `"$set"`.
4. **All Other Operator Pairs:** Refuse cleanly (e.g., `$set` vs `$unset`).

### 13.3 Atomic Multi-Attribute Boundary & Optional Future Rules

- **Multi-attribute SCO atomicity:** An operation `CastAttrOp(c, ("a", "b"), INT)` produces one `$set` stage `{"a": ..., "b": ...}`. If preceded by `AddAttrOp(c, "a", STRING, "1")`, `W1 ∩ W2 = {"a"}` refuses consolidation of the whole `CAST` stage even though field `"b"` alone is disjoint. Splitting multi-attribute SCOs is omitted to preserve 1-to-1 SCO traceability and uniform baseline comparison (`Document 08` Section 25).
- **Evaluated but excluded from shared Phase 3 baseline (`C3`/`C4`/`P1`):**
  - *Unprotecting `RENAME` endpoints* (merging disjoint preceding `SET_ADD` into `RENAME`'s `$set` stage or disjoint following `DELETE` into `RENAME`'s `$unset` stage): sound when $W_1 \cap (W_{\text{ren}} \cup R_{\text{ren}}) = \emptyset$, excluded currently to keep `RENAME` semantics self-contained and uniform.
  - *Algebraic forwarding (`ADD age: String("42")` + `CAST age -> Int`)*: requires expression inlining inside `$convert`, excluded to avoid conflating algebraic constant folding with scheduling/stage fusion.

---

## 14. Unsupported Cases, Safety Boundaries, and Failure Handling

| Condition | Detection Point | Action / Exception |
| :--- | :--- | :--- |
| Wildcard `*` or `for_all=True` | `LogicalSchemaValidator` / `build_fused_pipeline` | Raise `UnsupportedOperationError` / `FusionRejectionError` |
| Variation predicate (`selector_variations != ()`) | `LogicalSchemaValidator` / `build_fused_pipeline` | Raise `UnsupportedOperationError` / `FusionRejectionError` |
| Nested path (`"." in field`), `_id`, leading `"$"`, untrimmed/empty | `LogicalSchemaValidator` / `build_fused_pipeline` | Raise `UnsupportedOperationError` / `FusionRejectionError` |
| Non-existent collection / missing `DELETE`/`CAST`/`RENAME` src | `LogicalSchemaValidator` | Raise `SchemaValidationError` |
| Duplicate `ADD ATTR` or `RENAME` to existing logical field or `src == dst` | `LogicalSchemaValidator` / `build_fused_pipeline` | Raise `SchemaValidationError` / `FusionRejectionError` |
| Duplicate field names within one `DeleteFeatureOp` / `CastAttrOp` | `LogicalSchemaValidator` | Raise `SchemaValidationError` |
| `CAST` to `Timestamp (17)`, `List`, `Set`, `Tuple`, `Map`, `Null` | `get_cast_bson_type_code` / `LogicalSchemaValidator` | Raise `ValueError` / `UnsupportedOperationError` |
| `ADD` with `OMITTED` default for `Identifier` or `Timestamp` | `resolve_add_default` | Raise `ValueError` / `SchemaValidationError` |
| Missing/empty target collection in live MongoDB | `SequentialExecutor` / `execute_configuration` (`require_non_empty_collections=True`) | Raise `SchemaValidationError` before executing writes |
| Nested invalid BSON inside `ADD` `List`/`Map` default (**Audit A5**) | Currently uncaught until PyMongo BSON serialization (`probe_phase25.py`) | Documented defect; Phase 3 recursive validator proposed |
| Dependency cycle (external/corrupted DAG) | `_verify_acyclic` | Raise `DependencyAnalysisError` (never drops ops) |
| Server-side invalid `$convert` runtime failure | MongoDB `WriteError` (code `241`) | Raise `MigrationExecutionError(..., rolled_back=False)` |
| Single pipeline $> 1000$ stages | MongoDB `8.0.38` server rejection (`WriteError code 7749501`) | Empirically verified (`probe_limits.py`); requires stage consolidation or chunked sub-pipelines in production |

---

## 15. Formal Correctness Argument

**Claim:** For every finite sequence $S = [o_0, \dots, o_{n-1}]$ valid under `LogicalSchemaValidator(initial_schema)` within the restricted 4-SCO scope, executed over any live MongoDB database $D^{(0)}$ where every target collection exists, is non-empty ($\ge 1$ doc), and contains conversion-valid values (no runtime `$convert` error), every configuration in $\{\text{B1}, \text{B2}, \text{C1}, \text{C2}, \text{C3}, \text{C4}, \text{P1}\}$ terminates and satisfies:

$$\text{Exec}_{cfg}(\Sigma^{(0)}, D^{(0)}, S) \;\equiv_{\text{final}}\; \text{Exec}_{\text{B1}}(\Sigma^{(0)}, D^{(0)}, S).$$

### Proof Decomposition (Structured 5-Lemma Argument)

1. **Lemma 1 ($B1 \equiv B2$):** `B2` partitions $S$ into contiguous same-collection runs without reordering any operations and emits identical per-operation `UpdateMany({}, update_spec, upsert=cmd.upsert)` requests inside `bulk_write(..., ordered=True)`. Under MongoDB ordered write execution, operations execute strictly in sequential script order on identical documents, preserving exact final database state and logical schema.
2. **Lemma 2 (Single-SCO Pipeline Translation Soundness):** On any collection with $\ge 1$ document (`upsert` unreachable after existing docs prevent empty upsert), for each SCO $o$:
   - `ADD_ATTR`: `$addFields` and `generate_mongodb_operation` emit identical `{"$addFields": {a: {"$literal": v_lit}}}`.
   - `DELETE`: aggregation `{"$unset": [A]}` removes the exact same keys from $\text{dom}(\mu)$ as modifier `{"$unset": {a: 1}}` (with no effect on missing keys).
   - `RENAME`: two-stage pipeline `[$set(dst via $cond($type != "missing", ... $$REMOVE)), $unset([src])]` produces $\llbracket \text{RENAME}(src, dst) \rrbracket(\mu)$ identically to modifier `{"$rename": {src: dst}}` across all 4 combinations of `src`/`dst` presence/null/missing states (`test_raw_rename_existing_destination_edge_cases` & `test_fusion_integration.py`).
   - `CAST_ATTR`: both emit identical `[{"$set": {b: {"$convert": {"input": "$b", "to": code}}}}]`.
3. **Lemma 3 (Pipeline Composition Equivalence — `C1`):** By structural induction on run length $r \ge 1$ within a collection, MongoDB aggregation pipeline update executes stage $k+1$ against the document state output by stage $k$ for each matched document ($\forall doc$, `filter={}`). Hence evaluating concatenated translations $[T(o_1), \dots, T(o_r)]$ per document produces identical per-document maps $M'_c$ to applying $\llbracket o_1 \rrbracket, \dots, \llbracket o_r \rrbracket$ sequentially across the collection whenever `$convert` does not fail mid-run and `upsert=True` on non-empty collection acts as a no-op insert condition. Thus $C1 \equiv_{\text{final}} B1$.
4. **Lemma 4 (Permutation Equivalence — `C2`, `C4`, `P1`):** Let $\pi(S)$ be the reordered operation sequence produced by `C2` (`G2`), `C4` (`Rolling-Barrier Batch Flusher`), or `P1` (`DAG Topological Sort`).
   - Any dependency-preserving permutation $\pi(S)$ of $S$ (where every pair $(o_i, o_j)$ with $i < j$ and $\text{coll}(o_i) = \text{coll}(o_j)$ sharing any touched field maintains $\text{pos}_\pi(o_i) < \text{pos}_\pi(o_j)$) can be obtained from $S$ via a finite sequence of adjacent swaps of operations that are either on **distinct collections** (Theorem 1, Section 7.1) or **same-collection with disjoint touched fields** (Theorem 2, Section 7.2).
   - By finite induction over adjacent commuting swaps, $\llbracket \pi(S) \rrbracket \equiv_{\text{final}} \llbracket S \rrbracket$. Coupled with Lemma 3, unconsolidated fusion of $\pi(S)$ satisfies $C2 \equiv_{\text{final}} B1$, and pre-consolidation `C4` / `P1` match `B1`.
5. **Lemma 5 (Adjacent Stage Consolidation Soundness — `C3`, `C4`, `P1`):**
   - *Case `$unset` + `$unset` ($U_1 \cap U_2 = \emptyset$):* Removing disjoint key sets $U_1$ then $U_2$ yields $(\mu \setminus U_1) \setminus U_2 = \mu \setminus (U_1 \cup U_2)$, identical to single `{"$unset": U_1 + U_2}`.
   - *Case `$addFields`/`$set` + `$addFields`/`$set` ($W_1 \cap W_2 = \emptyset \land W_1 \cap R_2 = \emptyset$):* Let stage 1 evaluate expressions $E_1$ on input $\mu$ writing keys $W_1$, producing $\mu_1 = \mu[W_1 \mapsto E_1(\mu)]$. Stage 2 evaluates expressions $E_2$ referencing only fields in $R_2$ (outside `"$literal"` trees). Since $W_1 \cap R_2 = \emptyset$, for every $f \in R_2$, $\mu_1(f) = \mu(f)$, so $E_2(\mu_1) = E_2(\mu)$! Since $W_1 \cap W_2 = \emptyset$, overwriting keys $W_2$ does not clobber any key in $W_1$, yielding $\mu_1[W_2 \mapsto E_2(\mu_1)] = \mu[W_1 \mapsto E_1(\mu),\; W_2 \mapsto E_2(\mu)]$, which is the exact parallel evaluation semantics of a single merged `{merged_op: {**M_1, **M_2}}` stage! Protected `RENAME` boundaries remain untouched. $\blacksquare$

---

## 16. Counterexample Analysis and Phase 3 Audit Recommendations

All adversarial cases below were constructed to test edge cases of the current implementation (`probe_phase25.py` and `probe_limits.py` verified empirically against MongoDB `8.0.38` and live `src.*` modules):

| ID | Scenario / Construction | Observed Outcome & Technical Lesson |
| :--- | :--- | :--- |
| **K1** | `[DEL d1, RENAME a->b, ADD x, CAST b]` (`probe_phase25.py`) | **`P1` (`scheduler.py`) loses to `C4` (`5` vs `4` stages):** `P1` switches from `UNSET` (`DEL d1`) and pushes `RENAME` behind `ADD x`, blocking `CAST b` behind `RENAME` (`DEL`, `ADD`, `RENAME(2)`, `CAST`). `C4` runs `RENAME` then merges `ADD x + CAST b` (`4` stages). |
| **K2** | `[RENAME a->b, ADD x, CAST b, RENAME c->d, ADD y, CAST d]` (`probe_phase25.py`) | **`P1` beats `C4` (`5` vs `6` stages):** `P1` stays in `active_family="RENAME"`, drains both `RENAME`s first (`4` stages), then merges all `4` `SET_ADD`s (`1` stage) = `5` stages. `C4` stops `SET_ADD` batch 1 before `CAST d`, leaving `6` stages. |
| **K3** | `[ADD a(1), ADD b(2)]` on empty collection with `require_non_empty_collections=False` | **`B1`/`B2` vs `C1`..`P1` divergence:** `B1` runs first `ADD` with `upsert=True`, creating `1` document then adding `b=2`; `C1`..`P1` set `upsert=False` on multi-op batches, leaving `0` documents. Guarding with `require_non_empty_collections=True` prevents this cleanly. |
| **K4** | `CAST v("3.9") -> Double -> Int` vs `Int -> Double` (`probe_phase25.py`) | **Same-field distinct-target `CAST` non-commutativity:** `Double -> Int` yields `int(3)`, whereas `Int -> Double` aborts immediately with `WriteError code 241` (`Did not consume whole string`). |
| **K5** | `ADD tags: List([2**40])`; `ADD meta: Map({"nested": object()})` (`probe_phase25.py`) | **Audit A5 (`types.py` lines `207, 217`):** Shallow validation accepts `int64` overflow inside `List` and non-BSON `object()` inside nested `Map`; fails silently (`NumberLong`) or throws late driver encoding errors instead of early `ValueError`. |
| **K6** | Stray physical doc `{_id: "d", dst: "keep"}` (missing `src`) under `RENAME(src, dst)` | **Audit A1 (`dependency.py` line `143`):** Pipeline stage 0 physically reads `$dst` in `else` branch. If a prior `DELETE dst` was missed/reordered, stale `dst` leaks into result; confirms `read_set = {src, dst}`. |
| **K7** | `1,001` independent `ADD` / `DELETE` stages in one unconsolidated pipeline (`probe_limits.py`) | **MongoDB `8.0.38` hard stage ceiling:** `update_many` succeeds at `1,000` stages and fails at `1,001` with `WriteError code 7749501` (`Pipeline length must be no longer than 1000 stages.`). Unconsolidated `C1`/`C2` hits ceiling without chunking, while `C3`/`C4`/`P1` collapse to `1–2` stages. |
| **K8** | Attempting `[{"$redact": "$$KEEP"}]` inside `update_many` (`probe_phase25.py`) | **Doc verification:** Empirically rejected on MongoDB `8.0.38` with `WriteError code 72` (`$redact is not allowed to be used within an update`). Only `$addFields`/`$set`, `$project`/`$unset`, `$replaceRoot`/`$replaceWith` work in update pipelines. |
| **K9** | `[ADD new_f(1), DELETE exist_f, ADD exist_f(2)]` (`test_fusion_integration.py`) | **BSON key-order difference + non-atomic invalid `$convert`:** Key insertion order differs from `B1`; on invalid `$convert`, multi-stage pipeline and `B1` stop at different document counts without rollback. |

### Proposed Phase 3 Fixes (Not Yet Applied to Keep Phase 2.4 Snapshot Clean)

1. **`src/dependency.py` (Audit A1/A3):** Update `RenameFeatureOp` `read_set` to `frozenset({src, dst})` (plus update `test_reordering_unit.py` line `51`), switch `_verify_acyclic` to `collections.deque.popleft()`, and optionally support positional verification handles alongside object identity.
2. **`src/types.py` (Audit A5):** Add recursive `_validate_bson_literal_value` inside `resolve_add_default` for `LIST`/`SET`/`TUPLE`/`MAP` elements (checking `int32` range vs intentional `int`/`float`/`bool`/`str`/`ObjectId`/nested containers).
3. **`src/scheduler.py` (`P1` Versioning Note):** Preserve existing `scheduler.py` behavior (or tag an explicitly versioned `P1_lookahead` variant in Phase 3) rather than silently altering Phase 2.4 `E` baseline behavior.
4. **Stage-count & BSON-size pre-flight check (K7):** Warn or sub-batch any single-collection pipeline exceeding `1,000` stages or `16 MB` (`16,777,216` bytes) `maxBsonObjectSize`.

---

## 17. MongoDB 8.0.38 Execution Constraints, Cost Model, and Optimization Interactions

### 17.1 Verified Update-Pipeline Stage Support & Server Limits

Based on official MongoDB manual specifications (`Updates with Aggregation Pipeline` and `MongoDB Limits and Thresholds`) cross-verified empirically on local MongoDB `8.0.38` (`probe_phase25.py`, `probe_limits.py`):

- **Supported Update Pipeline Stages:** `$addFields` (alias `$set`), `$project` (alias `$unset`), and `$replaceRoot` (alias `$replaceWith`). Stages such as `$redact` (`code 72`), `$match`, `$group`, and `$sort` are disallowed inside `update`/`updateMany`.
- **Stage Count Ceiling:** Maximum **1,000 stages** per update pipeline (`WriteError code 7749501` verified at `1,001`).
- **Document & Wire Ceilings:** `maxBsonObjectSize = 16,777,216` bytes (`16 MB`), `maxMessageSizeBytes = 48,000,000` bytes (`48 MB`), `maxWriteBatchSize = 100,000` operations per `update` command batch.

### 17.2 Six-Layer Execution Cost Model (Separating Structure from Runtime)

Phase 3 instrumentation must measure and report these distinct cost layers independently:

| Layer | Observable Metric | Expected Behavior (`B1` $\to$ `B2` $\to$ `C2` $\to$ `P1`) | Measurement Mechanism |
| :--- | :--- | :--- | :--- |
| **1. Driver Calls** | PyMongo API invocations | $N$ (`B1`) $\to$ $|runs|$ (`B2`/`C1`) $\to$ $K$ (`C2`..`P1`) | Benchmark runner counters |
| **2. Wire Commands** | Network `update` RPC count | Same as Driver Calls unless batch $>100\text{k}$ / `48 MB` | PyMongo `CommandListener` (`started`) |
| **3. Update Entries** | Sum of `len(command["updates"])` | $N$ (`B1`/`B2`) $\to$ $|runs|$ (`C1`) $\to$ $K$ (`C2`..`P1`) | `CommandListener` (`event.command["updates"]`) |
| **4. Emitted Stages** | `stages_after_consolidation` | Lower in `C3`/`C4`/`P1` than `C1`/`C2` | Plan metadata |
| **5. Physical Scans** | `totalDocsExamined`, `COLLSCAN` count, `nWouldModify` | Hypothesis: $N$ scans (`B1`/`B2`) vs $K$ scans (`C2`..`P1`); **must be measured** | `db.command({"explain": {"update": ...}, "verbosity": "executionStats"})` & `system.profile` |
| **6. Wall-Clock Time** | End-to-end & server execution ms | Depends on storage writes, CPU expression eval, IPC & planning | `time.perf_counter()` + profiler `millis` |

### 17.3 Empirical Finding on `explain("update")` Visibility & Internal Pipeline Optimization

MongoDB's Aggregation Pipeline Optimization manual documents stage coalescence (`$sort + $limit`, `$match` pushdown) for read `aggregate` cursors, and in update pipelines consecutive `$set`/`$addFields` or `$unset` stages could potentially be simplified internally by the server's execution engine. However, our live `probe_phase25.py` execution of `db.command({"explain": {"update": c, "updates": [{"q": {}, "u": [...], "multi": True}]}, "verbosity": "executionStats"})` on MongoDB `8.0.38` established that **`explain("update")` returns only top-level keys `queryPlanner` (`winningPlan.stage = "UPDATE"`, `inputStage.stage = "COLLSCAN"`) and `executionStats` (`totalDocsExamined`, `totalKeysExamined`, `nWouldModify`, `executionTimeMillis`) — it does NOT expose rewritten/coalesced internal pipeline stage arrays!**

Consequently, whether `C3`/`C4`/`P1`'s external stage reduction improves execution speed beyond unconsolidated `C2` cannot be inferred from `explain("update")`; it must be determined directly in Phase 3/4 via paired `C2` vs `C3`/`C4`/`P1` timing runs across controlled stage counts (`10–500+` stages) and collection sizes (`1k–100k+` documents).

---

## 18. Configuration Mapping (`A–E` $\leftrightarrow$ `B1–P1`) and Fairness Guarantees

Per Document 08 Sections 13 and 25, historical Phase 2.4 labels `A–E` map to the formal Phase 3 benchmark suite as follows:

| Formal ID | Phase 2.4 ID | Implementation Status | Grouping | Reordering | Consolidation | Shared Guarantees |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`B1`** | `A` (`A_B1_sequential`) | Implemented (`executor.py`) | None | None | None | Shared schema validator & empty checks |
| **`B2`** | *New* (Orion `bulkWrite`) | **To implement Phase 3** | Contiguous runs only | None | None | Identical `generator.py` specs; `ordered=True` |
| **`C1`** | `B` (`B_orig_order_fusion`) | Implemented | Contiguous runs | None | None | Identical `fusion_feasibility.py` translator |
| **`C2`** | `C` (`C_G2_grouping_fusion`) | Implemented | `G2` (`first_seen`) | None | None | Exact same grouped collections as `C3`, `C4` |
| **`C3`** | `D` (`D_G2_adjacent_consolidation`) | Implemented | `G2` (`first_seen`) | None | **Shared `C3/C4/P1`** | Identical `consolidate_pipeline_stages` |
| **`C4`** | *New* (`Simple greedy`) | **To implement Phase 3** | `G2` (`first_seen`) | **Rolling-Barrier Flusher** | **Shared `C3/C4/P1`** | No artificial weakening; shared consolidation |
| **`P1`** | `E` (`E_dag_reorder_consolidation`) | Implemented | Implicit (`first_seen` invariant) | **DAG Topological Sort** | **Shared `C3/C4/P1`** | Identical consolidation & validator |

**Fairness & Record Hygiene:** `C3`, `C4`, and `P1` invoke the exact same `consolidate_pipeline_stages` function; `P1` receives no extra stage-merging rules. Historical Phase 2.4 `results/` files remain untouched and separate from Phase 3/4 benchmark outputs.

---

## 19. Algorithmic Complexity Comparison and Overhead Tradeoffs

Let $n = |S|$ be the number of SCOs, $K$ the distinct target collections ($K \le n$), $B_k$ the contiguous same-collection runs in original order ($K \le B_k \le n$), $F_{\text{total}} = \sum_{i=0}^{n-1} |Touch(o_i)|$ total field mentions, and $B_{\text{fam}, c}$ the number of stage-family batches flushed by `C4` in collection $c$. Assume baseline schema validation costs $O(n + F_{\text{total}})$ time for every configuration.

| Config | Planning Time Complexity | Planning Space | Driver Calls | Wire `update` Cmds | Update Entries | Emitted Stages (Worst / Best Multi-Coll) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`B1`** | $O(n + F_{\text{total}})$ | $O(n)$ | $n$ | $n$ | $n$ | $n$ per-op commands |
| **`B2`** | $O(n + F_{\text{total}})$ | $O(n)$ | $B_k$ | $B_k$ (or $\lceil \dots / 100\text{k}\rceil$) | $n$ | $n$ per-op specs inside batches |
| **`C1`** | $O(n + F_{\text{total}})$ | $O(n)$ | $B_k$ | $B_k$ | $B_k$ | $n + \#\text{RENAME}$ (no merge) |
| **`C2`** | $O(n + F_{\text{total}})$ | $O(n)$ | $K$ | $K$ | $K$ | $n + \#\text{RENAME}$ (no merge) |
| **`C3`** | $O(n + F_{\text{total}})$ | $O(n)$ | $K$ | $K$ | $K$ | $[K, \; n + \#\text{RENAME}]$ |
| **`C4`** | $O\big(n + \sum_c B_{\text{fam},c}\cdot |L_c|\big) \subseteq O(n^2)$ (typically $O(n)$ when $B_{\text{fam},c} = O(1)$) | **$O(n + |\text{dom}(\Sigma)|)$** (no edge list!) | $K$ | $K$ | $K$ | Near-minimal (`SET_ADD` / `UNSET` clustered) |
| **`P1` (Current)** | $O(n^2 \cdot f_{\max} + n^2 \log n)$ | **$O(n^2)$** edges | $K$ | $K$ | $K$ | Minimal per heuristic (cf. `K1`/`K2`) |
| **`P1` (Sparse Opt.)** | $O\big((n + E_{\text{red}})\log n + F_{\text{total}}\big)$ | $O(n + E_{\text{red}})$ | $K$ | $K$ | $K$ | Same schedule as `P1` |

**Crossover Condition (`P1` over `C4`):** Full DAG scheduling `P1` yields net end-to-end benefit over `C4` only when:

$$\Delta T_{\text{plan}} = T_{\text{plan}}(\text{P1}) - T_{\text{plan}}(\text{C4}) \;\ll\; \Delta T_{\text{exec}} = T_{\text{exec}}(\text{C4}) - T_{\text{exec}}(\text{P1}).$$

For small scripts ($n \le 50$), `planning_time_ms` is sub-millisecond (`~1–2 ms` in `phase_2_4_demo_output.txt`), so planning differences are negligible relative to large-collection I/O unless scripts scale to thousands of SCOs on small collections (`D` small, `n` large), where $O(n^2)$ edge construction becomes measurable while `C4` with $O(1)$ stage-family switches runs linearly!

---

## 20. Evidence-Based Algorithm Selection Rule and Phase 3 Roadmap

### 20.1 Decision Criteria & Selection Matrix (Per Document 08 Section 29)

Final recommendation after Phase 3/4 experiments follows strict lexicographical gating:

1. **Gate 1 — Semantic Correctness (Mandatory):** Any strategy failing exact final-state equivalence ($\equiv_{\text{final}}$) on any verified scenario is disqualified.
2. **Gate 2 — Negative-Result & Runtime Utility Test:** Stage count reduction alone (`C2` $\to$ `C3`/`C4`/`P1`) is insufficient if MongoDB `8.0.38` wall-clock execution shows zero practical improvement.
3. **Gate 3 — Complexity Justification Rule (`P1` vs `C4` vs `C2`):**
   - Prefer **`P1`** over **`C4`** *only if* `P1` achieves both meaningfully fewer stages on target workloads (`K2`-type `RENAME` DAGs) **and** statistically/practically superior end-to-end time (`planning + migration`) over `C4`.
   - Prefer **`C4`** over **`P1`** if `C4` matches or approaches `P1`'s migration runtime/stage count without $O(n^2)$ DAG construction overhead.
   - Prefer **`C2`** (`G2`) over `C3`/`C4`/`P1` if cross-collection fusion alone explains observed speedup (e.g., server-internal pipeline optimization makes external stage consolidation neutral or slightly slower due to planning overhead).

### 20.2 Concrete Phase 3 Implementation Roadmap

1. **Add `B2` (`OrionBulkWriteExecutor`)** implementing Section 8.2 with chunked `ordered=True` `bulk_write` cleanly aligned to `B1` (`generator.py`).
2. **Add `C4` (`src/simple_scheduler.py` or `c4_scheduler.py`)** implementing Section 12.2 (`Rolling-Barrier Batch Flusher` + shared `consolidate_pipeline_stages`), unit-tested against `K1`, `K2`, and Scenarios `01–15`.
3. **Apply Audited Fixes (Versioned & Unit-Tested):** Update `RENAME` `read_set = {src, dst}` (with unit test update), add recursive `LIST`/`MAP` BSON default validation in `resolve_add_default`, use `deque.popleft()` in `_verify_acyclic`, and add pipeline `> 1000` stage / `16 MB` pre-flight bounds guard.
4. **Build Controlled Instrumentation Harness:** Pair PyMongo `CommandListener`, MongoDB `explain("update")` diagnostics, `system.profile`, and warm/cold-cache randomized execution across configurations `{B1, B2, C1, C2, C3, C4, P1}` while keeping `results/phase_2_4_*` archival logs separate.

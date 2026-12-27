# Final Phase 5.1 Research Findings & Evidence Synthesis

**Research Title:** *Dependency-Aware Reordering and Fusion of Schema Change Operations in MongoDB*  
**Protocol Authority:** [Document 09 — Experimental Design v1.1](../../../research/Document%2009%20%E2%80%94%20Experimental%20Design.mdown) & Independent Codex Verification ([report](../../../research/verification/REPORT.md), `max_numeric_delta = 0.000e+00`)<br>
**Derived Summary Source:** [final_analysis_summary.json](final_analysis_summary.json) · [evidence_provenance.json](evidence_provenance.json) · [reporting_corrections.md](reporting_corrections.md)

---

## 1. Research Problem, Motivation & Evaluated Contribution

Inspired by Section IX (`p. 2788`) of the `Orion` base paper (`P01`, Hernández Chillón et al., *IEEE TKDE* 2024), schema-evolution migration scripts executing one attribute change at a time incur repeated database round-trips (`update_many`) and document passes. Prior work either addresses relational SQL DDL reordering (`P16` *EvolveDB*), coarse population-lattice migration (`P11` Gallinucci et al.), or read-only pipeline queries (`P13`, `P17`), leaving intra-script MongoDB `$set`/`$unset`/`$convert` aggregation update-pipeline fusion, dependency-preserving scheduling, and client/wire overhead largely unquantified on modern `MongoDB 8.0.38`.

**Actually Evaluated Contribution (`Table 1`, `Figure 1`):**
Rather than claiming general DAG scheduling or sequence reduction as new inventions, our domain-specific contribution couples:
1. Conservative top-level SCO (`ADD ATTR`, `DELETE`, `RENAME`, `CAST ATTR`) dependency safety (`R <= W = Touch`, symmetric `RENAME` `{src, dst}`) and occurrence-indexed `OperationSnapshot` immutability (`src/dependency.py`, `src/occurrences.py`, `src/schema.py`, `src/policy_check.py`).
2. Order-preserving aggregation update-pipeline fusion (`C1`, `C2`) and shared linear stage consolidation (`C3`, `C4`, `P1` via `src/stage_consolidation.py`), alongside verified pre-write `C2` fallback and strict BSON equivalence (`src/bson_equivalence.py`).
3. Clean single-build planning vs. preflight vs. client-observed execution separation (`src/execution_plans.py`), 13-metric `CommandListener` wire telemetry (`benchmarks/telemetry.py`), and unbiased empirical evaluation across `B1`, adapted Python/PyMongo Orion-style `B2`, `C1`, `C2`, `C3`, graph-free greedy `C4`, and equivalent `P1` representations (`explicit_dag` vs. `prefix_ready`).

---

## 2. Correctness & Wire-Telemetry Integrity (`Table 4`, `Figure S05`)

- **Confirmatory Sample (`0` Missing Data):** **`41 / 41`** distinct workload bundles (`53` study-level references; `41` unique `.bson`/`.manifest.json` pairs), **`574`** warm-up observations, **`2,009`** measured confirmatory observations (**`2,583`** total DB executions), **`369 / 369`** equivalent `P1` planner comparisons (`287/287` measured), and **`287`** per-entry initial-state dry-run `explain` reports (`3,203` entries, all strictly `['UPDATE', 'COLLSCAN']`).
- **Conditional Semantic Equivalence (`Finding 6`):** **`2,009 / 2,009`** measured runs passed both sequential `B1` differential comparison and the first-principles independent expected-state oracle (`independent_and_b1_complete`), with **`0`** fallbacks, **`0`** unexpected failures, and **`0`** boundary errors.
- **Exact Wire Correspondence (`final_analysis_summary.json`):** `actual_client_api_call_count == planned_client_call_count == wire_update_command_attempts` and `wire_update_command_clean_write_success == wire_update_command_attempts` across **`2,009 / 2,009`** measured runs (`0` write errors, `0` write-concern errors, `0` incomplete RPCs, `0` upserts; cumulative `27,254,318` wire-reply documents matched and `24,751,965` modified).
- **Segregated Verification Sets:** Separate software/pre-campaign verification (`209/209` Phase 3.4R pytest tests, `46` valid + `49` boundary Phase 3.3 runs, and `17` Phase 4.1 pilot bundles) are **never** pooled into confirmatory Phase 4.3 statistics (`Table 4`).
- **Strict Boundaries (`Document 10 §15.2`):** Correctness establishes **conditional final-state BSON equality** (excluding root BSON key order) within our restricted top-level 4-SCO domain on valid completed migrations; it does **not** establish transaction atomicity, mid-failure rollback parity, concurrent write isolation, nested dot-path coverage, or unrestricted MongoDB schema evolution.

---

## 3. Principal Quantitative Findings (`Tables 5–11`, `Figures 3–8`, `Figures S01–S04`)

### Finding 1 — Stable Collection Grouping Dominates (`C1 -> C2`)
- Coalescing non-contiguous same-collection SCOs into `1` fused update pipeline per target collection (`K = 3` or `5` vs `19–45` ungrouped runs in `C1`, `Table 6`) met all three Document 09 v1.1 practical gates (`|Rel| >= 15%`, `|Diff| >= 25 ms`, `3/3` seed agreement) across **`11 / 13`** three-seed conditions for **client-observed execution latency** and **`10 / 13`** for **end-to-end latency** (`Table 8`, `Figures 3–4`):
  - **10 conditions passing both endpoints:** `SA_A_INDEP` (`+76.13%` exec / `+70.27%` E2E), `SA_C_MIXED` (`+76.22%` / `+70.15%`), `SA_D_MULTI` (`+78.98%` / `+72.96%`), `SA_F_LIMIT` (`+77.19%` / `+70.40%`), `SB_1K` (`+75.40%` / `+56.36%`), `SB_10K` (`+74.01%` / `+71.56%`), `SC_SCO10` (`+57.23%` / `+50.67%`), `SC_SCO50` (`+83.27%` / `+77.16%`), `SD_C5` (`+67.01%` / `+58.10%`), and `SE_WIDE` (`+76.91%` / `+70.98%`).
  - **Why `C1 -> C2` did NOT pass in the remaining cells (`Table 8`, `Figure 4`):**
    1. `SD_C1` (`1` collection): `C1` already issues `1` fused pipeline, so grouping adds no call reduction (`-1.40%` exec, `-4.63%` E2E).
    2. `SA_E_ADJ` (`Adjacent-Friendly`): Already clustered into `3` contiguous collection runs in original order (`C1 = 3` calls = `C2`), yielding `-2.77%` exec / `-9.43%` E2E.
    3. `SA_B_CHAIN` (`Dep. Chains` — execution **only**): Grouping drops calls slightly from `4` to `3` (`-25%`), yielding `+15.34%` (`+32.21 ms`, `3+/0-`) on execution latency (**PASS**), whereas `C2`'s higher planning overhead (`60.89 vs 41.39 ms` in `C1`) absorbs part of that gain so end-to-end drops to `+3.81%` (`+9.92 ms`, `3+/0-`, failing both E2E thresholds).

### Finding 2 — Contiguous Pipeline Fusion vs. Adapted Orion Batching (`B1 -> B2`, `B2 -> C1`)
- **Ordered Batching Alone (`B1 -> B2`):** Passed **`0 / 13`** conditions in either endpoint (`-5.83%` to `+5.51%` exec, `-6.04%` to `+5.00%` E2E; `Table 8`), even when contiguous `bulk_write(..., ordered=True)` cut API/wire calls by `84%–96%` (`SA_B_CHAIN`, `SA_E_ADJ`, `SD_C1`). Sending separate per-SCO `update_many` entries inside one `ordered=True` batch still forces MongoDB to execute sequential updates per entry on the server (`Figure S02`).
- **Contiguous Pipeline Fusion (`B2 -> C1`):** Met both practical thresholds in **`3 / 13`** conditions where original script order happened to cluster operations into long same-collection contiguous runs: **`SD_C1`** (`+87.30%` / `+1959.06 ms` exec, `+85.64%` / `+1949.12 ms` E2E, `1` pipeline entry), **`SA_E_ADJ`** (`+73.87%` exec, `+68.78%` E2E, `3` runs), and **`SA_B_CHAIN`** (`+73.38%` exec, `+66.80%` E2E, `4` runs). Where collections alternate frequently (`19–45` runs in `SA_A`, `SA_C`, `SA_D`, `SA_F`, `SB_1K/10K`, `SC`, `SD_C5`, `SE`), `C1` loses to multi-collection fragmentation (`-10.68%` to `+5.50%` exec), proving why `C2`'s stable grouping is required alongside pipeline fusion.

### Finding 3 — Structural Consolidation Beyond Grouping (`C2 -> C3 -> C4 / P1`, `Table 7`, `Figure 6`)
Across the `41` distinct workload bundles (counting `aggregation_stage_count` strictly over `C2–P1`, excluding native modifiers `B1`/`B2`):
- **`C2 -> C3` (Adjacent Consolidation):** Reduced stages on **`35 / 41`** bundles (tied `6 / 41`: `SA_B_CHAIN_S1..S3`, `SA_F_LIMIT_S1..S3`), max reduction `13` stages (`SC_SCO50_S3`).
- **`C3 -> C4` (Greedy Barrier Reordering):** Reduced stages further on **`28 / 41`** bundles, tied on **`13 / 41`**, increased on `0 / 41`, max additional reduction `10` stages (`SC_SCO50_S1`).
- **`C3 -> P1` (Priority Reordering):** Reduced stages further on **`29 / 41`** bundles, tied on **`11 / 41`**, and **increased by `1` stage on `1 / 41`** (`SF_K1_CTRL`: `C3=4` vs `P1=5`).
- **`C4` vs. `P1`:** Neither heuristic dominates structurally (`29 / 41` ties; `P1` emits `1–2` fewer stages on `9` bundles, whereas greedy `C4` emits `1` fewer stage on `3` bundles: `SC_SCO50_S1`, `SD_C5_S1`, `SF_K1_CTRL`, `Figure 2`).

### Finding 4 — Structural Stage Reduction vs. Measured Runtime (`C2..P1`, `Table 8`, `Figure 7`)
- **`0 / 13` Practical Gains Beyond Grouping:** None of `C2 -> C3`, `C3 -> C4`, `C3 -> P1`, or `C4 -> P1` satisfied the predefined `|Rel| >= 15%`, `|Diff| >= 25 ms`, `3/3` seed gate in **any** of the `13` three-seed conditions for execution or end-to-end latency (`Table 8`, `Figure 7`), even where `10` additional external stages were eliminated (`C:50`, `A1:Ind`).
- **Observed Mechanism-Agnostic Interpretation:** Within `MongoDB 8.0.38`, reducing client round-trips from `25` (`50`) calls down to `K = 3` (`1`) fused update pipelines captures virtually the entire runtime improvement (`P1 vs B1`: `+75.08%–+88.90%` exec [`4.01x–9.01x`], `+48.01%–+86.51%` E2E [`1.92x–7.41x`] across 1k–10k docs & 10–50 SCOs). Once updates run inside one per-collection pipeline, small external reductions in emitted `$set`/`$unset` stages (`e.g., 30 -> 20` or `61 -> 51`) sit within desktop run-to-run dispersion (`IQR/med` median `10.51%`, `Q75 = 15.21%`) and can reverse after planning overhead (`e.g., SA_C_MIXED` `C2 -> C3` `+2.45%` exec vs `-2.20%` E2E; `SF_K2_CTRL` `P1` `-1` stage vs `C4`, `Exec 138.62 vs 143.83 ms`, yet `E2E 165.72 vs 160.11 ms`, `Figure S04`). We explicitly do **not** claim that `C2..P1` have identical runtime or assert unverified server-internal pipeline normalization rules as proven mechanisms (`Document 08 §26`).

### Finding 5 — Planner Representation Overhead (`explicit_dag` vs `prefix_ready` `P1`, `Table 9`, `Figure 8`)
- Across all `369 / 369` comparisons (`82` warm-up + `287` measured), `explicit_dag` (`1` materialized conflict DAG) and `prefix_ready` (`0` materialized DAG nodes/edges) emitted **identical** execution plans.
- Across all `15` experimental conditions (`13` main + `2` controls), `prefix_ready` yielded consistently positive matched paired savings (`3/3` seeds positive in every main condition):
  - At **`10` SCOs** (`1–4` DAG edges): `31.45` vs `28.84 ms` separate medians; **`2.94 ms` (`10.25%`)** matched median paired saving.
  - At **`25` SCOs** (`SA_C_MIXED`, `10–25` edges): `80.81` vs `76.56 ms` separate medians; **`9.24 ms` (`13.53%`)** matched median paired saving (`range 8.38–14.42 ms`).
  - At **`50` SCOs** (`31–45` edges): **`142.13 ms`** vs **`109.53 ms`** separate marginal medians; **`20.04 ms` (`15.63%`)** matched median paired saving (`range 16.80–22.98 ms`; note subtracting marginal medians `32.60 ms` is a distinct unpaired statistic).
- Because `prefix_ready` avoids $\Theta(n^2)$ edge construction and works directly in worst-case $O(|\Sigma| + \sum_c n_c F_c + S_{\text{payload}})$, it reduces fixed planner cost consistently across evaluated scripts (`<= 50` SCOs) while leaving emitted plans unchanged—without claiming universal $O(n)$ scaling on pathological dense dependency chains.

---

## 4. Sensitivity Studies & Overhead Amortization (`Table 11`, `Figure 5`, `Figures S01–S03`)

- **Study B (`1,000 -> 3,000 -> 10,000` Total Target Docs across `3` Colls, Identical Scripts, `Figure 5`):**
  - `P1` planning overhead stays roughly constant (`54.52 -> 76.56 -> 58.60 ms`), so its share of end-to-end latency drops monotonically from **`48.5%`** (`1,000` total docs) to **`31.3%`** (`3,000`) to **`9.5%`** (`10,000`), while `P1 vs B1` end-to-end gain grows from `+62.24%` (`2.65x`) to `+69.13%` (`3.24x`) to **`+73.01%` (`3.705x`, saving `1,753.53 ms`)**.
- **Study C (`10 -> 25 -> 50` SCOs, Co-Varying Op Mix & Density, `Figure S01`):**
  - Ungrouped calls climb (`B1: 10 -> 25 -> 50`), raising `B1` execution (`275.30 -> 801.81 -> 1462.59 ms`), whereas grouped `C2–P1` hold calls constant at `3` (`P1 vs B1` E2E rises `+48.01%` -> `+69.13%` -> **`+77.55%`**, `4.455x`). Because realized op mix and global conflict density (`0.022–0.089` -> `0.033–0.083` -> `0.025–0.037`) co-vary, Study C is interpreted strictly as a multi-factor sensitivity sweep.
- **Study D (`1 -> 3 -> 5` Colls at Fixed `3,000` Total Docs, `Figure S02`):**
  - Holding total documents fixed at `3,000` shifts documents per collection (`3,000 -> 1,000 -> 600`), reducing per-call `COLLSCAN` work (`B1: 2263.37 -> 801.81 -> 454.14 ms`; `P1: 250.62 -> 188.95 -> 145.11 ms`) and lowering `P1 vs B1` E2E gain from `+86.51%` (`7.41x`, `1` coll) to `+69.13%` (`3.24x`, `3` colls) to `+53.76%` (`2.16x`, `5` colls). At `1` collection, ungrouped `C1` (`1` call) matches grouped `C2`.
- **Study E (`Narrow 295 B` vs `Wide 2,036 B` Constant Scripts, `Figure S03`):**
  - Widening documents ~`7x` modestly increases execution medians (`B1: 801.81 -> 852.02 ms`, `C2: 192.45 -> 198.74 ms`, `P1: 188.95 -> 202.60 ms`) while leaving `C1 -> C2` E2E improvements nearly identical (`+70.15%` vs `+70.98%`), providing no evidence of a general payload-width penalty across endpoints.

---

## 5. Claims Traceability Map (`Tables 1–12` & `Figures 1–8, S01–S05`)

| Empirical Claim | Supporting Table(s) | Supporting Figure(s) | Raw Source / Audit Record |
|---|---|---|---|
| `2,009/2,009` correctness + wire parity (`0` fallbacks/errors) | Tables `4`, `6` | Fig. `1`, Fig. `S05` | `reconciliation_report.json`, `research/verification/verification.json` |
| Collection grouping (`C1->C2`) drives primary `11/13` exec & `10/13` E2E wins | Tables `5`, `6`, `8` | Figs. `3`, `4` | `research/verification/condition_comparisons.csv`, `raw_observations.json` |
| Ordered `bulk_write` (`B2`) yields `0/13`; pure `C1` yields `3/13` | Tables `5`, `6`, `8` | Figs. `3`, `S02` | `research/verification/condition_comparisons.csv`, `structure.csv` |
| `C4`/`P1` reduce emitted stages (`28/41`, `29/41`) without practical latency wins (`0/13`) | Tables `7`, `8`, `10` | Figs. `2`, `6`, `7`, `S04` | `research/verification/structural_comparisons.csv`, `condition_comparisons.csv` |
| `prefix_ready` cuts planning cost across `10–50` SCOs with `369/369` plan parity | Table `9` | Fig. `8` | `research/verification/planner_seeds.csv`, `p1_planner_observations.json` |
| Fixed planning cost amortizes `48.5% -> 9.5%` from `1k -> 10k` total docs | Table `11` | Fig. `5` | `workload_matrix.json`, `descriptive.csv` |
| All validity threats, population units, chronology, and non-claims | Tables `2`, `3`, `12` | Fig. `S05` | `chronology.csv`, `workload_matrix.json`, `Document 09 v1.1` |

---

## 6. Defensible Conclusions & Explicit Non-Claims

1. **What Is Supported:** Within single-node `MongoDB 8.0.38` top-level `ADD/DELETE/RENAME/CAST` migrations up to `10,000` target documents and `50` SCOs, replacing sequential or batched per-SCO client RPCs (`B1`/`B2`) with **collection-grouped single aggregation update pipelines (`C2–P1`)** eliminates `70%–96%` of client/wire round-trips and reduces end-to-end migration time by **`1.92x–7.41x`** (`+48.01%–+86.51%`) while preserving conditional exact-BSON equivalence. Among planning variants, **graph-free `prefix_ready` (`P1`)** matches `explicit_dag` schedules identically (`369/369`) while reducing planner overhead by `10.25%–15.63%` matched across Study C (`10–50` SCOs), whereas **`C2`/`C3`** or **`C4`** already captures essentially all practically meaningful client/runtime benefit (`0/13` practical gains for further reordering consolidation) with simpler machinery.
2. **Explicit Non-Claims:** We do **not** claim universal `P1` runtime superiority (indeed `C2` achieves comparable latency with minimal planning logic), do **not** infer fewer physical MongoDB disk scans from fewer emitted pipeline stages, do **not** claim global pipeline stage optimality, do **not** claim inferential p-values across `n = 3` synthetic seed pairs, do **not** pool `100,000`-doc pilot checks or software unit suites with Phase 4.3 data, and do **not** generalize beyond top-level 4-SCO migrations without transactions, nested fields, concurrency, or indexes.

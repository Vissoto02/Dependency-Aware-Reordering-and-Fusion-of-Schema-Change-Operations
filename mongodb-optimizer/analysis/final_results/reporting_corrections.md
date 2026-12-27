# Phase 5.1 Reporting Corrections Ledger

**Verification Authority:** Independent Codex Phase 4.3 Audit ([report](../../../research/verification/REPORT.md), verdict: `FORMAL RESULTS VALID — REPORTING CORRECTIONS REQUIRED`) & [Document 09 — Experimental Design v1.1](../../../research/Document%2009%20%E2%80%94%20Experimental%20Design.mdown).

This ledger documents the four specific reporting and labeling corrections enforced in `analysis/final_results/`, distinguishing the preserved historical Phase 4.3 preliminary output (`results/phase_4_3_formal/formal_preliminary_analysis.json`, kept unmodified for provenance) from the final Phase 5.1 analysis.

---

## Correction A — Document Population Labels (`total` vs. `per_collection`)

- **Confirmed Correction:** All primary matrix population levels represent **total target documents** across target collections, **not** documents per collection.
- **Verified Study Populations (`table_03_workload_matrix_full.csv`):**
  - **Study B (Constant-Script Document Scalability across `3` collections):**
    - `SB_1K_S1..S3`: **`1,000` total documents** (`coll_0=334, coll_1=333, coll_2=333`), **not** `1,000 per collection`.
    - `SA_C_MIXED_S1..S3` (shared reference): **`3,000` total documents** (`1,000 / 1,000 / 1,000`).
    - `SB_10K_S1..S3`: **`10,000` total documents** (`coll_0=3,334, coll_1=3,333, coll_2=3,333`), **not** `10,000 per collection`.
  - **Study D (Collection Fragmentation at Fixed `3,000` Total Target Population):**
    - `SD_C1_S1..S3`: `1` collection containing **`3,000`** documents (`3,000` total).
    - `SA_C_MIXED_S1..S3` (shared reference): `3` collections containing **`1,000`** documents each (`3,000` total).
    - `SD_C5_S1..S3`: `5` collections containing **`600`** documents each (`3,000` total).
  - **Study F Controls (`SF_K1_CTRL`, `SF_K2_CTRL`):** `doc_count_mode="per_collection"` with `requested_collection_count=1`, yielding **`3,000` total target documents** in `coll_0` (`0` untouched workload collections).
  - **Utility Control Collection Exclusion:** The pre-existing sentinel collection `env_check` in `sco_research_dev` is never included in study document counts.

---

## Correction B — Workload Bundle Count vs. Study-Level References

- **Confirmed Count:**
  - **`41` distinct workload bundles** (`18` Study A + `6` Study B + `6` Study C + `6` Study D + `3` Study E + `2` Study F), with `41` unique `.bson`/`.manifest.json` bundles and `2,583` (`574` warm-up + `2,009` measured) actual database observations.
  - **`53` study-level workload references** across analytical tables (`18 + 9 + 9 + 9 + 6 + 2 = 53`).
- **Explicit Explanation:** The three Study A mixed-reference bundles (`SA_C_MIXED_S1`, `SA_C_MIXED_S2`, `SA_C_MIXED_S3`) serve as analytical shared references across **Studies B (`3,000` total docs), C (`25` SCOs), D (`3` collections), and E (`narrow` payload)** under identical parameters (`3 × 4 = 12` shared analytical slots). Shared references are **never** double-counted as extra database executions or independent campaign workloads.

---

## Correction C — Statistical Estimator Labels (`Separate Medians` vs. `Matched Paired Savings` vs. `Speedup Ratios`)

1. **`P1` Planner Representation Comparison (`SC_SCO50`, `Table 9` & `Figure 8`):**
   - `explicit_dag` separate marginal median across seeds: **`142.13 ms`** (`seed medians: 142.13, 153.32, 126.18 ms`).
   - `prefix_ready` separate marginal median across seeds: **`109.53 ms`** (`seed medians: 109.53, 133.73, 104.99 ms`).
   - Matched median paired saving (median across 3 seeds of within-workload median explicit-minus-prefix deltas): **`20.04 ms`** (`seed medians: 20.04, 16.80, 22.98 ms`).
   - Matched median relative saving: **`15.63%`** (`seed medians: 15.63%, 12.91%, 18.21%`).
   - Arithmetic difference of marginal medians (`142.13 - 109.53 = 32.60 ms`) answers a different unpaired question and is labeled `Naive Diff of Separate Medians (ms)` separately from `Matched Median Paired Saving (ms)` across all 15 conditions.
2. **Speedup Estimators Across Configurations (`Table 8`):**
   - **`RatioMed`** (`median(baseline) / median(optimized)`) and **`MedPairedSpd`** (`median_r(baseline_r / optimized_r)`) are computed and reported in separate columns everywhere.
3. **Zero / Non-Pipeline Stage Denominators (`Table 6`, `detailed_statistics/all_structural_pairwise.csv`):**
   - `B1` and `B2` mix native update modifiers (`$unset`, `$rename` contributing `0` pipeline stages) with 1-stage pipelines (`ADD`, `CAST`); pairwise `aggregation_stage_count_reduction` relative to `B1` or `B2`, or any `0`-denominator ratio, is explicitly undefined (`""` in CSV, `—` in Markdown tables) rather than divided by zero or pooled with native modifiers.

---

## Correction D — Campaign Chronology (`Cumulative Runner Time` vs. `Logged Wall Span`)

- **Verified Chronology (`detailed_statistics/campaign_chronology.csv`):**
  - First logged workload start: `2026-12-04T09:19:55.155631+00:00` (`SA_A_INDEP_S1`).
  - Final logged workload finish: `2026-12-04T12:13:53.072159+00:00` (`SF_K2_CTRL`).
  - **Cumulative runner duration (sum of 41 workload durations):** **`10,038.7533 s`** (**`2 h 47 min 18.75 s`**, `~2 h 47 min 19 s`).
  - **Logged total campaign span:** **`10,437.9165 s`** (**`2 h 53 min 57.92 s`**, `~2 h 53 min 58 s`), including `399.16 s` inter-run transitions/checks (notably the wrapper pause/resume fix after run #1).
  - **Qualification on Run #1 (`SA_A_INDEP_S1`):** Its `199.5106 s` duration was recovered from its original start timestamp in `campaign_execution_log.jsonl` and the file modification time of `summary_report.json` (`0.000002 s` agreement) without an independent monotonic wrapper timer, while all `63` raw DB rows, `9` `P1` planner rows, and exports remain completely intact and reconciled.

---

## Additional Coverage Disclosed & Superseded Preliminary Gap

- The original `formal_preliminary_analysis.json` omitted the direct **`B2 -> C1`** pairwise transition in its pre-canned study-cell summary dictionary. This Phase 5.1 analysis supplies **all `21` pairwise configuration transitions** (`all_seed_pairwise_comparisons.csv`, `all_condition_pairwise_comparisons.csv`) alongside explicit **`B2 -> C1`**, **`B1 -> B2`**, **`C1 -> C2`**, **`C2 -> C3`**, **`C3 -> C4`**, **`C3 -> P1`**, **`C4 -> P1`**, **`B1 -> C2`**, **`B1 -> P1`**, and **`B2 -> P1`** coverage in Table 8 (`Finding 2`: `B2 -> C1` passes practical latency thresholds on `3/13` conditions).

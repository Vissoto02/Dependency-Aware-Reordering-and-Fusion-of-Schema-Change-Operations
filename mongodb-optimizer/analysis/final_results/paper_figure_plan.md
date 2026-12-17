# Paper Figure & Table Prioritization Plan (`§15`)

This guide separates the verified Phase 5.1 artifacts under `analysis/final_results/` into **(1) Essential Main-Paper Evidence**, **(2) Useful Optional Main-Paper Evidence**, and **(3) Supplementary GitHub Material** for an IEEE conference submission (e.g., 6–10 double-column IEEE pages), maximizing clarity around the primary empirical contribution rather than crowding the paper.

---

## 1. Essential Main-Paper Evidence

### Figures (Core Narrative Arc: Problem -> Mechanism -> Main Results -> Structural vs Runtime Contrast -> Planner Cost)
1. **`fig01_architecture_pipeline` (System Overview — Double-Column):** Grounds the exact evaluated pipeline (`B1/B2` vs `C1/C2/C3` vs `C4/P1`), clean phase separation, `CommandListener` wire telemetry, and post-execution recursive BSON + `B1` verification without overclaiming that `B1–C3` perform DAG scheduling.
2. **`fig02_reordering_example_k2` (Mechanism Walkthrough — Double-Column):** Uses actual verified `SF_K2_CTRL` execution schedules (`8 -> 6 -> 6 -> 5` emitted stages) and conflict edges (`[0]->[2]` on `b`, `[3]->[5]` on `d`) plus the `SF_K1_CTRL` reversal note to prove concrete dependency preservation and explain why greedy `C4` and priority `P1` can reverse.
3. **`fig03_execution_latency_study_a` (Core Workload-Family Result — Double-Column):** Shows the primary empirical discovery immediately: stable collection grouping + fusion (`C2–P1`) slashes execution latency by `+75.00%–+78.53%` (`4.0x–4.7x`) across interleaved families while `B2` stays within noise (`<=5.51%`) and `C1` helps only where adjacent runs coalesce (`DepChains`, `AdjFriendly`).
4. **`fig04_end_to_end_vs_execution` OR `fig05_document_scalability_study_b`:** Prefer **`fig05_document_scalability_study_b`** as Essential if space is tight (`6–8` pages) because `fig05` uniquely shows BOTH constant-script scaling (`1,000 / 3,000 / 10,000 total documents`) AND fixed planning overhead amortization (`48.5% -> 31.3% -> 9.5%` in `P1`), while summarizing `fig04`'s key `SA_B_CHAIN` E2E overhead point in prose/Table 8.
5. **`fig07_structural_vs_runtime_tradeoff` (Main Negative/Neutral Scientific Finding — Double-Column):** Plots all `41` workload bundles showing up to `10` reduced stages beyond `C3` with **zero** conditions meeting the `±15% & ±25 ms & 3/3 seed` practical latency threshold (`Finding 4`).
6. **`fig08_p1_planner_representation` (Algorithmic Trade-Off — Double-Column):** Quantifies `explicit_dag` vs graph-free `prefix_ready` `P1` across `10, 25, 50` SCOs (`142.13 vs 109.53 ms` separate medians; `20.04 ms / 15.63%` matched median paired saving at `50` SCOs) while preserving `369/369` identical emitted DB plans (`Finding 5`).

### Essential Main-Paper Tables
- **`table_01_configurations.md`** (`B1..P1` summary + Orion `B2` disclaimer).
- **`table_03_workload_matrix_concise.md`** (Concise `15`-cell formal matrix highlighting `41` distinct bundles vs `53` study slots, `total target documents`, realized mixes, and densities).
- **`table_04_correctness_verification.md`** (Condensing to top rows cleanly separating formal `2,009/2,009` verification & `0` fallbacks from pilot/unit suites).
- **`table_08_practical_significance_matrix.md`** (Progressive transitions `B1->B2`, `B2->C1`, `C1->C2`, `C2->C3`, `C3->C4`, `C3->P1`, `C4->P1`, `B1->P1` establishing Findings `1, 2, 4` cleanly with both `RatioMed` and `MedPairedSpd`).
- **`table_09_p1_planner_comparison.md`** (Can accompany `fig08` directly or condense into Study C tiers + extremes).
- **`table_12_threats_to_validity.md`** (Summarized in main Threats section; full matrix in `tables/`).

---

## 2. Useful Optional Main-Paper Evidence (Include on 8–10 Page Track)
- **`fig04_end_to_end_vs_execution`:** Strong visual explanation of `Planning + Preflight + Execution = End-to-End` showing why `SA_B_CHAIN` `C1 -> C2` passes execution (`+15.34%`, `32.21 ms`) yet misses end-to-end (`+3.81%`, `9.92 ms`).
- **`fig06_stage_consolidation_counts`:** Useful if page budget permits showing both emitted stage counts across workload families (`C2..P1` only) and `41`-bundle win/tie counts (`28/41` `C4`, `29/41` `P1`), though `table_07_additional_stage_reduction.md` + `fig07` already convey the exact counts compactly.
- **`table_05_execution_and_e2e_latencies.md`** and **`table_11_study_b_to_e_sensitivity.md`:** Condensed Study B–E rows can serve as a compact Sensitivity Table (`Table V` / `Table VI`) in the main text when space permits.

---

## 3. Supplementary & Public GitHub Artifact Material
- **Figures (`figures/supplementary/`):**
  - `figS01_study_c_sco_sensitivity`: Detailed `10 / 25 / 50` SCO sensitivity bars + density co-variation disclosures.
  - `figS02_study_d_collection_sensitivity`: `1 / 3 / 5` collections (`3,000 / 1,000 / 600` docs/coll) sensitivity bars showing `C1 == C2` collapse at `1` collection.
  - `figS03_study_e_payload_width`: `Narrow (~0.3 KB)` vs `Wide (~2.0 KB)` side-by-side comparison showing no universal payload-width penalty across endpoints.
  - `figS04_study_f_reversal_controls`: Full `K1` / `K2` median + `[Q25, Q75]` latency & `C1..P1` stage breakdown (`Table 10` visual companion).
  - `figS05_measurement_dispersion_and_warmups`: Warm-up ratio boxplots (`w0`, `w1` over `n=41`) + cyclic Latin-square order position balance across all `2,009` measured observations.
- **Tables & Full Logs (`tables/` & `detailed_statistics/`):**
  - `table_02_environment.md`, `table_03_workload_matrix_full.csv`, `table_06_structural_and_wire_telemetry.md` (condense mixed-Ref/seed ranges in main paper prose; archive full matrix on GitHub), `table_07`, `table_10`, and all `8` high-resolution files under `detailed_statistics/` (`all_workload_descriptive_stats.csv` [`1,148` rows], `all_seed_pairwise_comparisons.csv` [`1,722` rows], `all_condition_pairwise_comparisons.csv` [`546` rows], `all_structural_metrics.csv`, `all_structural_pairwise.csv`, `all_p1_planner_by_seed.csv`, `warmup_vs_measured_diagnostics.csv`, `campaign_chronology.csv`).

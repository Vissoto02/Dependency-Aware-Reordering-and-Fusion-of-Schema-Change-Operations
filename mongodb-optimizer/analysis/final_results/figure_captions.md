# Recommended Academic Figure Captions (`§10` & `§11`)

Every caption states the verified data source, exact sample/estimator definitions, unit disclosures, and scope disclaimers separately from plot interiors.

---

## Main Candidate Figures (`figures/main/`)

- **Figure 1 (`fig01_architecture_pipeline.{pdf,svg,png}`):**
  Overview of the schema-change optimization and empirical evaluation architecture. After shared input validation and immutable `OperationSnapshot` capture, the pipeline branches into distinct strategies: sequential native/1-stage `B1` and adapted Python/PyMongo contiguous `bulk_write` `B2` (no pipeline fusion or dependency DAG); ungrouped `C1`, stable collection-grouped `C2`, and adjacent-only `C3` (zero DAG construction); and dependency-preserving `C4` (rolling-barrier greedy) and `P1` (deterministic priority evaluated offline via both `explicit_dag` and graph-free `prefix_ready` with mandatory `policy_check` gating and verified pre-write `C2` fallback). Accepted immutable plans execute once per run under acknowledged `w >= 1` writes against `MongoDB 8.0.38`, verified outside timed execution against both sequential `B1` and an independent recursive raw-BSON oracle.

- **Figure 2 (`fig02_reordering_example_k2.{pdf,svg,png}`):**
  Code-verified optimization walkthrough using `SF_K2_CTRL` (`6` SCOs on `coll_0`, `3,000` target documents; single-instance descriptive control). **(a)** Original SCO sequence and full conflict DAG showing the two direct conflict edges (`[0]->[2]` on field `b`, `[3]->[5]` on `d`). **(b)** Emitted aggregation pipeline sequences and measured within-workload medians (`n = 7` repetitions): adjacent consolidation (`C3`, `6` stages) merges `[1,2]` and `[4,5]` in original order; greedy rolling-barrier reordering (`C4`, `6` stages) pulls `[4]` earlier into `[1,2,4]` without eliminating `[5]`'s separate stage; deterministic priority `P1` (`5` stages, `(0,3,1,2,4,5)`) completes both `RENAME` barriers first and consolidates `[1,2,4,5]` into a single final `$set` stage (`Exec 138.62 vs 143.83 ms`, `E2E 165.72 vs 160.11 ms`). Inset contrasts the structural reversal on `SF_K1_CTRL` (`C4 = 4` vs `P1 = 5` stages); all configurations preserve identical final BSON states without establishing fewer physical collection scans.

- **Figure 3 (`fig03_execution_latency_study_a.{pdf,svg,png}`):**
  Client-observed execution time (`ms`, zero-based axis) across all six Study A workload families (`3,000` total target documents partitioned `1,000` per collection across `3` collections, `25` SCOs) for configurations `B1–P1`. Bar heights show the **three-seed median of within-workload medians** (`7` measured repetitions per seed), and error whiskers span the `[min, max]` seed range (`3` independent seed pairs per family). Stable collection grouping + update-pipeline fusion (`C2–P1`, `3` client/wire calls vs `25` in `B1`) yields `+75.00%` to `+78.53%` execution gains across all six families, while contiguous fusion alone (`C1`) captures large gains specifically where same-collection runs coalesce (`A2 Dep. Chains` and `A5 Adj.-Friendly`).

- **Figure 4 (`fig04_end_to_end_vs_execution.{pdf,svg,png}`):**
  Component decomposition of **Planning Build** (`measure_plan_build`), **Preflight Read**, and **Client-Observed Execution** totaling **End-to-End Latency** (`ms`) across the six Study A workload families (`3`-seed medians across `B1–P1`). While planning overhead (`~53–77 ms` in `C2–P1`) does not prevent large net gains over `B1` (`+66.88%–+71.13%` E2E), it absorbs modest execution differences such as `C1 -> C2` in `A2 Dep. Chains` (where `+32.21 ms` / `+15.34%` execution saving narrows to `+9.92 ms` / `+3.81%` end-to-end) and small adjacent consolidation deltas in `A3 Mixed Reference`.

- **Figure 5 (`fig05_document_scalability_study_b.{pdf,svg,png}`):**
  Constant-script document scalability (`Study B`, holding exact `script_fingerprint` invariant across `1,000` [`334/333/333`], `3,000*` [`1,000/1,000/1,000` shared reference `SA_C_MIXED`], and `10,000` [`3,334/3,333/3,333`] **total target documents across three collections**; `100,000`-document single-cycle pilot excluded). **(a)** Client-observed execution medians (`log10 ms`) and min–max seed bands showing stable `C2–P1` scaling relative to `B1/B2/C1`. **(b)** Fixed planning share of end-to-end time (`%`), illustrating monotonic amortization of `P1` (`48.5% -> 31.3% -> 9.5%`) and `C2` (`48.0% -> 25.8% -> 8.7%`) overhead as target document volume increases tenfold.

- **Figure 6 (`fig06_stage_consolidation_counts.{pdf,svg,png}`):**
  Emitted aggregation pipeline stage optimization across `C2–P1` (**strictly excluding native `$unset`/`$rename` modifiers in `B1`/`B2`**; structural metric only, not physical scan count). **(a)** Median emitted stage counts and seed ranges across representative Studies A, C, D, and F regimes. **(b)** Bundle-level stage change counts across all **`41` distinct workloads**: adjacent consolidation (`C2 -> C3`) reduces stages on `35/41` bundles; greedy reordering (`C3 -> C4`) reduces further on `28/41` (ties `13`); priority reordering (`C3 -> P1`) reduces on `29/41` (ties `11`, increases by `1` on `SF_K1_CTRL`); between schedulers (`C4 vs P1`), `P1` emits fewer stages on `9`, `C4` on `3` (`SC_SCO50_S1`, `SD_C5_S1`, `SF_K1_CTRL`), and `29` tie.

- **Figure 7 (`fig07_structural_vs_runtime_tradeoff.{pdf,svg,png}`):**
  Additional emitted pipeline stages reduced beyond `C3` (`stages(C3) - stages(Opt)`) versus within-workload matched median paired relative improvement (`%`) across all `41` distinct bundles for `C4 vs C3` and `P1 vs C3` (`(a)` execution latency; `(b)` end-to-end latency). The shaded horizontal band marks the predefined `±15%` practical relative threshold (which must co-occur with `|Diff| >= 25 ms` and `3/3` seed agreement). Even reductions of `8–10` stages remain inside the practical neutral zone (`0/13` three-seed conditions pass in either endpoint), illustrating an empirical divergence between structural consolidation and client-observed runtime on `MongoDB 8.0.38` without implying zero effect size or fitting causal trend lines.

- **Figure 8 (`fig08_p1_planner_representation.{pdf,svg,png}`):**
  `Explicit-DAG P1` (`1` materialized full conflict DAG) versus graph-free `Prefix-Ready P1` (`0` DAG edges) planning latency across `10`, `25*` (`SA_C_MIXED`), and `50` SCOs (`Study C`; `369/369` identical emitted DB plans). **(a)** Separate marginal condition medians and `[min, max]` seed ranges (`31.45 vs 28.84 ms`, `80.81 vs 76.56 ms`, `142.13 vs 109.53 ms` at `50` SCOs). **(b)** Distinct **matched within-repetition paired median savings** in absolute (`ms`: `2.94`, `9.24`, `20.04 ms`) and relative (`%`: `10.25%`, `13.53%`, `15.63%`) units across seeds (`n = 7` repetitions/seed); matched paired differences differ by definition from subtracting separate marginal medians (`142.13 - 109.53 = 32.60 ms` at `50` SCOs).

---

## Supplementary Candidate Figures (`figures/supplementary/`)

- **Figure S1 (`figS01_study_c_sco_sensitivity.{pdf,svg,png}`):**
  SCO sequence-length sensitivity (`10`, `25*`, `50` SCOs at `3,000` total docs across `3` collections; `3`-seed medians and seed ranges across `B1–P1`). Realized op mix and global conflict density (`d`: `0.022–0.089`, `0.033–0.083`, `0.025–0.037`) co-vary alongside SCO count; `P1 vs B1` end-to-end gain increases from `+48.01%` (`1.92x`) to `+77.55%` (`4.46x`).

- **Figure S2 (`figS02_study_d_collection_sensitivity.{pdf,svg,png}`):**
  Collection-count sensitivity holding total population fixed at `3,000` target documents across `1` (`3,000/coll`), `3*` (`1,000/coll`), and `5` (`600/coll`) collections (`3`-seed medians and seed ranges). When targeting `1` collection (`SD_C1`), ungrouped fusion `C1` reduces to `1` call and equals `C2–P1`, whereas across `3` and `5` collections cross-collection interleaving forces `19–24` runs under `C1` while `C2–P1` cap calls at `3` and `5`.

- **Figure S3 (`figS03_study_e_payload_width.{pdf,svg,png}`):**
  Document payload-width sensitivity holding `script_fingerprint` constant across `Narrow` (`2 × 24 B`, max `295 B`, `SA_C_MIXED`) and `Wide` (`8 × 256 B`, max `2,036 B`, `SE_WIDE`) conditions (`3,000` total docs across `3` collections). Both client execution and end-to-end relative savings (`C1 -> C2` E2E `+70.15% vs +70.98%`) remain stable across tested payload widths without exhibiting a universal width penalty on E2E latency.

- **Figure S4 (`figS04_study_f_reversal_controls.{pdf,svg,png}`):**
  Descriptive single-instance controls `SF_K1_CTRL` (`4` SCOs, `1` DAG edge) and `SF_K2_CTRL` (`6` SCOs, `2` DAG edges; `3,000` docs in `coll_0`, `n = 7` measured repetitions). **(a, b)** Within-workload medians with asymmetric `[Q25, Q75]` interquartile intervals illustrating overlapping dispersion across `C1–P1`. **(c)** Strictly pipeline-configuration stage counts (`C1–P1` only), isolating the bidirectional structural reversal between greedy `C4` and priority `P1` (`K1`: `4 vs 5`; `K2`: `6 vs 5`).

- **Figure S5 (`figS05_measurement_dispersion_and_warmups.{pdf,svg,png}`):**
  Experimental hygiene diagnostics across all `41` formal workload bundles. **(a)** Distribution of warm-up (`w0`, `w1`) execution latency normalized by each workload's own measured median (`n = 41` bundles for `B1`, `C2`, `P1`). **(b)** Normalized execution latency (`rep / workload_config_median`) across cyclic Latin-square execution order positions `0..6` (`n = 2,009` measured observations, medians aligned cleanly at `1.000`).

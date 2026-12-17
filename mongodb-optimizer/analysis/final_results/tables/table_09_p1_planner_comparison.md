# Table 9: P1 Planner Overhead — Explicit-DAG (1 DAG) vs. Graph-Free Prefix-Ready (0 DAGs)

CRITICAL ESTIMATOR DISTINCTION: Separate Medians summarize each planner independently across seeds/repetitions; Matched Median Paired Saving and Relative Saving summarize within-repetition paired deltas (e.g., 50 SCOs: 142.13 vs 109.53 ms separate medians; 20.04 ms / 15.63% matched median paired saving).

| Condition | Seeds | DAG Edges | Explicit-DAG Separate Median (ms) | Prefix-Ready Separate Median (ms) | Naive Diff of Separate Medians (ms) | Matched Median Paired Saving (ms) | Matched Median Relative Saving (%) | Paired Saving Range (ms) | Ratio of Medians | Median Paired Speedup | Equivalent Plans |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| SA_A_INDEP | 3 | 0 | 76.05 | 62.75 | 13.30 | 9.87 | 14.22 | [6.23, 11.27] | 1.20 | 1.17 | 27/27 |
| SA_B_CHAIN | 3 | 30–48 | 65.29 | 56.90 | 8.39 | 6.24 | 10.68 | [5.66, 12.18] | 1.09 | 1.12 | 27/27 |
| SA_C_MIXED | 3 | 10–25 | 80.81 | 76.56 | 4.26 | 9.24 | 13.53 | [8.38, 14.42] | 1.10 | 1.16 | 27/27 |
| SA_D_MULTI | 3 | 13–15 | 70.22 | 68.68 | 1.54 | 8.13 | 11.98 | [6.48, 10.08] | 1.01 | 1.14 | 27/27 |
| SA_E_ADJ | 3 | 2–6 | 61.77 | 60.87 | 0.90 | 8.23 | 13.37 | [3.04, 8.77] | 1.16 | 1.15 | 27/27 |
| SA_F_LIMIT | 3 | 24–29 | 65.69 | 64.71 | 0.98 | 6.55 | 11.42 | [1.85, 9.41] | 1.09 | 1.13 | 27/27 |
| SB_1K | 3 | 10–25 | 65.55 | 54.52 | 11.02 | 9.80 | 15.83 | [7.93, 13.51] | 1.17 | 1.19 | 27/27 |
| SB_10K | 3 | 10–25 | 63.84 | 58.60 | 5.23 | 5.69 | 8.01 | [4.27, 11.04] | 1.04 | 1.09 | 27/27 |
| SC_SCO10 | 3 | 1–4 | 31.45 | 28.84 | 2.62 | 2.94 | 10.25 | [2.37, 7.32] | 1.12 | 1.11 | 27/27 |
| SC_SCO50 | 3 | 31–45 | 142.13 | 109.53 | 32.60 | 20.04 | 15.63 | [16.80, 22.98] | 1.20 | 1.19 | 27/27 |
| SD_C1 | 3 | 18–26 | 63.00 | 60.86 | 2.13 | 9.42 | 13.42 | [6.09, 9.43] | 1.09 | 1.16 | 27/27 |
| SD_C5 | 3 | 11–16 | 81.59 | 71.86 | 9.72 | 9.65 | 12.81 | [8.67, 12.65] | 1.08 | 1.15 | 27/27 |
| SE_WIDE | 3 | 10–25 | 66.79 | 58.48 | 8.31 | 9.33 | 14.78 | [6.92, 10.32] | 1.17 | 1.17 | 27/27 |
| SF_K1_CTRL | 1 | 1 | 12.55 | 11.75 | 0.81 | 0.41 | 3.38 | 0.41 (single) | 1.07 | 1.03 | 9/9 |
| SF_K2_CTRL | 1 | 2 | 16.90 | 15.80 | 1.10 | 1.67 | 8.37 | 1.67 (single) | 1.07 | 1.09 | 9/9 |

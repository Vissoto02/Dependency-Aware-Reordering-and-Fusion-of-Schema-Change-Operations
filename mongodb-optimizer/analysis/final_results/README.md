# Phase 5.1 Final Analysis, Tables & Figures (`analysis/final_results/`)

Reproducible derived outputs for **Dependency-Aware Reordering and Fusion of Schema Change Operations in MongoDB**, computed strictly offline from frozen raw Phase 4.3 artifacts under `../../results/phase_4_3_formal/` per **Document 09 — Experimental Design v1.1**.

## Directory Structure

- `final_analysis_report.md` — Structured IEEE-ready research findings synthesis and claims-to-evidence map (`§14`).
- `reporting_corrections.md` — Ledger of Phase 5.1 reporting corrections (total document populations, `41` distinct bundles vs `53` slots, separate vs paired planner estimators, cumulative runner vs campaign elapsed chronology, and inclusion of direct `B2 -> C1`).
- `paper_figure_plan.md` — Prioritization splitting outputs into Essential Main-Paper, Useful Optional, and Supplementary GitHub Material (`§15`).
- `figure_captions.md` — Standalone IEEE academic figure captions with estimators, sample sizes, units, and non-claims (`§10`).
- `final_analysis_summary.json` — Verified JSON metrics, wire telemetry parity counts, chronology, SHA256 freeze ledger, and figure paths.
- `evidence_provenance.json` — Explicit provenance manifest linking each table and figure to source records, filters, estimators, and scripts.
- `tables/` — All `12` required academic tables in both machine-readable `.csv` and concise `.md` formats (`table_01`–`table_12`).
- `figures/main/` — Eight main candidate figures (`fig01`–`fig08`) exported as vector `.pdf`, vector `.svg`, and `300 DPI` `.png`.
- `figures/supplementary/` — Five supplementary candidate figures (`figS01`–`figS05`) exported as vector `.pdf`, vector `.svg`, and `300 DPI` `.png`.
- `detailed_statistics/` — High-resolution underlying CSV tables (`all_workload_descriptive_stats.csv`, `all_seed_pairwise_comparisons.csv`, `all_condition_pairwise_comparisons.csv`, `all_structural_metrics.csv`, `all_structural_pairwise.csv`, `all_p1_planner_by_seed.csv`, `warmup_vs_measured_diagnostics.csv`, `campaign_chronology.csv`).

## Reproduce the analysis offline

Run from `mongodb-optimizer` in a separate checkout if you want to keep the published files unchanged. The analysis rewrites the derived tables, summaries and provenance in `analysis/final_results/`. It reads the archived observations and checks them against the [independent verification data](../../../research/verification/). MongoDB can be offline.

To rebuild the statistics and tables using Python 3.13 with no additional packages, run the following command.

```sh
python scripts/analyze_formal_results.py --tables-only
```

To regenerate the figures as well, use a separate Python environment for plotting. In PowerShell, run these commands.

```powershell
py -3.13 -m venv .venv-analysis
.\.venv-analysis\Scripts\python.exe -m pip install -r requirements-analysis.txt
.\.venv-analysis\Scripts\python.exe scripts/analyze_formal_results.py
```

The script verifies all 20 source and benchmark module hashes before it computes the results. The expected totals are 41 workloads, 2,009 measured runs and 369 equivalent P1 planner pairs. The [reporting corrections](reporting_corrections.md) explain how the final analysis counts observations and compares strategies.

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

## Exact Offline Reproduction Commands

Run from `C:\DBMS\mongodb-optimizer` (without touching `.venv` or MongoDB):

```powershell
# Recompute all statistics, detailed CSVs, 12 academic tables, and 13 PDF/SVG/PNG figures
python .\scripts\analyze_formal_results.py --no-audit-check

# Optional: cross-check all derived statistics against Codex independent audit43-99e6
python .\scripts\analyze_formal_results.py --audit-dir ..\audit43-99e6

# Tables-only in any standard Python >= 3.10 environment (no matplotlib needed)
python .\scripts\analyze_formal_results.py --tables-only --no-audit-check
```

Install analysis-only plotting dependencies into a separate environment when needed using `../../requirements-analysis.txt` (keep the frozen benchmark `.venv` unmodified).

# Table 4: Correctness, Wire Telemetry, and Segregated Evidence Ledger

Note: Formal Phase 4.3 counts exclude Phase 4.1 pilots, Phase 3.3 suite runs, and Phase 3.4R pytest runs. Equivalence covers conditional final-state BSON equality within the restricted 4-SCO scope.

| Evidence Category | Metric / Scope | Verified Result |
| --- | --- | --- |
| Formal Phase 4.3 campaign (confirmatory) | Distinct workload bundles (study slots) | 41 / 41 (53 study slots; 3 shared ref bundles) |
| Formal Phase 4.3 campaign (confirmatory) | Raw / warm-up / measured DB runs | 2583 total (574 warm-up + 2009 measured) |
| Formal Phase 4.3 campaign (confirmatory) | Correctness & matched-comparison eligibility | 2009/2009 (independent_and_b1_complete); 2009/2009 eligible |
| Formal Phase 4.3 campaign (confirmatory) | P1 planner pairs (explicit_dag vs prefix_ready) | 369/369 equivalent (287/287 measured) |
| Formal Phase 4.3 campaign (confirmatory) | Fallbacks / unexpected failures / boundary errors | 0 fallbacks / 0 failures / 0 boundary errors |
| Formal Phase 4.3 wire telemetry | Client-wire cmd parity & clean writes | 2009/2,009 exact match; 0 write errors; 27,254,318 matched / 24,751,965 modified |
| Formal Phase 4.3 explain diagnostics | Offline per-entry initial-state dry-run reports | 287 config reports (3203 entry dry-runs; stages=['UPDATE + COLLSCAN']) |
| Separate Phase 4.1 pilot calibration (excluded) | Calibration-only 17 bundles (+ 100k RAM check) | 17 bundles; 861 raw / 623 measured verified; NOT pooled into Table 5-11 |
| Separate Phase 3.3 correctness suite (excluded) | Deterministic & seeded correctness + boundary controls | 46 valid bundles (322 passes) + 49 boundary controls; separate suite |
| Separate Phase 3.4R release pytest suite (excluded) | Offline unit + live integration test suite (audit34release-815d) | 209/209 pytest tests passed in 248.31s (20/20 module hashes still match) |

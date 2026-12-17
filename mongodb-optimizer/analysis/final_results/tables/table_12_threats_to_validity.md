# Table 12: Validity Threats, Concrete Mitigations, and Scope Boundaries

Aligned with Document 08 §27, Document 09 v1.1 §11, and independent Phase 4.3 audit disclosures.

| Category | Threat / Limitation | Mitigation & Honest Disclosure |
| --- | --- | --- |
| Internal Validity | Single Windows 11 desktop OS/CPU thermal jitter & balanced order carryover | 2 warm-ups, 7 measured blocks in exact cyclic Latin square ([0..6] covered once each), robust medians + IQRs + Mean/SD side-by-side; no ad-hoc trimming. |
| Internal Validity | SA_A_INDEP_S1 runner wall-clock duration recovery (199.5106 s) | All 63 raw DB rows, 9 P1 rows, and CSV/JSON exports intact; ancillary wall duration recovered from log start + summary mtime, disclosed cleanly without rerun. |
| Construct Validity | Emitted pipeline stages & wire cmd counts are structural, not physical scan counts | Native modifiers separated from pipeline stages; zero-denominator stage ratios marked undefined; per-entry initial-state explain kept diagnostic only. |
| Construct Validity | Client-observed execution time vs. server-only isolated CPU time | Strictly partitioned into planning_time_ms (perf_counter_ns), preflight_read_time_ms, and client-observed execution_time_ms under acknowledged w>=1. |
| Baseline Validity | Adapted Orion-style Python B2 vs. original Java/Xtend Orion | Explicitly labeled adapted Python/PyMongo emulation matching contiguous same-collection ordered bulkWrite; direct JVM comparison avoided. |
| Conclusion Validity | n=3 independent seed pairs per condition & Study C/D factor co-variation | No overstated p-values over 21 non-independent timings; practical decision gates (>=15%, >=25 ms, 3/3 seeds) applied; K1/K2 descriptive; Study C/D co-variation stated. |
| External Validity | Single-node unindexed MongoDB 8.0.38, synthetic BSON data, restricted 4 top-level SCOs | Scope explicitly bounded away from nested fields, concurrent writes, transactions, rollback equivalence, secondary indexes, and sharded clusters; max formalized at 10,000 docs (100k isolated pilot ceiling note). |

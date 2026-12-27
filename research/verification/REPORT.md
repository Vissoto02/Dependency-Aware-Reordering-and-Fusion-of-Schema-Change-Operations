# Independent Phase 4.3 verification

**FORMAL RESULTS VALID — REPORTING CORRECTIONS REQUIRED**

Proceed to final analysis, figures and paper writing using the archived observations. The corrections concern population units and the labels on statistical estimates. No material experimental defect or need for another database run was identified.

## Campaign and preservation

| Archived evidence | Verified result |
|---|---:|
| Distinct workload bundles / study slots | 41 / 53 |
| Warm-up / measured / total database observations | 574 / 2,009 / 2,583 |
| Measured correctness / matched eligibility | 2,009 / 2,009 each |
| Equivalent planner pairs, including warm-ups | 369 / 369 |
| Measured planner pairs | 287 / 287 equivalent |
| Configuration-level explain reports | 287 |
| Unexpected failures / fallbacks | 0 / 0 |

All workloads have two warm-up and seven measured blocks. Each block contains each of the seven configurations once. Within each workload every configuration occupied each measured order position exactly once. Actual and requested configurations agree. Every measured record identifies an independently verified result and completed B1 differential verification, a verified initial reset, acknowledged writes and successful wire commands. Every formal observation joins to the expected experiment, seeds and three fingerprints. CSV and JSON agree field by field. Folding each journal by identity through its final record reproduces the JSON. The boundary exports contain no observations. Shared references enter campaign counts once. End-to-end time equals planning plus preflight reads plus client-observed execution to floating-point precision (maximum residual below 0.000000001 ms). P1 charges precisely its prefix-ready duration. Its alternative timing matches the explicit planner record.

The 41 workloads ran sequentially on December 4, 2026. The first logged start was 09:19:55.155631 UTC and the final logged finish was 12:13:53.072159 UTC. Cumulative runner duration was 10,038.7533 s (2 h 47 min 18.75 s). The logged campaign span was 10,437.9165 s (2 h 53 min 57.92 s), including 399.16 s outside the summed runner durations. The first workload's 199.5106 s is a recovered estimate. Its final summary file's modification time agrees with the recovered endpoint to within two microseconds. The wrapper recorded a post-run metadata error, followed by a skip on resume. One original start, 63 distinct original database records, nine planner records and the finalized exports support retaining that workload. The archive supplies no independent monotonic timer for its recovered duration.

SHA-256 inventories agreed for 1,128 files across the formal archive, prior audit directories, pilot artifacts, checkpoints, project references and module trees. All 16 production and four benchmark modules agree with the release-freeze hashes and archived environment records. The formal protocol snapshot remained byte-identical through verification. The design checkpoint contains the same protocol text with different line endings. The analysis used Python offline. No pytest run, MongoDB operation, benchmark or performance experiment was performed. Archived cleanup records show only the pre-existing env_check collection after every workload.

## Protocol and data

The approved bundle consistency API verified all 41 BSON/manifest pairs. The independently decoded document counts and script allocations, full fingerprints, requested generator settings and realized metrics are in workload_matrix.json. The 39 main workloads use total population mode. K1 and K2 store per_collection mode with exactly one target collection, yielding the approved 3,000 documents each. All 41 have zero additional untouched collections. Do not add the environment-check collection to any study population.

| Study | Distinct + reused | Verified design and principal observation |
|---|---:|---|
| A | 18 + 0 | Six families, three predetermined seed pairs each, 3,000 total documents, three collections, 25 SCOs. Fusion alone helped chains and adjacent-friendly scripts most. Grouping helped the independent, mixed, multi-collection and limited-consolidation families most. |
| B | 6 + 3 | 1,000 / 3,000 / 10,000 total, split 334/333/333, 1,000/1,000/1,000 and 3,334/3,333/3,333. Corresponding scripts are byte-fingerprint identical. C2 execution medians across seeds rose from 55.80 to 192.45 to 551.76 ms. |
| C | 6 + 3 | 10 / 25 / 50 SCOs at 3,000 total. C2 execution medians rose from 133.99 to 192.45 to 237.90 ms. Realized operation mix, allocation and conflict topology change. Global densities span 0.0222–0.0889, 0.0333–0.0833 and 0.0253–0.0367, respectively. |
| D | 6 + 3 | One / three / five collections contain 3,000 / 1,000 / 600 documents each, always 3,000 total. C2 execution medians were 281.51 / 192.45 / 140.98 ms. Each script has 25 SCOs. Five-collection workloads assign 2–7 SCOs per collection versus all 25 to one collection. Global densities span 0.0600–0.0867, 0.0333–0.0833 and 0.0367–0.0533. Mix and allocation also vary. |
| E | 3 + 3 | Identical corresponding scripts, 3,000 total. Narrow and wide requested payloads are 2 fields × 24 bytes and 8 × 256 bytes, with maximum BSON document sizes 295 and 2,036 bytes. C2 execution medians were 192.45 / 198.74 ms and end-to-end medians 271.95 / 264.40 ms. These results supply no general width penalty across outcomes. |
| F | 2 + 0 | K1 and K2 each have one collection and 3,000 documents, five initial fields, multi-attribute width one and two extra payload fields at 16 bytes. K1 uses seed 5104 for both generators, four SCOs (ADD/DELETE/RENAME/CAST = 1/1/1/1), one edge. K2 uses 5105 for both, six SCOs (2/0/2/2), two edges. C4/P1 stage counts reverse from 4/5 to 6/5. These single instances receive descriptive results only. |

The main seed pairs are (5101,5201), (5102,5202) and (5103,5203). Studies B–E share the same three Study A mixed reference workloads. The matrix preserves the complete realized ADD/DELETE/RENAME/CAST counts and collection allocation per seed. Global density uses direct conflict edges divided by all unordered SCO pairs. Intra-collection density uses the sum of unordered SCO pairs within each collection. The requested mixed-generator parameter 0.45 is distinct from either realized density.

## Practical results and interpretation

Each cell below gives the aggregate median paired relative improvement in percent, execution / end-to-end. Positive favors the second configuration. An asterisk marks an endpoint passing all three protocol criteria (absolute relative change ≥15%, absolute paired time difference ≥25 ms, and agreement of all three seed directions). Each seed first contributes its own median over seven matched repetitions. Sample sizes for independent inference are three per condition. No p-values were calculated. Differences below the threshold can still matter in other settings.

| Unique condition | B1 → B2 | B2 → C1 | C1 → C2 |
|---|---:|---:|---:|
| A independent | 5.5 / 5.0 | −9.4 / −13.0 | 76.1* / 70.3* |
| A chains | −0.4 / 2.0 | 73.4* / 66.8* | 15.3* / 3.8 |
| A mixed reference | 0.9 / −0.3 | −0.3 / −4.5 | 76.2* / 70.2* |
| A multi-collection | −1.5 / −1.5 | −10.7 / −14.0 | 79.0* / 73.0* |
| A adjacent-friendly | 2.8 / 2.8 | 73.9* / 68.8* | −2.8 / −9.4 |
| A limited consolidation | 1.8 / 0.4 | 2.7 / −2.6 | 77.2* / 70.4* |
| B 1,000 documents | −2.8 / −5.0 | 3.9 / −7.0 | 75.4* / 56.4* |
| B 10,000 documents | −0.4 / 0.2 | 5.5 / 3.7 | 74.0* / 71.6* |
| C 10 SCOs | −5.8 / −6.0 | 3.7 / 0.9 | 57.2* / 50.7* |
| C 50 SCOs | 1.9 / 0.9 | −2.7 / −6.6 | 83.3* / 77.2* |
| D one collection | −0.4 / −0.4 | 87.3* / 85.6* | −1.4 / −4.6 |
| D five collections | −1.2 / −1.2 | −1.9 / −10.7 | 67.0* / 58.1* |
| E wide | −1.6 / −1.0 | 0.6 / −3.0 | 76.9* / 71.0* |

Ordered batching alone did not pass either practical threshold combination in any condition. B2 is an adapted Orion-style Python/PyMongo implementation. Contiguous pipeline fusion passed both endpoints for three conditions. Stable grouping passed execution for 11 of 13 unique conditions and end-to-end for 10. In chains, its paired execution saving was 32.21 ms (15.34%) and its end-to-end saving fell to 9.92 ms (3.81%). Planning and preflight consume part of an execution saving. In the mixed reference, adjacent consolidation gave +2.4% execution and −2.2% end-to-end, an example of a small execution gain reversing after overhead. Separate medians of components need not sum to the median total.

C3 reduced stages relative to C2 on 35/41 bundles. Against C3, C4 reduced stages on 28 and tied on 13. P1 reduced stages on 29, tied on 11 and added a stage on K1. Between the schedulers, P1 emitted fewer stages on nine bundles, C4 on three, and 29 tied. Neither scheduler has a universal structural advantage. None of C2 → C3, C3 → C4, C3 → P1 or C4 → P1 passed the practical runtime criteria for either endpoint in any three-seed condition. This leaves open smaller effects. K2 illustrates the distinction directly: P1 emitted one fewer stage and had a lower execution median (138.62 vs 143.83 ms), while its end-to-end median was higher (165.72 vs 160.11 ms).

For mixed seed 2 the 25 logical SCOs remained fixed. B1 / B2 / C1 / C2 issued 25 / 21 / 21 / 3 client calls and wire command attempts, carrying 25 / 25 / 21 / 3 actual update entries. C3, C4 and P1 retained C2's three calls and entries. C3 / C4 / P1 emitted 34 / 30 / 29 stages. B1 and B2 combine native modifier and pipeline entries. Stage-reduction percentages are restricted to pipeline configurations and zero denominators are undefined. Fewer stages, entries or attempts cannot establish physical scan counts. Explain reports describe per-entry initial-state dry runs. The measured-run wire replies are the separate source for observed write outcomes.

## P1 representation

All 369 recorded comparisons agreed on the emitted plan. Each measured seed-level paired median favored prefix-ready. The explicit planner recorded the workload's SCO count and direct DAG edges. Prefix-ready recorded zero materialized DAG nodes and edges. In the three 50-SCO workloads the explicit DAG had 45, 31 and 42 edges respectively.

| 50-SCO seed | Explicit median ms | Prefix median ms | Median paired saving ms | Median paired saving % |
|---|---:|---:|---:|---:|
| 1 | 142.13 | 109.53 | 20.04 | 15.63 |
| 2 | 153.32 | 133.73 | 16.80 | 12.91 |
| 3 | 126.18 | 104.99 | 22.98 | 18.21 |
| Median across seeds | 142.13 | 109.53 | 20.04 | 15.63 |

The first two columns summarize each representation independently within each seed. The third takes the median of the seven within-repetition explicit-minus-prefix differences for each seed. The fourth takes the median of seven differences divided by their own explicit times. Each column then takes the median across three seeds. Subtracting the two marginal aggregate medians yields 32.60 ms and answers a different question. The reported 20.04 ms and 15.63% both reproduce. The seven matched execution configurations include only one P1 database run per repetition.

## Discrepancies, limitations and paper handoff

**A — Reporting.** Label document scalability in total target documents. The preliminary JSON's stored specifications and counts already use the correct population. Reserve per-collection labels for explicit allocations and the one-collection controls. Use distinct labels for marginal planner medians, paired differences, paired relative savings, ratios of medians and medians of paired speedups. Label 2 h 47 min as cumulative runner duration.

**B — Recalculation.** No material numerical or practical-classification discrepancy was identified in the archived preliminary results. The preliminary study comparison set omits the direct B2 → C1 contrast. The independent tables supply it for every workload and condition alongside all other configuration pairs. No database observations are missing.

**C — Limits.** Three independent synthetic seeds per main condition, two single-instance controls, a single recorded Windows 11 / Python 3.13.2 / PyMongo 4.20.2 / MongoDB 8.0.38 environment and residual within-workload variability limit generalization. Studies C and D vary multiple realized properties. Shared-reference cells reuse the same evidence, and balanced order cannot eliminate all drift. The first runner duration is approximate.

**D — Experimental defects.** None identified. No additional database experiments are required.

For the workload table, use workload_matrix.json with per-seed operation mix, density, allocation, width and fingerprints. Use verification.json for the correctness table. For execution and end-to-end figures, plot seed-level effects side by side and show seed ranges from condition_comparisons.csv; use descriptive.csv for absolute times and within-workload IQRs. Use the three matched script identities for the document scalability chart. For the structural chart, show calls, wire entries and pipeline stages separately, including both reversal controls. For planner overhead, use planner_seeds.csv and planner_conditions.csv with the estimator labels above. Discuss the contrast between grouping's substantial measured gains and reordering's predominantly structural gains.

## Independent files

All files are under C:/DBMS/audit43-99e6. bundles.py runs the approved offline API and writes bundles.jsonl. verify.py reconciles the records and produces workload_matrix.json, verification.json, descriptive.csv, seed_comparisons.csv, condition_comparisons.csv, structure.csv, structural_comparisons.csv, planner_seeds.csv, planner_conditions.csv, chronology.csv and preliminary_numeric_differences.json. The descriptive output includes observation count, median, linearly interpolated quartiles, IQR, mean, sample SD, minimum and maximum for all four timing components. Paired outputs distinguish baseline-median/optimized-median from median within-repetition speedup. preserve.py and preservation_before.json support file integrity checks. protocol.py compares the protocol texts. discrepancies.json records the reporting findings by class.

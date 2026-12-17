# Table 7: Emitted Aggregation Stage Reduction Across All 41 Distinct Workload Bundles

Calculated solely over aggregation_stage_count (C2-P1 contain 0 native modifier entries). Negative delta indicates Opt emitted more stages than Base (SF_K1_CTRL for P1 vs C3/C4; SC_SCO50_S1, SD_C5_S1, SF_K1_CTRL for P1 vs C4).

| Contrast (Base -> Opt) | Total Bundles | Reduced (Opt < Base) | Tied (Opt == Base) | Increased (Opt > Base) | Median Stage Reduction | Max Stage Reduction | Min Stage Reduction | Workloads with Increase | Workloads at Max Reduction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| C2 -> C3 | 41 | 35 | 6 | 0 | 2 | 13 | 0 | None | SC_SCO50_S3 |
| C3 -> C4 | 41 | 28 | 13 | 0 | 2 | 10 | 0 | None | SC_SCO50_S1 |
| C3 -> P1 | 41 | 29 | 11 | 1 | 2 | 10 | -1 | SF_K1_CTRL(-1) | SC_SCO50_S2, SC_SCO50_S3, SD_C1_S3 |
| C4 -> P1 | 41 | 9 | 29 | 3 | 0 | 2 | -1 | SC_SCO50_S1(-1), SD_C5_S1(-1), SF_K1_CTRL(-1) | SC_SCO50_S3, SD_C1_S2 |

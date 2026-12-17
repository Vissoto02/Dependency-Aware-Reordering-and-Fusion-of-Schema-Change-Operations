# Table 8: Document 09 v1.1 Practical Significance Matrix (13 Three-Seed Conditions)

Practical PASS requires |Rel| >= 15.0%, |Diff| >= 25.0 ms (median of 3 seed-level paired medians), and 3/3 seed direction agreement. RatioMed and MedPairedSpd are distinct estimators.

| Condition | Contrast | Mechanism | Exec Rel (%) | Exec Diff (ms) | Exec RatioMed | Exec MedPairedSpd | Exec Seeds (+/-) | Exec Practical | E2E Rel (%) | E2E Diff (ms) | E2E RatioMed | E2E MedPairedSpd | E2E Seeds (+/-) | E2E Practical |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| SA_A_INDEP | B1 -> B2 | Ordered bulk batching | +5.51 | +40.91 | 1.058x | 1.058x | 2+/1- | No | +5.00 | +38.43 | 1.049x | 1.053x | 2+/1- | No |
| SA_A_INDEP | B2 -> C1 | Contiguous pipeline fusion | -9.44 | -85.28 | 0.996x | 0.914x | 1+/2- | No | -13.02 | -112.68 | 0.963x | 0.885x | 1+/2- | No |
| SA_A_INDEP | C1 -> C2 | Stable collection grouping | +76.13 | +636.56 | 4.118x | 4.189x | 3+/0- | PASS | +70.27 | +632.37 | 3.224x | 3.363x | 3+/0- | PASS |
| SA_A_INDEP | C2 -> C3 | Adjacent stage consolidation | +5.07 | +8.59 | 1.068x | 1.053x | 3+/0- | No | +3.43 | +8.18 | 1.057x | 1.036x | 3+/0- | No |
| SA_A_INDEP | C3 -> C4 | Greedy rolling-barrier reordering | +0.50 | +0.89 | 0.995x | 1.005x | 2+/1- | No | +0.92 | +2.15 | 1.010x | 1.009x | 2+/1- | No |
| SA_A_INDEP | C3 -> P1 | Priority DAG reordering | +2.66 | +4.82 | 0.895x | 1.027x | 2+/1- | No | +3.30 | +10.13 | 0.921x | 1.034x | 2+/1- | No |
| SA_A_INDEP | C4 -> P1 | Priority vs. greedy heuristic | -2.42 | -4.23 | 0.868x | 0.976x | 1+/2- | No | -1.75 | -4.23 | 0.922x | 0.983x | 1+/2- | No |
| SA_A_INDEP | B1 -> P1 | Full P1 vs. sequential | +76.57 | +569.80 | 4.241x | 4.268x | 3+/0- | PASS | +68.19 | +539.91 | 3.138x | 3.144x | 3+/0- | PASS |
| SA_B_CHAIN | B1 -> B2 | Ordered bulk batching | -0.43 | -2.69 | 1.011x | 0.996x | 1+/2- | No | +2.03 | +15.67 | 1.009x | 1.021x | 2+/1- | No |
| SA_B_CHAIN | B2 -> C1 | Contiguous pipeline fusion | +73.38 | +495.53 | 3.561x | 3.757x | 3+/0- | PASS | +66.80 | +478.08 | 2.907x | 3.012x | 3+/0- | PASS |
| SA_B_CHAIN | C1 -> C2 | Stable collection grouping | +15.34 | +32.21 | 1.218x | 1.181x | 3+/0- | PASS | +3.81 | +9.92 | 1.103x | 1.040x | 3+/0- | No |
| SA_B_CHAIN | C2 -> C3 | Adjacent stage consolidation | +2.32 | +3.41 | 1.009x | 1.024x | 2+/1- | No | -0.63 | -1.57 | 1.009x | 0.994x | 1+/2- | No |
| SA_B_CHAIN | C3 -> C4 | Greedy rolling-barrier reordering | -3.31 | -5.46 | 1.028x | 0.968x | 1+/2- | No | -3.57 | -7.70 | 0.972x | 0.965x | 1+/2- | No |
| SA_B_CHAIN | C3 -> P1 | Priority DAG reordering | +1.14 | +1.76 | 1.012x | 1.012x | 2+/1- | No | -0.66 | -1.35 | 1.006x | 0.993x | 1+/2- | No |
| SA_B_CHAIN | C4 -> P1 | Priority vs. greedy heuristic | -5.77 | -9.22 | 0.894x | 0.945x | 1+/2- | No | -1.73 | -4.00 | 0.918x | 0.983x | 1+/2- | No |
| SA_B_CHAIN | B1 -> P1 | Full P1 vs. sequential | +75.94 | +558.89 | 4.306x | 4.156x | 3+/0- | PASS | +68.96 | +521.99 | 3.314x | 3.221x | 3+/0- | PASS |
| SA_C_MIXED | B1 -> B2 | Ordered bulk batching | +0.91 | +6.66 | 1.010x | 1.009x | 2+/1- | No | -0.34 | -2.55 | 1.007x | 0.997x | 1+/2- | No |
| SA_C_MIXED | B2 -> C1 | Contiguous pipeline fusion | -0.30 | -3.13 | 1.039x | 0.997x | 1+/2- | No | -4.46 | -44.92 | 1.005x | 0.957x | 1+/2- | No |
| SA_C_MIXED | C1 -> C2 | Stable collection grouping | +76.22 | +582.99 | 3.949x | 4.205x | 3+/0- | PASS | +70.15 | +581.88 | 3.160x | 3.351x | 3+/0- | PASS |
| SA_C_MIXED | C2 -> C3 | Adjacent stage consolidation | +2.45 | +3.75 | 1.020x | 1.025x | 2+/1- | No | -2.20 | -5.96 | 0.996x | 0.979x | 1+/2- | No |
| SA_C_MIXED | C3 -> C4 | Greedy rolling-barrier reordering | +2.77 | +6.59 | 1.063x | 1.028x | 2+/1- | No | +3.46 | +10.98 | 1.032x | 1.036x | 3+/0- | No |
| SA_C_MIXED | C3 -> P1 | Priority DAG reordering | +3.79 | +9.01 | 1.035x | 1.039x | 3+/0- | No | +0.56 | +1.83 | 1.014x | 1.006x | 3+/0- | No |
| SA_C_MIXED | C4 -> P1 | Priority vs. greedy heuristic | -0.43 | -0.68 | 0.973x | 0.996x | 1+/2- | No | -2.78 | -8.18 | 0.991x | 0.973x | 1+/2- | No |
| SA_C_MIXED | B1 -> P1 | Full P1 vs. sequential | +76.27 | +612.86 | 4.271x | 4.214x | 3+/0- | PASS | +69.13 | +585.84 | 3.304x | 3.239x | 3+/0- | PASS |
| SA_D_MULTI | B1 -> B2 | Ordered bulk batching | -1.48 | -10.02 | 0.994x | 0.985x | 1+/2- | No | -1.52 | -10.75 | 1.003x | 0.985x | 1+/2- | No |
| SA_D_MULTI | B2 -> C1 | Contiguous pipeline fusion | -10.68 | -77.04 | 0.922x | 0.903x | 0+/3- | No | -13.95 | -109.56 | 0.889x | 0.878x | 0+/3- | No |
| SA_D_MULTI | C1 -> C2 | Stable collection grouping | +78.98 | +630.28 | 4.600x | 4.758x | 3+/0- | PASS | +72.96 | +626.14 | 3.551x | 3.698x | 3+/0- | PASS |
| SA_D_MULTI | C2 -> C3 | Adjacent stage consolidation | +5.08 | +8.35 | 1.078x | 1.054x | 3+/0- | No | +1.57 | +4.14 | 1.026x | 1.016x | 2+/1- | No |
| SA_D_MULTI | C3 -> C4 | Greedy rolling-barrier reordering | -3.40 | -5.62 | 0.992x | 0.967x | 0+/3- | No | -3.51 | -8.92 | 1.011x | 0.966x | 1+/2- | No |
| SA_D_MULTI | C3 -> P1 | Priority DAG reordering | -2.64 | -3.77 | 0.872x | 0.974x | 1+/2- | No | -6.64 | -13.37 | 0.902x | 0.938x | 0+/3- | No |
| SA_D_MULTI | C4 -> P1 | Priority vs. greedy heuristic | -5.62 | -10.00 | 0.976x | 0.947x | 0+/3- | No | -3.90 | -9.96 | 1.007x | 0.962x | 0+/3- | No |
| SA_D_MULTI | B1 -> P1 | Full P1 vs. sequential | +75.08 | +552.62 | 4.004x | 4.013x | 3+/0- | PASS | +66.88 | +512.02 | 2.930x | 3.020x | 3+/0- | PASS |
| SA_E_ADJ | B1 -> B2 | Ordered bulk batching | +2.77 | +19.26 | 1.022x | 1.029x | 3+/0- | No | +2.81 | +18.40 | 1.022x | 1.029x | 3+/0- | No |
| SA_E_ADJ | B2 -> C1 | Contiguous pipeline fusion | +73.87 | +499.79 | 3.971x | 3.827x | 3+/0- | PASS | +68.78 | +482.57 | 3.240x | 3.203x | 3+/0- | PASS |
| SA_E_ADJ | C1 -> C2 | Stable collection grouping | -2.77 | -4.60 | 0.975x | 0.973x | 1+/2- | No | -9.43 | -19.56 | 0.938x | 0.914x | 1+/2- | No |
| SA_E_ADJ | C2 -> C3 | Adjacent stage consolidation | +0.99 | +1.70 | 1.010x | 1.010x | 2+/1- | No | +0.30 | +0.69 | 1.003x | 1.003x | 2+/1- | No |
| SA_E_ADJ | C3 -> C4 | Greedy rolling-barrier reordering | -1.16 | -1.66 | 1.048x | 0.988x | 1+/2- | No | -0.02 | -0.04 | 1.031x | 1.000x | 1+/2- | No |
| SA_E_ADJ | C3 -> P1 | Priority DAG reordering | +11.83 | +19.31 | 1.146x | 1.134x | 3+/0- | No | +5.77 | +14.29 | 1.102x | 1.061x | 3+/0- | No |
| SA_E_ADJ | C4 -> P1 | Priority vs. greedy heuristic | +2.73 | +4.77 | 1.083x | 1.028x | 2+/1- | No | +2.76 | +6.10 | 1.062x | 1.028x | 2+/1- | No |
| SA_E_ADJ | B1 -> P1 | Full P1 vs. sequential | +78.04 | +527.46 | 4.533x | 4.553x | 3+/0- | PASS | +70.73 | +503.95 | 3.224x | 3.416x | 3+/0- | PASS |
| SA_F_LIMIT | B1 -> B2 | Ordered bulk batching | +1.79 | +13.57 | 1.017x | 1.018x | 2+/1- | No | +0.39 | +3.07 | 1.008x | 1.004x | 2+/1- | No |
| SA_F_LIMIT | B2 -> C1 | Contiguous pipeline fusion | +2.67 | +19.98 | 0.989x | 1.027x | 3+/0- | No | -2.59 | -20.46 | 0.949x | 0.975x | 1+/2- | No |
| SA_F_LIMIT | C1 -> C2 | Stable collection grouping | +77.19 | +585.94 | 4.361x | 4.384x | 3+/0- | PASS | +70.40 | +582.05 | 3.504x | 3.378x | 3+/0- | PASS |
| SA_F_LIMIT | C2 -> C3 | Adjacent stage consolidation | -0.37 | -0.59 | 0.996x | 0.996x | 1+/2- | No | -0.88 | -2.18 | 1.001x | 0.991x | 1+/2- | No |
| SA_F_LIMIT | C3 -> C4 | Greedy rolling-barrier reordering | -2.15 | -3.74 | 0.979x | 0.979x | 1+/2- | No | +3.50 | +8.55 | 1.059x | 1.036x | 2+/1- | No |
| SA_F_LIMIT | C3 -> P1 | Priority DAG reordering | -1.95 | -3.99 | 0.958x | 0.981x | 1+/2- | No | +1.95 | +4.92 | 0.944x | 1.020x | 2+/1- | No |
| SA_F_LIMIT | C4 -> P1 | Priority vs. greedy heuristic | +4.55 | +9.29 | 0.992x | 1.048x | 2+/1- | No | +2.92 | +6.66 | 1.018x | 1.030x | 2+/1- | No |
| SA_F_LIMIT | B1 -> P1 | Full P1 vs. sequential | +78.53 | +603.74 | 4.658x | 4.658x | 3+/0- | PASS | +71.13 | +574.22 | 3.447x | 3.464x | 3+/0- | PASS |
| SB_1K | B1 -> B2 | Ordered bulk batching | -2.82 | -6.18 | 0.976x | 0.973x | 1+/2- | No | -4.99 | -12.35 | 0.982x | 0.952x | 1+/2- | No |
| SB_1K | B2 -> C1 | Contiguous pipeline fusion | +3.92 | +10.23 | 1.024x | 1.041x | 3+/0- | No | -7.04 | -17.55 | 0.906x | 0.934x | 1+/2- | No |
| SB_1K | C1 -> C2 | Stable collection grouping | +75.40 | +182.25 | 4.062x | 4.065x | 3+/0- | PASS | +56.36 | +179.39 | 2.436x | 2.291x | 3+/0- | PASS |
| SB_1K | C2 -> C3 | Adjacent stage consolidation | +7.61 | +4.71 | 1.041x | 1.082x | 3+/0- | No | +0.19 | +0.22 | 0.990x | 1.002x | 2+/1- | No |
| SB_1K | C3 -> C4 | Greedy rolling-barrier reordering | +8.36 | +4.07 | 1.080x | 1.091x | 2+/1- | No | +7.08 | +8.91 | 1.117x | 1.076x | 3+/0- | No |
| SB_1K | C3 -> P1 | Priority DAG reordering | +6.49 | +3.16 | 1.140x | 1.069x | 3+/0- | No | +4.21 | +5.08 | 1.120x | 1.044x | 3+/0- | No |
| SB_1K | C4 -> P1 | Priority vs. greedy heuristic | -1.74 | -0.90 | 0.972x | 0.983x | 1+/2- | No | -1.61 | -1.64 | 0.970x | 0.984x | 1+/2- | No |
| SB_1K | B1 -> P1 | Full P1 vs. sequential | +80.65 | +201.04 | 5.304x | 5.168x | 3+/0- | PASS | +62.24 | +172.47 | 2.639x | 2.649x | 3+/0- | PASS |
| SB_10K | B1 -> B2 | Ordered bulk batching | -0.41 | -9.61 | 1.017x | 0.996x | 1+/2- | No | +0.17 | +3.92 | 1.019x | 1.002x | 2+/1- | No |
| SB_10K | B2 -> C1 | Contiguous pipeline fusion | +5.50 | +122.47 | 1.042x | 1.058x | 3+/0- | No | +3.69 | +83.87 | 1.033x | 1.038x | 3+/0- | No |
| SB_10K | C1 -> C2 | Stable collection grouping | +74.01 | +1571.34 | 3.853x | 3.848x | 3+/0- | PASS | +71.56 | +1554.37 | 3.483x | 3.517x | 3+/0- | PASS |
| SB_10K | C2 -> C3 | Adjacent stage consolidation | -5.19 | -28.02 | 0.940x | 0.951x | 0+/3- | No | -6.14 | -37.64 | 0.962x | 0.942x | 0+/3- | No |
| SB_10K | C3 -> C4 | Greedy rolling-barrier reordering | +5.09 | +30.24 | 1.052x | 1.054x | 3+/0- | No | +5.79 | +36.94 | 1.028x | 1.061x | 3+/0- | No |
| SB_10K | C3 -> P1 | Priority DAG reordering | +5.99 | +35.07 | 1.047x | 1.064x | 3+/0- | No | +5.82 | +37.45 | 1.032x | 1.062x | 3+/0- | No |
| SB_10K | C4 -> P1 | Priority vs. greedy heuristic | +1.98 | +10.77 | 0.995x | 1.020x | 3+/0- | No | +2.74 | +18.55 | 0.982x | 1.028x | 3+/0- | No |
| SB_10K | B1 -> P1 | Full P1 vs. sequential | +75.41 | +1783.53 | 4.082x | 4.066x | 3+/0- | PASS | +73.01 | +1753.53 | 3.717x | 3.705x | 3+/0- | PASS |
| SC_SCO10 | B1 -> B2 | Ordered bulk batching | -5.83 | -13.43 | 0.966x | 0.945x | 1+/2- | No | -6.04 | -14.85 | 0.978x | 0.943x | 1+/2- | No |
| SC_SCO10 | B2 -> C1 | Contiguous pipeline fusion | +3.72 | +12.68 | 1.053x | 1.039x | 2+/1- | No | +0.93 | +3.23 | 1.031x | 1.009x | 2+/1- | No |
| SC_SCO10 | C1 -> C2 | Stable collection grouping | +57.23 | +171.56 | 2.185x | 2.338x | 3+/0- | PASS | +50.67 | +167.27 | 1.932x | 2.027x | 3+/0- | PASS |
| SC_SCO10 | C2 -> C3 | Adjacent stage consolidation | +4.63 | +5.27 | 1.065x | 1.049x | 2+/1- | No | +1.61 | +2.75 | 1.065x | 1.016x | 2+/1- | No |
| SC_SCO10 | C3 -> C4 | Greedy rolling-barrier reordering | +2.64 | +3.02 | 1.052x | 1.027x | 3+/0- | No | +3.85 | +7.42 | 1.068x | 1.040x | 3+/0- | No |
| SC_SCO10 | C3 -> P1 | Priority DAG reordering | +2.22 | +2.33 | 1.043x | 1.023x | 2+/1- | No | +0.83 | +1.09 | 1.069x | 1.008x | 2+/1- | No |
| SC_SCO10 | C4 -> P1 | Priority vs. greedy heuristic | -0.27 | -0.28 | 0.995x | 0.997x | 1+/2- | No | +0.05 | +0.08 | 0.978x | 1.001x | 2+/1- | No |
| SC_SCO10 | B1 -> P1 | Full P1 vs. sequential | +56.43 | +132.82 | 2.259x | 2.295x | 3+/0- | PASS | +48.01 | +123.24 | 1.781x | 1.923x | 3+/0- | PASS |
| SC_SCO50 | B1 -> B2 | Ordered bulk batching | +1.89 | +28.10 | 0.993x | 1.019x | 2+/1- | No | +0.91 | +13.69 | 0.993x | 1.009x | 2+/1- | No |
| SC_SCO50 | B2 -> C1 | Contiguous pipeline fusion | -2.71 | -41.12 | 0.971x | 0.974x | 1+/2- | No | -6.63 | -103.93 | 0.931x | 0.938x | 0+/3- | No |
| SC_SCO50 | C1 -> C2 | Stable collection grouping | +83.27 | +1218.16 | 6.177x | 5.977x | 3+/0- | PASS | +77.16 | +1207.45 | 4.426x | 4.377x | 3+/0- | PASS |
| SC_SCO50 | C2 -> C3 | Adjacent stage consolidation | +1.89 | +4.17 | 0.962x | 1.019x | 2+/1- | No | -2.87 | -9.90 | 0.999x | 0.972x | 1+/2- | No |
| SC_SCO50 | C3 -> C4 | Greedy rolling-barrier reordering | +2.88 | +6.22 | 1.074x | 1.030x | 2+/1- | No | +5.73 | +20.63 | 1.018x | 1.061x | 3+/0- | No |
| SC_SCO50 | C3 -> P1 | Priority DAG reordering | +1.48 | +3.60 | 1.054x | 1.015x | 2+/1- | No | +1.85 | +7.05 | 1.076x | 1.019x | 3+/0- | No |
| SC_SCO50 | C4 -> P1 | Priority vs. greedy heuristic | +4.91 | +12.25 | 1.016x | 1.052x | 2+/1- | No | +5.49 | +20.38 | 1.036x | 1.058x | 2+/1- | No |
| SC_SCO50 | B1 -> P1 | Full P1 vs. sequential | +84.99 | +1249.64 | 6.874x | 6.660x | 3+/0- | PASS | +77.55 | +1153.93 | 4.480x | 4.455x | 3+/0- | PASS |
| SD_C1 | B1 -> B2 | Ordered bulk batching | -0.35 | -8.31 | 1.014x | 0.996x | 1+/2- | No | -0.41 | -9.85 | 1.010x | 0.996x | 1+/2- | No |
| SD_C1 | B2 -> C1 | Contiguous pipeline fusion | +87.30 | +1959.06 | 7.758x | 7.876x | 3+/0- | PASS | +85.64 | +1949.12 | 6.785x | 6.962x | 3+/0- | PASS |
| SD_C1 | C1 -> C2 | Stable collection grouping | -1.40 | -4.03 | 0.965x | 0.986x | 1+/2- | No | -4.63 | -14.28 | 0.932x | 0.956x | 0+/3- | No |
| SD_C1 | C2 -> C3 | Adjacent stage consolidation | +5.20 | +14.17 | 1.010x | 1.055x | 3+/0- | No | +3.51 | +12.20 | 1.036x | 1.036x | 2+/1- | No |
| SD_C1 | C3 -> C4 | Greedy rolling-barrier reordering | +8.51 | +23.71 | 1.093x | 1.093x | 2+/1- | No | +6.98 | +22.63 | 1.080x | 1.075x | 2+/1- | No |
| SD_C1 | C3 -> P1 | Priority DAG reordering | +11.11 | +29.45 | 1.093x | 1.125x | 2+/1- | No | +10.07 | +32.94 | 1.099x | 1.112x | 2+/1- | No |
| SD_C1 | C4 -> P1 | Priority vs. greedy heuristic | +0.89 | +2.08 | 0.976x | 1.009x | 2+/1- | No | -0.21 | -0.61 | 0.995x | 0.998x | 1+/2- | No |
| SD_C1 | B1 -> P1 | Full P1 vs. sequential | +88.90 | +1983.25 | 9.046x | 9.007x | 3+/0- | PASS | +86.51 | +1940.55 | 7.425x | 7.411x | 3+/0- | PASS |
| SD_C5 | B1 -> B2 | Ordered bulk batching | -1.23 | -5.57 | 1.011x | 0.988x | 1+/2- | No | -1.23 | -5.15 | 0.999x | 0.988x | 0+/3- | No |
| SD_C5 | B2 -> C1 | Contiguous pipeline fusion | -1.93 | -10.55 | 0.972x | 0.981x | 1+/2- | No | -10.71 | -63.82 | 0.901x | 0.903x | 0+/3- | No |
| SD_C5 | C1 -> C2 | Stable collection grouping | +67.01 | +325.30 | 3.047x | 3.031x | 3+/0- | PASS | +58.10 | +338.59 | 2.409x | 2.387x | 3+/0- | PASS |
| SD_C5 | C2 -> C3 | Adjacent stage consolidation | -1.93 | -2.74 | 0.997x | 0.981x | 1+/2- | No | +0.99 | +2.15 | 1.006x | 1.010x | 2+/1- | No |
| SD_C5 | C3 -> C4 | Greedy rolling-barrier reordering | +7.06 | +9.87 | 1.048x | 1.076x | 3+/0- | No | +1.34 | +3.08 | 0.996x | 1.014x | 3+/0- | No |
| SD_C5 | C3 -> P1 | Priority DAG reordering | -2.86 | -4.14 | 1.037x | 0.972x | 0+/3- | No | -0.89 | -2.11 | 1.015x | 0.991x | 1+/2- | No |
| SD_C5 | C4 -> P1 | Priority vs. greedy heuristic | -1.47 | -2.11 | 0.990x | 0.985x | 1+/2- | No | -4.27 | -9.44 | 1.009x | 0.959x | 0+/3- | No |
| SD_C5 | B1 -> P1 | Full P1 vs. sequential | +67.63 | +308.71 | 3.206x | 3.089x | 3+/0- | PASS | +53.76 | +266.95 | 2.215x | 2.163x | 3+/0- | PASS |
| SE_WIDE | B1 -> B2 | Ordered bulk batching | -1.61 | -13.55 | 0.994x | 0.984x | 0+/3- | No | -0.99 | -8.36 | 0.993x | 0.990x | 0+/3- | No |
| SE_WIDE | B2 -> C1 | Contiguous pipeline fusion | +0.62 | +5.31 | 0.998x | 1.006x | 2+/1- | No | -3.04 | -26.96 | 0.952x | 0.971x | 0+/3- | No |
| SE_WIDE | C1 -> C2 | Stable collection grouping | +76.91 | +644.30 | 4.283x | 4.330x | 3+/0- | PASS | +70.98 | +653.50 | 3.449x | 3.445x | 3+/0- | PASS |
| SE_WIDE | C2 -> C3 | Adjacent stage consolidation | -3.77 | -8.13 | 0.978x | 0.964x | 0+/3- | No | +1.02 | +2.69 | 0.962x | 1.010x | 2+/1- | No |
| SE_WIDE | C3 -> C4 | Greedy rolling-barrier reordering | +2.42 | +5.16 | 1.000x | 1.025x | 2+/1- | No | +4.51 | +13.06 | 0.991x | 1.047x | 2+/1- | No |
| SE_WIDE | C3 -> P1 | Priority DAG reordering | +6.06 | +12.89 | 1.043x | 1.064x | 3+/0- | No | +5.61 | +15.85 | 1.064x | 1.059x | 3+/0- | No |
| SE_WIDE | C4 -> P1 | Priority vs. greedy heuristic | +3.27 | +6.13 | 1.037x | 1.034x | 2+/1- | No | +2.27 | +5.61 | 1.029x | 1.023x | 3+/0- | No |
| SE_WIDE | B1 -> P1 | Full P1 vs. sequential | +76.15 | +637.80 | 4.284x | 4.192x | 3+/0- | PASS | +69.81 | +606.74 | 3.324x | 3.312x | 3+/0- | PASS |

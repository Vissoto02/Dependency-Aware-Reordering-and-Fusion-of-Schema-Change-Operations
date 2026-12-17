# Table 11: Sensitivity Analysis Summaries Across Studies B, C, D, and E

Note: Studies B and E hold exact script_fingerprint constant across levels; Studies C and D co-vary realized op mix and dependency densities alongside SCO/collection count.

| Sensitivity Sweep | Level | B1 Exec (ms) | C1 Exec (ms) | C2 Exec (ms) | C3 Exec (ms) | C4 Exec (ms) | P1 Exec (ms) | P1 Plan (ms) | P1 E2E (ms) | P1 Plan/E2E (%) | C1->C2 E2E (%) | B1->P1 E2E (Spd) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Study B (Population, const. scripts) | 1,000 total docs (334/333/333) | 249.21 | 240.22 | 55.80 | 57.19 | 47.26 | 48.94 | 54.52 | 112.31 | 48.50 | +56.36 | +62.24% (2.65x) |
| Study B (Population, const. scripts) | 3,000 total docs (1,000/1,000/1,000) [Shared Ref] | 801.81 | 760.00 | 192.45 | 199.05 | 178.60 | 188.95 | 76.56 | 244.78 | 31.30 | +70.15 | +69.13% (3.24x) |
| Study B (Population, const. scripts) | 10,000 total docs (3,334/3,333/3,333) | 2376.45 | 2141.06 | 551.76 | 587.05 | 561.79 | 550.37 | 58.60 | 618.46 | 9.50 | +71.56 | +73.01% (3.70x) |
| Study C (SCO count, co-varying mix/dens) | 10 SCOs (glob dens 0.0222–0.0889) | 275.30 | 287.23 | 133.99 | 122.84 | 116.82 | 118.32 | 28.84 | 152.22 | 18.90 | +50.67 | +48.01% (1.92x) |
| Study C (SCO count, co-varying mix/dens) | 25 SCOs (glob dens 0.0333–0.0833) [Shared Ref] | 801.81 | 760.00 | 192.45 | 199.05 | 178.60 | 188.95 | 76.56 | 244.78 | 31.30 | +70.15 | +69.13% (3.24x) |
| Study C (SCO count, co-varying mix/dens) | 50 SCOs (glob dens 0.0253–0.0367) | 1462.59 | 1454.75 | 237.90 | 242.76 | 224.33 | 212.77 | 109.53 | 350.58 | 31.20 | +77.16 | +77.55% (4.46x) |
| Study D (Collections, 3k total, co-varying) | 1 coll x 3,000 (glob dens 0.0600–0.0867) | 2263.37 | 271.89 | 281.51 | 273.94 | 252.04 | 250.62 | 60.86 | 307.29 | 19.80 | -4.63 | +86.51% (7.41x) |
| Study D (Collections, 3k total, co-varying) | 3 colls x 1,000 (glob dens 0.0333–0.0833) [Shared Ref] | 801.81 | 760.00 | 192.45 | 199.05 | 178.60 | 188.95 | 76.56 | 244.78 | 31.30 | +70.15 | +69.13% (3.24x) |
| Study D (Collections, 3k total, co-varying) | 5 colls x 600 (glob dens 0.0367–0.0533) | 454.14 | 473.58 | 140.98 | 144.45 | 142.07 | 145.11 | 71.86 | 225.76 | 31.80 | +58.10 | +53.76% (2.16x) |
| Study E (Payload width, const. scripts) | Narrow (2x24 B extra; 295 B max) [Shared Ref] | 801.81 | 760.00 | 192.45 | 199.05 | 178.60 | 188.95 | 76.56 | 244.78 | 31.30 | +70.15 | +69.13% (3.24x) |
| Study E (Payload width, const. scripts) | Wide (8x256 B extra; 2,036 B max) | 852.02 | 858.71 | 198.74 | 212.84 | 207.68 | 202.60 | 58.48 | 267.10 | 21.90 | +70.98 | +69.81% (3.31x) |

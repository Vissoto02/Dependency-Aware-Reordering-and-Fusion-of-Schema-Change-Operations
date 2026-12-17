# Table 2: Pinned Hardware, Software, and Server Environment

Source: Archived environment_metadata.json and campaign_execution_log.jsonl across 41 workloads.

| Component | Verified Setting |
| --- | --- |
| Operating System | Windows 11 (10.0.26300) |
| Processor | AMD64 Family 25 Model 68 Stepping 1, AuthenticAMD (16 logical cores) |
| Host Physical Memory | 16,366,272,512 B (15.24 GiB); free headroom 1.81–3.15 GiB |
| MongoDB Community Server | v8.0.38 (local single-node, unindexed except _id; database sco_research_dev) |
| Driver & Language | Python 3.13.2, PyMongo 4.20.2 |
| Write Concern & Read Pref | WriteConcern(acknowledged=True, {}), ReadPreference.Primary |
| Server Limits (hello / policy) | maxBsonObjectSize=16,777,216 B, maxMessageSizeBytes=48,000,000 B, maxWriteBatchSize=100,000, stageLimit=1000 |
| Production / Benchmark Hashes | All 16 src/*.py + 4 benchmarks/*.py SHA256 hashes unchanged across campaign |
| Campaign Execution Chronology | 41 bundles Dec 4 2026: cumulative runner 10038.75 s (2 h 47 min 18.75 s, run #1 199.5106 s recovered from log/mtime); logged span 10437.92 s (2 h 53 min 57.92 s) |

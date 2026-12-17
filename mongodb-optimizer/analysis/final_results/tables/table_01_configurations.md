# Table 1: Seven Evaluated Database Execution Configurations

Source: Document 09 v1.1 §4.2 and frozen src/execution_plans.py.

| Config ID | Strategy / Policy | Client Batching | Consolidation | Reordering | Role & Attribution |
| --- | --- | --- | --- | --- | --- |
| B1 | Sequential native modifiers ($unset/$rename) or 1-stage pipelines (ADD/CAST) | Per SCO (n calls) | None | None | Reference sequential baseline |
| B2 | Contiguous same-collection bulk_write(..., ordered=True) over B1 entries | Contiguous runs | None | None | Adapted Python/PyMongo Orion-style baseline (not JVM Orion) |
| C1 | Original-order pipeline fusion per contiguous same-collection run | Contiguous runs | None | None | Pure pipeline fusion without collection grouping |
| C2 | Stable first_seen collection grouping + original-order per-collection pipeline | 1 per collection (K) | None | Collection grouping only | Isolates cross-collection RPC coalescing; pre-write fallback target |
| C3 | C2 + shared consolidate_pipeline_stages on adjacent compatible stages | 1 per collection (K) | Adjacent only | Collection grouping only | Adjacent-stage baseline without intra-collection reordering |
| C4 | Rolling-barrier greedy dependency-preserving scheduler + shared consolidation | 1 per collection (K) | Greedy barrier | Graph-free intra-coll | Tests simple dependency-aware heuristic (0 DAG edges) |
| P1 | Priority scheduler (coll -> stage family -> orig_idx) + shared consolidation | 1 per collection (K) | Priority DAG / prefix | Full partial-order priority | Executed once via prefix_ready; paired explicit_dag measured offline |

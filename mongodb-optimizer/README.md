# MongoDB optimizer

[Setup and demo output](../README.md) · [Experiment results](analysis/final_results/final_analysis_report.md) · [Algorithm specification](../research/Document%2010%20%E2%80%94%20Algorithm%20Specification.md)

The optimizer takes an ordered list of schema changes and a logical schema. It validates each change, identifies operations that must stay in order and builds MongoDB updates. The demo checks the final documents, BSON types and schema against expected values.

## Execution strategies

| ID | How the strategy runs a migration |
| --- | --- |
| B1 | Execute each operation in sequence. This is the reference result. |
| B2 | Batch consecutive operations on the same collection with ordered PyMongo bulk writes. |
| C1 | Fuse each consecutive group on the same collection into one update pipeline. |
| C2 | Group operations by collection, preserve their order within each collection and issue one pipeline per collection. |
| C3 | Start with C2 and combine adjacent compatible pipeline stages. |
| C4 | Use a greedy scheduler to reorder independent changes before combining stages. |
| P1 | Prioritize collection locality, compatible stage families and original order among eligible changes. |

P1 has two implementations. `explicit_dag` builds a dependency graph. `prefix_ready` computes which operations are eligible without materializing that graph. The benchmark compares their plans and executes the agreed plan once.

## From input to verification

- [Operations](src/operations.py) and [schema validation](src/schema.py) define the supported changes.
- [Dependency analysis](src/dependency.py), [scheduling](src/scheduler.py) and [stage consolidation](src/stage_consolidation.py) determine which changes can run together.
- [Execution plans](src/execution_plans.py) translate the strategy into database calls. A rejected reordered schema can fall back to C2 before the first write.
- [BSON equivalence](src/bson_equivalence.py) checks the migrated documents and schema. [Tests](tests/) cover planning, execution and failure handling.
- The [workload generator](benchmarks/workload_generator.py), [runner](benchmarks/runner.py) and [telemetry](benchmarks/telemetry.py) support repeatable comparisons.

## Scope and limitations

This research prototype supports adding, deleting, renaming and converting top-level attributes in non-empty collections. It excludes nested paths, wildcards and edits to `_id`. A migration can make several writes. If a later write fails, earlier changes can remain in the database. Use a disposable development database.

The project draws on the Orion schema evolution engine. B2 adapts Orion-style ordered batching to PyMongo. The Python implementation runs independently of the Java and Xtend projects.

## Evidence

The [pilot results](results/phase_4_1_pilots/) record how the workloads were calibrated. The [formal results](results/phase_4_3_formal/) contain the measured runs. See the [analysis guide](analysis/final_results/README.md) to reproduce the tables and figures offline.

For each benchmark run, `summary_report.json` gives the verdict, `raw_observations.csv` contains timing and correctness measurements, and `p1_planner_observations.csv` compares the two P1 implementations. The `datasets/` folder stores BSON input data and workload manifests.

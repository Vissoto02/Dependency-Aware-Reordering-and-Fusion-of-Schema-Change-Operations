# Dependency-Aware Reordering and Fusion of Schema Change Operations in MongoDB

How many database calls does a schema migration need? This Python prototype compares seven ways to add, delete, rename and convert fields in MongoDB. It groups compatible updates into pipelines and checks that the final documents, BSON types and logical schemas match the expected results.

[Run the demo](#run-the-demo) · [See the output](#demo-output) · [Read the findings](mongodb-optimizer/analysis/final_results/final_analysis_report.md)

## Run the demo

Install **Git**, **Python 3.13** and **MongoDB Community Server 8.0**. The demo was tested with Python 3.13.2 and MongoDB 8.0.38. It runs in a terminal and creates its own sample data.

Start a local development instance of MongoDB. The demo expects an unauthenticated server listening only on `127.0.0.1:27017`. The demo writes to temporary collections in `sco_research_dev` and drops them when it finishes.

Open a terminal in the folder where you want to download the project. If you already have the repository, open its root folder and skip the first two commands.

```sh
git clone https://github.com/Vissoto02/Dependency-Aware-Reordering-and-Fusion-of-Schema-Change-Operations.git dbms-demo
cd dbms-demo
cd mongodb-optimizer
```

Choose the commands for your operating system.

**Windows PowerShell**

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts/demo_unified_orchestration_fallback.py
```

**macOS or Linux**

```sh
python3.13 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python scripts/demo_unified_orchestration_fallback.py
```

To run the demo again, repeat only the last command. If you see `ServerSelectionTimeoutError`, check that MongoDB Server is running on the address above. On Windows, open **Services** and start **MongoDB Server (MongoDB)** if it is stopped.

## Demo output

![Terminal showing 11 calls for B1, 2 calls for each P1 implementation, successful fallback checks and cleanup of 24 temporary collections](docs/demo-output.png)

The [demo](mongodb-optimizer/scripts/demo_unified_orchestration_fallback.py) runs 11 changes on three users and two orders. Read the **Calls** column to compare strategies. B1 makes one call per change. C2 groups the changes into two calls, one per collection. Both P1 implementations keep those two calls and reduce the pipeline stage count from 13 to 9. The two P1 rows represent the same strategy implemented in different ways.

The last two sections deliberately trigger errors. They verify that the optimizer can switch to C2 before writing and that it stops after a partial write without retrying. A successful run ends with these lines.

```text
Verification: ALL PHASE 3.2C UNIFIED & FALLBACK CHECKS PASSED.
Cleanup: dropped 24 temporary collections.
```

## Tests and benchmarks

From `mongodb-optimizer`, keep MongoDB running and use the same Python environment. On macOS or Linux, replace `.\.venv\Scripts\python.exe` with `.venv/bin/python`.

```powershell
# Run the unit and database integration tests
.\.venv\Scripts\python.exe -m pytest -q

# Run a small benchmark across all seven strategies
.\.venv\Scripts\python.exe scripts/run_benchmarks.py --warmups 0 --repetitions 1
```

The test suite should report **209 passed**. The benchmark writes a new folder under `results/phase_3_4b_runs/`. Open `summary_report.json` for the verdict and `raw_observations.csv` for timings and call counts.

## Research results

The formal experiment covered **41 workloads and 2,009 measured database runs**. All measured runs passed the correctness checks. Grouping changes by collection improved execution time in 11 of 13 tested conditions. Further reordering often reduced pipeline stages, but it did not produce a practical latency improvement under the study's thresholds.

| Resource | What it contains |
| --- | --- |
| [Optimizer guide](mongodb-optimizer/README.md) | Strategies, implementation and limitations |
| [Experimental design](research/Document%2009%20%E2%80%94%20Experimental%20Design.mdown) | Workloads, controls and comparison criteria |
| [Formal results](mongodb-optimizer/results/phase_4_3_formal/) | Archived datasets, observations and run metadata |
| [Analysis and figures](mongodb-optimizer/analysis/final_results/) | Findings, tables, plots and offline reproduction steps |
| [Independent verification](research/verification/REPORT.md) | Correctness checks and reporting corrections |

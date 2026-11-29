# Assignment 2 — Sales Data Processing and Business Intelligence Using Spark DataFrames

A local PySpark application demonstrating CSV ingestion, validation, DataFrame analytics, RDD comparison, lazy evaluation and Spark query optimization. The synthetic dataset contains 42 transactions with 6 deliberately invalid rows, all excluded from business analytics. No external dataset URL exists. All monetary values are INR; best-selling means total units sold, with alphabetical tie-breaking. Profit cannot be calculated without cost data; revenue is used for sales analysis.

## Run on Windows (PowerShell)

Use Python 3.10 or 3.11 and Java JDK 17 or 21. Check `python --version` and `java -version`; configure JAVA_HOME to the JDK installation if needed. From this repository root:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe src\sales_analysis.py --ui
```

The `--ui` switch keeps Spark running after the results; press Enter after capturing evidence. Without `--ui`, the program exits automatically. The default master is `local[2]`, so the demo runs two local worker threads, not a multi-machine cluster. `--master` accepts another Spark master if configured. Use `--data` to supply another CSV with the same schema.

## Tasks covered

| Requirement | Implementation |
|---|---|
| 1. CSV | `data/sales.csv`, seven required attributes |
| 2. DataFrame | `spark.read.csv` with header and raw strings |
| 3. Analytics | Schema, missing/invalid rows, total sales, category revenue, top five products, location revenue, transactions strictly above INR 10,000 |
| 4. Grouping/aggregation/sorting/filtering | `groupBy`, `agg`, `orderBy`, `filter` |
| 5. RDD vs DataFrame | Same category revenue computed twice, results asserted equal, illustrative timings and lineage |
| 6. Execution plan and DAG | `explain(extended=True)`, Spark Jobs, Stages and SQL UI |
| 7. Lazy evaluation | Job group tracked before/after constructing transformations and after `collect()` |

## Data validation and business logic

Raw fields are trimmed. Empty identifiers, product names, categories or locations, nonpositive or unparseable quantity/price, and invalid dates are flagged. The supplied CSV has unique IDs; duplicate detection is not part of this assignment. The typed clean schema uses integer quantity, decimal price and date. Total sales = quantity sold × unit price. Decimal aggregation avoids binary floating-point rounding in monetary totals. Invalid records are displayed before exclusion. DataFrame and RDD use the same clean rows and total-sales values.

## Spark architecture and optimization

The driver creates the SparkSession, builds a logical plan and schedules jobs after actions. In cluster deployments the cluster manager allocates resources, executors process partition-level tasks, and shuffle exchanges redistribute records for aggregation. In this local run the driver and local execution share one machine. Narrow transformations can be pipelined; shuffle dependencies can create stage boundaries. DataFrames expose typed columns to Catalyst, which analyzes and optimizes logical plans (e.g., column pruning and filter pushdown when supported); physical planning chooses operators such as partial/final aggregation and exchanges. Adaptive Query Execution may adjust the physical plan using runtime statistics. The actual plan is printed; not every optimization necessarily applies to this CSV workload.

## RDD versus DataFrame

| Aspect | RDD | DataFrame |
|---|---|---|
| Representation | Distributed collection of objects | Distributed rows with named, typed columns |
| API | map, filter, reduceByKey | select, filter, groupBy, agg |
| Optimization | User-defined transformations; no Catalyst optimization of arbitrary Python lambdas | Catalyst logical/physical planning and optimized SQL execution |
| Serialization | Python objects for Python RDD operations | Spark SQL internal row representation; built-in expressions execute in the engine |
| Evaluation | Lazy transformations; actions trigger computation | Lazy query construction; actions trigger computation |
| Best fit | Low-level control, arbitrary object processing | Structured data analytics |

The comparison computes identical category revenues, with an equality assertion. Timings from a single run on 36 valid rows are illustrative only, not a controlled benchmark. The RDD path includes conversion from the DataFrame. Neither path is explicitly cached.

## Capture actual screenshots (required deliverables)

1. Run the script with `--ui`; it prints the actual Spark UI URL (usually http://localhost:4040).
2. Open the printed URL while the terminal is waiting. Under Jobs, choose a completed job and expand DAG Visualization. Save a screenshot to `screenshots/jobs-dag.png`.
3. Open Stages, select a stage, and capture its details as `screenshots/stages.png`.
4. Open SQL / DataFrame, choose a completed query (for example a category revenue aggregation) and capture its execution plan/DAG as `screenshots/sql-plan.png`.
5. Capture the terminal output showing data checks, revenue, top products, lazy job IDs and RDD comparison. Save screenshots to `screenshots/` and commit them to GitHub. Press Enter to exit the application.

`EXPECTED_OUTPUT.md` contains independently calculated reference results, not actual Spark output. No screenshots or performance measurements are fabricated. The Python source has been syntax-checked; Spark runtime execution must be verified on a machine with PySpark installed.

## References

- https://spark.apache.org/docs/4.0.1/api/python/getting_started/quickstart_df.html
- https://dlcdn.apache.org/spark/docs/4.0.1/api/python/getting_started/install.html
- https://spark.apache.org/docs/4.0.1/rdd-programming-guide.html
- https://spark.apache.org/docs/4.0.1/web-ui.html

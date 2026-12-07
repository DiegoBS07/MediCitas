# Performance report: measured optimization (E2-12)

> Measurements from 2026-12-06 with the stack's default profile (8 GB of RAM).
>
> Raw results: [`metrics/results/olap-partition-pruning.json`](../../metrics/results/olap-partition-pruning.json) (official run, the one of the documented command) and [`metrics/results/olap-partition-pruning-run1.json`](../../metrics/results/olap-partition-pruning-run1.json) (previous run with the same command, used to compare the reproduction). Code: [`analytics-plane/benchmarks/`](../../analytics-plane/benchmarks/).

## 1. Summary

The experiment measures **partition pruning** in an indicator query by period over the `fact_appointment` fact, partitioned by `scheduled_month`. It is compared against an **unpartitioned** copy with the same data and the same number of files. Both variants return exactly the same result: the SHA-256 checksum is identical in every run of the three measured variants.

| Measure (median of 5 warm runs) | Initial | Optimized | Improvement |
|---|---:|---:|---:|
| Input bytes (Spark metric) | 6,051,792 B | 404,944 B | **14.9×** less |
| Records read | 475,130 | 40,724 | **11.7×** fewer |
| Files read | 15 | 1 | 15× fewer |
| Executor CPU time | 232 ms | 73 ms | **3.2×** |
| Execution phase (`collect`) | 0.223 s | 0.171 s | 1.30× |
| Total query time | 0.276 s | 0.266 s | 1.04× |

Pruning removes 93 % of the read work and two thirds of the executor work. That result repeats in both runs of the experiment. With this volume, however, the total time of a query (≈0.27 s) is dominated by fixed costs that do not depend on the data: analysis, planning, task scheduling and collecting the result. That is why the end-to-end gain is small (1.04× in one run and 1.18× in the other) and stays within the dispersion of the measurements. The conclusion rests on the plan and on the Spark metrics, not only on the clock, as the statement requires.

## 2. Bottleneck and choice

The main use of the warehouse is queries filtered by a period: the dashboard and indicators a–d. Without partitioning, Spark has to open every file of the fact and read all its rows to keep one month. The plan of the initial variant shows it:

- `Location: InMemoryFileIndex […/fact_appointment_unpartitioned]`, without `PartitionFilters`.
- `PushedFilters: [IsNotNull(scheduled_month), GreaterThanOrEqual(scheduled_month,2025-07), LessThanOrEqual(scheduled_month,2025-07)]`: the filter does reach the Parquet reader, but it does not avoid reading anything (section 6).
- Spark metrics: 15 files and 475,130 records read (every fact) to return 40,724.

Other options were discarded: broadcast vs sort-merge, because Spark already broadcasts the dimensions automatically; file compaction, because the pipeline rewrites whole partitions; and `cache()`, because the measurement would be dominated by the cache.

## 3. Variants and query

The query is [`analytics-plane/benchmarks/sql/indicators_by_clinic.sql`](../../analytics-plane/benchmarks/sql/indicators_by_clinic.sql): per clinic, appointments, booked, attended, no-shows, cancelled and rescheduled, no-show rate, cancellation rate and average lead time in hours. They are the same formulas as the versioned queries of `sql/indicators/`. The period is one month, July 2025 (the middle month of the data). Only the table and the predicate change:

| Variant | Table | Predicate | Role |
|---|---|---|---|
| **Initial** | `medicitas_dw_perf.bench_fact_appointment_unpartitioned` (unpartitioned copy) | `scheduled_month BETWEEN '2025-07' AND '2025-07'` | Baseline |
| **Optimized** | `medicitas_dw_perf.fact_appointment` (partitioned by `scheduled_month`) | `scheduled_month BETWEEN '2025-07' AND '2025-07'` | Measured improvement |
| **Diagnostic** | `medicitas_dw_perf.fact_appointment` (partitioned) | `scheduled_date_key BETWEEN 20250701 AND 20250731` | Control: the same table filtered by a column that is not the partition |

The diagnostic variant is not a third optimization proposal. It separates the two mechanisms that could explain the improvement: partition pruning in the plan and Parquet *row group* skipping by statistics. It also resembles what the indicator queries did before the change of section 9 and what Superset's period filter does today.

**Building the initial copy** ([`copy_table.py`](../../analytics-plane/benchmarks/copy_table.py)). The published fact is read, split into as many files as the fact has (`repartition(15)`) and registered as an external Parquet table in `lake/perf/benchmarks/`. Before measuring, the script checks that both tables have the same rows, with the count and the sum of `xxhash64` of each row: 475,130 rows and the same fingerprint `2543131240556475508334` in both.

## 4. Data and volume

| Parameter | Value |
|---|---|
| Generator | `medicitas_analytics.generators.performance` (PySpark) |
| Seed | `20261206` |
| Generated appointments | 500,000 (10 clinics, 12 months from 2025-01-01, 4 batches) |
| Raw records | 592,567 (intermediate versions, exact duplicates and SCD2 changes included), generated in 14 s |
| Load | Normal pipeline: one run of the DAG `{"mode": "fixture", "env": "perf"}` (`benchmark_perf_load_20261206T185902`) in 2 min 16 s, with validation, staging, dimensions, facts and publication |
| Facts | 475,130 (the `held` and `released` appointments, 5 %, are out of scope and are not facts) |
| Partitions | 15 months: 2025-01 to 2026-03. The appointments are created over 12 months, but the lead time of up to 60 days and the reschedules push the care dates up to March 2026 |
| Partitioned table | 15 files, 34,972,394 B (≈33.4 MiB) |
| Unpartitioned copy | 15 files, 41,013,831 B (≈39.1 MiB) |
| Rows of the queried month | 40,724 (8.6 % of the fact) |

**Justification of the size.** 500,000 appointments is the default volume of the performance generator for the 8 GB RAM profile. That is the stack's default profile and the one it was measured with: the full load goes through the real pipeline without getting close to the memory limits. The volume is enough for each monthly partition to have tens of thousands of rows and for the full scan to show in the metrics. In the 16 GB profile the generator supports 1–2 million (section 10).

**Why the copy takes 17 % more space.** In the partitioned table each file holds a single month, so its columns compress better, and `scheduled_month` is not written in the files because it is in the path. In the copy, each file mixes every month and stores `scheduled_month` as a column. That difference is part of the effect of partitioning; the initial variant was not made worse on purpose.

## 5. Conditions and procedure

### 5.1 Hardware and software (recorded in the JSON)

| Item | Value |
|---|---|
| CPU | Intel Core Ultra 9 285H; 16 logical CPUs visible to the WSL2 VM |
| Memory visible to the WSL2 VM | 16,096,920 kB (≈15.4 GiB). The measurement container has no cgroup limit |
| System | Windows 11 Home, Docker 29.10.1 with WSL2 (kernel `6.18.33.2-microsoft-standard-WSL2`) |
| Software | Python 3.11.16, Spark 3.5.10, Hive Metastore 3.1.3 |
| Spark | `local[2]`, 1 GB driver (8 GB profile), `shuffle.partitions=8`, AQE on, `files.maxPartitionBytes=128 MB`, `hive.convertMetastoreParquet=true`, `hive.metastorePartitionPruning=true`, `parquet.filterPushdown=true`, dynamic partition pruning on, `autoBroadcastJoinThreshold=10 MB` |
| Stack state | Every OLTP and OLAP service up and idle. The `medicitas_olap_pipeline` DAG was paused and had no running tasks; the script checks this through the Airflow API before measuring and refuses to measure otherwise |

### 5.2 Procedure ([`worker.py`](../../analytics-plane/benchmarks/worker.py), [`partition_pruning.py`](../../analytics-plane/benchmarks/partition_pruning.py))

1. **Constant data.** The first execution generates and loads the data set and writes a marker with the profile (`lake/perf/benchmarks/dataset.json`). The following ones reuse it, so every run reads the same files. If another profile is requested on an already loaded space, the script refuses instead of mixing data.
2. **Initial copy** rebuilt on every execution and checked by fingerprint (section 3).
3. **A single measurement process (one JVM).** First, a **warm-up** session runs an unrelated query (`dim_date`), reported separately. Then each run uses a **new** `SparkSession` and `SparkContext`: no cached data, file listings or metastore client are carried over from the previous run.
4. **Order.** One **cold** run per variant (the first of each, reported separately) and 5 **warm** rounds whose order rotates in each round: `initial→optimized→diagnostic`, `optimized→diagnostic→initial`, … So no variant is always first or last.
5. **Times per phase** with `time.perf_counter`: analysis (`spark.sql`: parsing and the metastore query), planning (`executedPlan`: optimization, partition pruning and file listing) and execution (`collect`: scan, aggregation and delivery of the result).
6. **Spark metrics** from the monitoring REST API (`/api/v1/applications/{id}/stages` and `/sql?details=true`): input bytes and records, tasks, executor CPU time, files and partitions read, and scan time. The Spark UI only listens inside the container and does not publish any port.
7. **Plan** with `EXPLAIN FORMATTED`, captured **after** the measured query so that it does not warm it up.
8. **Equivalence.** For each run, the SHA-256 of the sorted rows is computed, with decimals rounded to 6 digits. If any variant differs, the script ends with code 1 and the comparison is not valid (E2-12).

### 5.3 Reproducible command

```powershell
docker compose run --rm analytics-tests python -m benchmarks.partition_pruning --seed 20261206 --appointments 500000
```

Options: `--clinics`, `--months`, `--batches`, `--start` (generator profile), `--runs` (warm runs per variant, ≥3; 5 by default), `--period-from`/`--period-to` (months `YYYY-MM`; by default, the middle month), `--output` and `--prepare-only` (only generates and loads the data set). With an empty `perf` space, the first execution takes about 3 more minutes because of the load. The acceptance test [`test_ca8_partition_pruning_experiment.py`](../../analytics-plane/tests/acceptance/test_ca8_partition_pruning_experiment.py) runs the same command with `--runs 3` and checks the equivalence, the number of runs and the plan evidence (CA8).

## 6. Results (official run, 2026-12-06 19:22 UTC)

JVM warm-up: **2.955 s** for the first query of the process, about 11 times what a measured query takes.

### 6.1 Total query time (s)

| Variant | Cold | Warm median | Mean | Std. dev. | CV | Min–max |
|---|---:|---:|---:|---:|---:|---:|
| Initial | 0.838 | **0.276** | 0.296 | 0.057 | 19.4 % | 0.247–0.395 |
| Optimized | 0.433 | **0.266** | 0.269 | 0.029 | 10.6 % | 0.227–0.302 |
| Diagnostic | 0.364 | **0.259** | 0.256 | 0.017 | 6.5 % | 0.239–0.279 |

### 6.2 Phases (warm median, s) and Spark work (warm median)

| Variant | Analysis | Planning | Execution | Executor CPU | Scan |
|---|---:|---:|---:|---:|---:|
| Initial | 0.044 | 0.010 | 0.223 | 232 ms (203–308) | 52 ms |
| Optimized | 0.051 | 0.036 | 0.171 | 73 ms (65–94) | 3 ms |
| Diagnostic | 0.039 | 0.009 | 0.209 | 128 ms (106–141) | 26 ms |

### 6.3 Volume read (identical in every run)

| Variant | Files | Partitions | Size of the opened files | Input bytes | Input records | Tasks |
|---|---:|---:|---:|---:|---:|---:|
| Initial | 15 | — | 41.0 MB | 6,051,792 | 475,130 | 5 |
| Optimized | 1 | 1 | 3.0 MB | 404,944 | 40,724 | 4 |
| Diagnostic | 15 | 15 | 35.0 MB | 766,712 | 40,724 | 5 |

### 6.4 Initial/optimized ratios

| Measure | Ratio |
|---|---:|
| Input bytes | 14.94× |
| Executor CPU (warm median) | 3.18× |
| Execution phase (warm median) | 1.30× |
| Total time (warm median) | 1.04× |
| Total time (cold run) | 1.93×, not comparable: see section 8.2 |

### 6.5 Equivalence

The 18 runs (3 variants × 6) produce the checksum `33ceec6ae69a7169d0d643404493681a48501f4d5b639a8f8a38ab98e6810f7d`: 10 rows, one per clinic, with between 3,949 and 4,135 appointments, adding up to the 40,724 of the month. The full result is in `equivalence.result` of the JSON.

## 7. Interpretation

### 7.1 The plan

| Variant | `Location` | `PartitionFilters` | `PushedFilters` |
|---|---|---|---|
| Initial | `InMemoryFileIndex […/fact_appointment_unpartitioned]` | — | range on `scheduled_month` |
| Optimized | `InMemoryFileIndex […/fact_appointment/scheduled_month=2025-07/pub=pub-20261206T190003Z-3681d117]` | `isnotnull(scheduled_month), scheduled_month >= 2025-07, scheduled_month <= 2025-07` | — |
| Diagnostic | `CatalogFileIndex […/fact_appointment]` | — | range on `scheduled_date_key` |

- **Optimized.** The filter on the partition column is resolved **at planning time**. Spark asks the metastore only for the partitions that satisfy the predicate (`metastorePartitionPruning`) and lists a single folder: July's current publication, with the location set by the publication protocol. The scan does not see the other 14 months. That is why planning costs about 26 ms more than in the initial variant (partition query and listing of its folder), but execution reads 1 file instead of 15.
- **Initial.** The filter reaches the Parquet reader (`PushedFilters`), but each *row group* of the copy contains every month, because `repartition` spreads the rows without grouping them. The min/max statistics of every *row group* cover 2025-01 to 2026-03 and none can be skipped: all 475,130 rows are read and filtered in memory.
- **Diagnostic.** Without a predicate on the partition there is no pruning: the 15 files are listed and opened. However, since each file holds a single month, the `scheduled_date_key` ranges of its *row groups* do not overlap and the Parquet reader skips those of the other 14 months: it reads 40,724 records, the same as the optimized variant. It still pays for opening and reading the footer of 15 files and for scheduling more tasks, which is why its executor CPU (128 ms) sits between that of the initial (232 ms) and the optimized (73 ms) variants.

The diagnostic variant shows that the improvement has two parts. Grouping the rows by month in separate files makes statistics-based skipping effective, even if the query does not filter by the partition. The predicate on the partition column additionally removes the opening of files that are not needed, and it is the only mechanism that does not depend on how the rows are ordered inside each file.

### 7.2 Why the total time barely changes

In the initial variant the execution phase lasts ≈0.22 s, but the scan is only 52 ms of CPU. The rest is fixed cost: creating the *job* and its stages, the exchange (*shuffle*) of the aggregation with AQE, the final stage and delivering 10 rows to the driver. On top of that come ≈50 ms of analysis and planning. Pruning removes almost all the scan (from 52 to 3 ms) and most of the executor CPU (159 ms less). With two cores (`local[2]`) that is about 50–80 ms of wall-clock time, from which the ≈26 ms of extra planning must be subtracted. What remains (≈0.01–0.05 s) is of the order of the standard deviation of the runs.

This proportion depends on the volume. The cost of scanning grows with the data and the fixed cost does not, so with more months or more appointments per month the end-to-end gain should grow. The input bytes and the executor CPU, on the other hand, already show the effect at this size. It is a reasoned expectation that was not measured (section 10).

## 8. Caches, warm-up and dispersion

### 8.1 JVM warm-up

The first query of a new process takes 2.96–3.41 s: loading Spark and Hive classes, starting the metastore client and JIT. That is more than ten times a measured query. The design measures everything inside an already warmed JVM and reports the warm-up separately.

This was learned in a first version of the script, which is not kept: it launched one process per run and each time included the JVM startup. The initial/optimized ratio came out at 0.97×, that is, noise from the startup, not from the query.

### 8.2 Cold vs warm runs

With a new session, the cold run additionally pays for the generated code and the Parquet reader paths that the warm-up query (`dim_date`, another data shape) did not exercise. It shows in the executor CPU of the first run: 599 ms in the cold initial run vs a 232 ms warm median.

The cold runs always execute in the same order (initial, optimized, diagnostic), so the cold initial run absorbs that first-time cost. That is why the cold ratio (1.77–1.93×) **is not a controlled comparison**. The proof is that the cold diagnostic run (0.36–0.45 s) is faster than the cold optimized run (0.43–0.51 s) even though it does more work. The conclusions are drawn from the warm runs, whose order rotates, and from the volume metrics, which do not depend on the order.

### 8.3 Spark caches

Each run creates a new `SparkSession` and `SparkContext`. There is no `cache()`/`persist()`, no cache of file listings or partition metadata from one run to the next, and no reused broadcast. What does stay active across runs is the Hive Metastore service (its process and its connections to PostgreSQL), and it affects the three variants equally in the analysis and planning phases.

### 8.4 Operating system page cache

The 30 files (≈76 MB across both tables) fit in the page cache of the WSL2 VM. After the first read they are served from memory, so the experiment mostly measures CPU (decompression, decoding and filtering) rather than disk I/O. Flushing that cache (`/proc/sys/vm/drop_caches`) requires privileges over the VM that the container does not have, and it was not done. So that every variant shares that condition, the cold runs execute after building the copy (which reads the whole partitioned table and writes the whole copy) and the warm rounds alternate the order. With a cold disk, reading 15 times fewer bytes should save much more time than seen here.

### 8.5 Dispersion

The coefficient of variation of the warm runs ranges from 6.5 % to 19.4 % (from 8.1 % to 12.0 % in the previous run). In the official run, the highest value of the initial variant (0.395 s) is its first warm run, which was the first of its round right after the cold runs. Without that value its deviation drops from 0.057 to 0.017 s. That is why the **median** is reported, which resists that kind of value, together with the mean, the deviation and the range. The ranges of the initial and optimized variants overlap in the official run and barely touch in the previous one. The difference in total time is not robust at this volume; those in bytes, records and executor CPU are.

### 8.6 Reproduction

| Measure | Previous run (19:18 UTC) | Official run (19:22 UTC) |
|---|---:|---:|
| Checksum (the 3 variants) | `33ceec6a…` | `33ceec6a…` |
| Input bytes and records, files | identical | identical |
| JVM warm-up | 3.407 s | 2.955 s |
| Warm median initial / optimized / diagnostic | 0.339 / 0.286 / 0.314 s | 0.276 / 0.266 / 0.259 s |
| Executor CPU initial / optimized / diagnostic | 271 / 84 / 148 ms | 232 / 73 / 128 ms |
| Executor CPU ratio | 3.23× | 3.18× |
| Execution phase ratio | 1.34× | 1.30× |
| Total time ratio | 1.18× | 1.04× |

Both runs use the same command and the same data. The measures of Spark work reproduce: the volume is identical and the CPU ratio differs by 1.5 %. The wall-clock time varies from one execution to another in every variant equally. The CA8 test did a third execution with `--runs 3` and also obtained equivalent results ([evidence](evidence/junit/pytest-all.xml)).

## 9. Applied finding: pruning in the indicator queries

**Finding.** The versioned queries of [`analytics-plane/sql/indicators/`](../../analytics-plane/sql/indicators/) filtered only with `scheduled_date BETWEEN :period_from AND :period_to` over `v_appointment_analytics`. `scheduled_date` comes from the join with `dim_date`, not from the partition column. The fact's scan node in the view's `EXPLAIN FORMATTED` (`perf` space, July 2025) shows it:

```text
-- Date filter only
SELECT count(*) FROM medicitas_dw_perf.v_appointment_analytics
WHERE scheduled_date BETWEEN DATE'2025-07-01' AND DATE'2025-07-31'

(1) Scan parquet spark_catalog.medicitas_dw_perf.fact_appointment
Location: CatalogFileIndex [file:/opt/medicitas/lake/perf/warehouse/fact_appointment]
PartitionFilters: [Subquery subquery#15, [id=#131]]

-- The same filter plus the redundant predicate on the partition column
SELECT count(*) FROM medicitas_dw_perf.v_appointment_analytics
WHERE scheduled_date BETWEEN DATE'2025-07-01' AND DATE'2025-07-31'
  AND scheduled_month BETWEEN '2025-07' AND '2025-07'

(1) Scan parquet spark_catalog.medicitas_dw_perf.fact_appointment
Location: InMemoryFileIndex [file:/opt/medicitas/lake/perf/warehouse/fact_appointment/scheduled_month=2025-07/pub=pub-20261206T190003Z-3681d117]
PartitionFilters: [isnotnull(scheduled_month#91), (scheduled_month#91 >= 2025-07), (scheduled_month#91 <= 2025-07), Subquery subquery#177, [id=#330]]
```

With the date alone, `PartitionFilters` contains only the subquery of the publication gate (`sql/ddl/30_views.sql`) and the index is that of the whole table: **all 15 partitions were read**. With the predicate on `scheduled_month`, the scan goes down to the month's folder, as in the optimized variant.

**Applied change.** The four queries add:

```sql
AND scheduled_month BETWEEN date_format(:period_from, 'yyyy-MM') AND date_format(:period_to, 'yyyy-MM')
```

The predicate does not change the result. `scheduled_month` and `scheduled_date` derive from the same instant in the clinic's local time (`local_month` and `local_date_key` in `normalization.py`), so every day of the range falls in one of those months. Spark resolves `date_format` of a literal during optimization, and the filter reaches the fact's scan as `PartitionFilters`. Two tests check it:
- `test_indicator_queries_read_only_the_partitions_of_the_period` (CA6, E2-12) explains the four queries on the Thrift Server: the fact's scan has `PartitionFilters` on `scheduled_month` and never lists the whole table;
- `test_every_indicator_also_filters_the_partition_column` (unit) checks the rendered SQL.

The values of CA3, CA5, CA6 and of the dashboard tests do not change. The diagnostic variant gives an estimate of the effect: with the date predicate and no pruning, the executor CPU is 75 % higher than with pruning (128 vs 73 ms). Over the full view, which also joins dimensions, the difference was not measured.

**Superset does not change.** The dashboard's native filter "Periodo de atención programada" (period of scheduled care) filters by `scheduled_date` (`main_dttm_col`). Adding the month predicate to it automatically requires Jinja templates in a virtual dataset, and the Superset configuration keeps them disabled (`ENABLE_TEMPLATE_PROCESSING: False` in `analytics-plane/docker/conf/superset_config.py`) so that a clinic account cannot inject SQL. Keeping that guarantee was preferred: the dashboard's charts still read every partition (section 10).

## 10. Limitations

- **Small volume compared with the fixed costs.** With 475,130 facts (≈35 MB) the query takes ≈0.27 s and the fixed cost dominates the total time. The improvement is demonstrated in the plan and in the Spark metrics, not on the clock.
- **8 GB profile vs 16 GB.** Only the default profile was measured (`local[2]`, 1 GB driver) on a machine with ≈15.4 GiB visible. The 16 GB profile (`local[4]`, 2 GB driver) and the volumes of 1–2 million appointments that the generator supports were not measured. With more cores the full scan is spread better, and with more data it grows. No claim is made about which of the two effects dominates.
- **The OS page cache is not flushed** (section 8.4): CPU is measured, not disk I/O.
- **Cold runs in a fixed order** (section 8.2): the cold comparison is not controlled and is not used to conclude.
- **Full stack idle during the measurement.** The other containers (OLTP, Superset, Airflow) were still running although idle, with the DAG paused. Their background processes explain part of the dispersion.
- **A single query and a single period.** A one-month period is the most favorable case for pruning (1 of 15 partitions). For a whole year the advantage shrinks proportionally; it can be measured with `--period-from`/`--period-to`.
- **Transformation and query are measured, not extraction**: the data set is generated directly as raw batches.
- **The Superset dashboard does not prune partitions** (section 9): its period filter is by date, and the Jinja templates needed to add the month predicate are disabled. With the volume of `main` (thousands of appointments) the effect is not noticeable; with volumes like that of `perf`, every chart reads every partition.
- **Direct Spark path, not the Thrift Server's.** It is measured in a dedicated Spark session; Superset additionally goes through the Thrift Server, with its network and its shared session.

## 11. Files

| File | Content |
|---|---|
| `analytics-plane/benchmarks/partition_pruning.py` | Orchestrator and command line: data set, copy, measurement, summary and JSON |
| `analytics-plane/benchmarks/worker.py` | Measurement process: warm-up, new session per run, phases, metrics, plan and checksum |
| `analytics-plane/benchmarks/config.py` | Variants, period, predicates and rotated order of the runs |
| `analytics-plane/benchmarks/dataset.py`, `airflow_api.py` | Generating and loading the data set with the DAG, checking that the DAG is paused |
| `analytics-plane/benchmarks/copy_table.py` | Unpartitioned copy and equality fingerprint |
| `analytics-plane/benchmarks/spark_metrics.py`, `analysis.py`, `environment.py` | Spark REST API, plan reading, checksum, statistics and environment |
| `analytics-plane/benchmarks/sql/indicators_by_clinic.sql` | Measured query |
| `analytics-plane/tests/unit/test_partition_pruning_benchmark.py` | Unit tests of the script (E2-12) |
| `analytics-plane/tests/acceptance/test_ca8_partition_pruning_experiment.py` | Reproduction with the documented command (CA8, E2-12) |
| `metrics/results/olap-partition-pruning.json`, `olap-partition-pruning-run1.json` | Raw results of the two runs |
| `analytics-plane/sql/indicators/*.sql` | Indicator queries with the redundant predicate on `scheduled_month` (section 9) |

# Operations: start, load, test and evaluate

Complete procedure to start the stack from scratch, load the warehouse, operate the DAG, run the tests and the experiment, and review the system as an evaluator. Every command runs from the root of the repository.

## 1. Requirements

| Requirement | Details |
|---|---|
| Docker | Docker Desktop or Docker Engine with Compose v2 (`docker compose version`). Measured with Docker Desktop 29.10.1 and Compose v5.8.1 on WSL2 |
| Memory | An 8 GB machine at least. On Windows, the WSL2 VM needs at least **6 GB** (section 3) |
| Disk | ≈ 15 GB free for images, volumes and the performance data set |
| Node.js | Only for the Stage 1 Vitest suite (`npm ci` and `npm test`); the analytics layer does not need it |
| Free host ports | The Stage 1 ones plus `127.0.0.1:8081` (Airflow) and `127.0.0.1:8088` (Superset), configurable with `AIRFLOW_HOST_PORT` and `SUPERSET_HOST_PORT` |

The commands are shown in Bash. They work the same in PowerShell, except for two details: in Windows PowerShell 5.1 the double quotes inside a JSON are written `\"` ([dag.md](dag.md#7-how-to-trigger-it)), and in Git Bash the commands with absolute container paths (`/evidence`) need `MSYS_NO_PATHCONV=1` in front.

## 2. Versions

| Component | Version | Image or where it is pinned |
|---|---|---|
| Apache Spark (Thrift Server, DDL, jobs) | 3.5.10 (Scala 2.12, Java 17) | `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` |
| Hive Metastore (standalone) | 3.1.3, with the PostgreSQL JDBC driver 42.7.15 | `apache/hive:3.1.3` |
| PostgreSQL (metadata and control) | 18 | `postgres:18` |
| Apache Airflow | 3.3.2 (Python 3.11, `LocalExecutor`, FAB provider 3.9.0) | `apache/airflow:3.3.2-python3.11` |
| Apache Superset | 5.0.0 | `apache/superset:5.0.0` |
| Flyway (control database) | 13.11.1 | `flyway/flyway:13.11.1` |
| `pyspark` / `py4j` | 3.5.10 / 0.10.9.7 | `analytics-plane/etl/pyproject.toml` |
| `psycopg[binary]` | 3.3.9 | same |
| `PyHive` / `thrift` / `thrift-sasl` / `pure-sasl` | 0.7.0 / 0.25.0 / 0.4.3 / 0.6.2 | same, and `analytics-plane/docker/superset/Dockerfile` |
| `psycopg2-binary` (Superset metadata) | 2.9.13 | `analytics-plane/docker/superset/Dockerfile` |
| `requests` | 2.34.2 | `analytics-plane/etl/pyproject.toml` |
| `pytest` | 9.2.0 | same (`test` extra, only in the test image) |

The project's own images (`medicitas/{spark,hive-metastore,airflow,analytics-tests,superset}:local`) are built from `analytics-plane/docker/` by the same `docker compose up --build`.

## 3. Memory profiles

`.env.example` ships with the **8 GB** profile active and the **16 GB** one commented out. To switch profiles, comment out one block and uncomment the other in `.env`, then run `docker compose up -d --wait` again.

| Variable | 8 GB (default) | 16 GB |
|---|---|---|
| `SPARK_DRIVER_MEMORY` / `SPARK_LOCAL_CORES` (pipeline jobs) | 1g / 2 | 2g / 4 |
| `SPARK_THRIFT_DRIVER_MEMORY` | 640m | 1g |
| `HIVE_METASTORE_HEAPSIZE` | 256m | 512m |
| `SUPERSET_WORKERS` / `AIRFLOW_PARALLELISM` | 1 / 2 | 2 / 2 |
| `analytics-postgres` limit | 256m | 384m |
| `hive-metastore` limit | 512m | 768m |
| `spark-thrift-server` limit | 1g | 1536m |
| `airflow-scheduler` limit (includes the Spark driver of each job) | 1792m | 3g |
| `airflow-api-server` / `airflow-dag-processor` limit | 512m / 384m | 768m / 512m |
| `superset` limit | 768m | 1g |

The limits are per-container caps, not consumption: their sum is above the memory actually used, because every JVM has a bounded heap and the services do not reach their cap at the same time.

**Windows (WSL2).** Docker Desktop uses half of the RAM by default. On an 8 GB machine that is 4 GB, less than the stack's peak. Create `%UserProfile%\.wslconfig` with:

```ini
[wsl2]
memory=6GB
```

and restart WSL (`wsl --shutdown`) and Docker Desktop. On a 16 GB machine it is not needed.

### Measured resources

Measured with `docker stats` on 2026-12-06 with the 8 GB profile and the full stack (Stage 1 OLTP + analytics plane). Docker Desktop 29.10.1 on WSL2, 15.4 GiB VM and 16 CPUs. Four situations:

- **A. Freshly started:** after `docker compose down -v` and `up -d --build --wait`, without analytics data (average of 6 samples).
- **B. Initial load:** peak during the initial load of `main` from the seed (2,316 appointments, 86 s), samples every ~2 s.
- **C. After several hours of use:** idle after the full test suite.
- **D. Run with a retry:** peak during the run of the log evidence (section 7): initial load of the `test` space and a three-month reprocessing with an interrupted and recovered publication (≈ 3 min), samples every ~5 s.

| Container | A. Freshly started | B. Peak, initial load | C. After hours of use | D. Peak, run with a retry | Limit (8 GB) |
|---|---|---|---|---|---|
| `airflow-scheduler` (with the job's Spark driver) | 251 MiB | **1,545 MiB** | 370 MiB | **1,511 MiB** | 1,792 MiB |
| `spark-thrift-server` | 324 MiB | 398 MiB | 990 MiB | 993 MiB | 1,024 MiB |
| `airflow-api-server` | 260 MiB | 310 MiB | 339 MiB | 342 MiB | 512 MiB |
| `airflow-dag-processor` | 233 MiB | 350 MiB | 198 MiB | 315 MiB | 384 MiB |
| `hive-metastore` | 280 MiB | 296 MiB | 282 MiB | 285 MiB | 512 MiB |
| `superset` | 176 MiB | 194 MiB | 272 MiB | 274 MiB | 768 MiB |
| `analytics-postgres` | 147 MiB | 158 MiB | 194 MiB | 201 MiB | 256 MiB |
| **Analytics plane** | **1.63 GiB** | **2.98 GiB** | **2.58 GiB** | **3.75 GiB** | |
| OLTP (11 containers; `keycloak` ≈ 650–690 MiB of 768) | 1.22 GiB | 1.24 GiB | 1.37 GiB | 1.42 GiB | |
| **Full stack** | **2.85 GiB** | **4.22 GiB** | **3.96 GiB** | **5.17 GiB** | 6 GB cap |

The peaks of each container do not coincide in time; the sums of B and D are those of the sample with the highest total. In every situation the stack stays below the 6 GB of the VM. The peak comes from the Spark driver of each job, which runs inside `airflow-scheduler`. The Thrift Server gets close to its limit after hours of queries because the JVM keeps the memory it already reserved; in those hours it was never killed for lack of memory.

## 4. Start the stack

```bash
cp .env.example .env               # development passwords, ports and memory profile
docker compose up -d --build --wait
```

The same command starts the Stage 1 OLTP and the analytics plane, and returns when every service is `healthy` and every one-shot finished with 0. The first build of the images takes several minutes. With the images already built and empty volumes, the stack was ready in 156 s. Running it again is idempotent: the migrations, the metastore schema, the DDL, the administrators and the Superset provisioning are reapplied without duplicating anything.

```bash
docker compose ps                  # status of each service
```

The services of the analytics plane, their startup chain and their volumes are in [architecture.md](architecture.md#3-services).

## 5. Operate the pipeline

The `medicitas_olap_pipeline` DAG is created **paused**. While it is paused nothing runs, not even what is triggered manually.

### 5.1 Initial load

```bash
docker compose exec airflow-scheduler airflow dags unpause medicitas_olap_pipeline
docker compose exec airflow-scheduler airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"initial"}'
docker compose exec airflow-scheduler airflow dags list-runs medicitas_olap_pipeline
```

When it is unpaused, Airflow also creates the scheduled run for the current hour (`incremental`). If it runs before the initial load, it fails with code 3 ("no checkpoint yet (run --mode initial)") and without retries: this is the expected behavior. The following runs work normally. The initial load of the seed took 86 s (2,316 appointments).

Once unpaused, the DAG runs an incremental load over `main` every hour. To keep it still:

```bash
docker compose exec airflow-scheduler airflow dags pause medicitas_olap_pipeline
```

### 5.2 Incremental and reprocessing

```bash
docker compose exec airflow-scheduler airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"incremental"}'
docker compose exec airflow-scheduler airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"reprocess","period_from":"2026-11","period_to":"2026-12"}'
```

To see an OLTP change on the dashboard: book, cancel or reschedule an appointment through the API gateway (for example with the Stage 1 `npm run demo -- --pause`), trigger an incremental run and reload the dashboard. The parameters, the modes, the injectable failure (`fault_point`, only in `test` and `perf`) and the exit codes are in [dag.md](dag.md). Reprocessing does not extract: it rebuilds the requested months from the batches already applied.

### 5.3 Execution spaces

`main` is the space Superset sees. `test` is used by the integration and acceptance tests, which empty it and load it again. `perf` holds the performance data set. Each space has its own control schema, its own databases in the catalog and its own folder in the lake, so the tests do not touch the data of `main`. The exceptions are the Superset and CA1 tests, which read `main`, close its gate for an instant or trigger an incremental run.

## 6. Tests, data sets and experiment

The tests run in the `analytics-tests` container (profile `tools`, not started by `up`), with the stack up.

| What | Command |
|---|---|
| Unit tests only (without the stack) | `docker compose run --rm --no-deps analytics-tests pytest tests/unit` |
| Everything except the slow tests | `docker compose run --rm analytics-tests pytest -m "not slow"` |
| Full suite (≈ 35 min), with a JUnit report | `docker compose run --rm -v ./docs/analytics/evidence:/evidence analytics-tests pytest --junitxml=/evidence/junit/pytest-all.xml` |
| One acceptance criterion | `docker compose run --rm analytics-tests pytest -m ca tests/acceptance/test_ca6_indicators.py` |
| The control data set matches its sources | `docker compose run --rm --no-deps analytics-tests python tests/fixtures/control/build_control_batches.py --check` |
| Generate a performance data set | `docker compose run --rm analytics-tests python -m medicitas_analytics.generators.performance --seed 20261206 --appointments 500000 --clinics 10 --months 12 --batches 4` |
| Optimization experiment | `docker compose run --rm analytics-tests python -m benchmarks.partition_pruning --seed 20261206 --appointments 500000` |
| Stage 1 Vitest suite (on the host) | `npm ci` and then `npm test` |

- **Slow tests.** Those marked `slow` trigger real DAG runs through the Airflow REST API. The tests unpause the DAG only while they run and then restore its previous state.
- **Control data set.** The acceptance tests load it on their own into `test` with three `fixture` runs (one per batch). Its expected values are in `analytics-plane/tests/expected/`.
- **Performance data set.** The generator prints the folder of the batches; they are loaded with `{"mode":"fixture","env":"perf","fixture_path":"<folder>"}`. The experiment generates and loads it on its own only if the `perf` space is empty. Procedure and results: [performance-report.md](performance-report.md).
- **CA1 with restarts.** Run the persistence test, restart the services and run it again from new sessions:

  ```bash
  docker compose run --rm analytics-tests pytest tests/acceptance/test_ca1_persistence.py
  docker compose restart hive-metastore spark-thrift-server superset
  docker compose up -d --wait
  docker compose run --rm -v ./docs/analytics/evidence:/evidence analytics-tests pytest tests/acceptance/test_ca1_persistence.py --junitxml=/evidence/junit/pytest-ca1-after-restart.xml
  ```

- **Requirement–test–evidence matrix.** `docs/analytics/testing.md` is regenerated from the JUnit reports with the command in its [section 4](testing.md#4-how-to-regenerate). It fails if a requirement has no passing test.

## 7. Evaluator access

| Tool | Access | Account |
|---|---|---|
| Superset | `http://127.0.0.1:8088` | Administrator `SUPERSET_ADMIN_USERNAME` / `SUPERSET_ADMIN_PASSWORD` (every clinic, "Indicadores de citas" and "Operación del pipeline" dashboards) |
| Superset as a clinic | same | `admin.clinica-san-jose`, `admin.centro-medico-heredia` and `admin.clinica-del-istmo`, with `SUPERSET_CLINIC_USER_PASSWORD`: only the indicators dashboard and only their own clinic |
| Airflow | `http://127.0.0.1:8081` | `AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD`: run history, parameters, logs per task and try, *Trigger* button |
| Spark SQL (beeline) | `docker compose exec spark-thrift-server /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000` | No account: the Thrift Server does not publish a host port and is reachable only from the internal network |
| Control database | `docker compose exec analytics-postgres psql -U analytics_superuser -d analytics_control` | Metadata superuser (`ANALYTICS_POSTGRES_PASSWORD`, asked for when connecting over the network) |

The account values are in `.env` (copied from `.env.example`). The three clinics are those of the Stage 1 seed.

Useful queries in beeline (all SQL uses qualified names):

```sql
SELECT state FROM medicitas_meta.publication_gate;                        -- OPEN outside a publication
SELECT * FROM medicitas_dw.v_load_status;                                 -- last load per clinic
SELECT tenant_id, count(*) FROM medicitas_dw.v_appointment_analytics GROUP BY tenant_id;
SHOW PARTITIONS medicitas_dw.fact_appointment;
```

```sql
-- psql, database analytics_control
SELECT run_id, mode, status, rows_read, rows_valid, rows_rejected, partitions_affected
FROM control.run_metrics ORDER BY started_at DESC LIMIT 5;
SELECT publication_id, mode, status, created_at FROM control.publication ORDER BY created_at DESC LIMIT 5;
```

The views, tables and columns are in [data-dictionary.md](data-dictionary.md); the indicators in SQL, in [indicators.md](indicators.md#2-versioned-queries).

**Evidence of a real run with a failure.** `docs/analytics/evidence/logs/publish-interrupted-recovered.jsonl` holds the logs of every task and try of a `reprocess` run in `test` with `fault_point=publish.after_k_swaps:1`: the first try of `spark_publish` swaps one table and ends with code 1, Airflow retries it after the backoff, and the second try resumes the publication from the journal and completes it. `publish-interrupted-recovered-control.jsonl` holds the `run_metrics`, `publication` and `publication_partition` rows of that run.

## 8. Stop and clean up

```bash
docker compose stop                # stops everything and keeps the data
docker compose down                # removes containers and network; keeps the volumes
docker compose down -v             # also removes EVERY volume (OLTP and analytics)
```

`down -v` deletes the OLTP database, the lake, the metastore, the Airflow history and the Superset configuration. Afterwards, `docker compose up -d --build --wait` rebuilds everything from scratch and the initial load has to be repeated (section 5.1). The images are deleted separately (`docker image rm medicitas/...:local`).

## 9. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| An analytics container ends with code 137 or `up --wait` does not return | Not enough memory in the VM. On Windows, configure `.wslconfig` (section 3) or close other applications |
| `Bind for 127.0.0.1:8081 failed: port is already allocated` | Another process uses the port. Change `AIRFLOW_HOST_PORT` or `SUPERSET_HOST_PORT` in `.env` |
| An `incremental` run fails with code 3 "no checkpoint yet" | There is no initial load yet: run section 5.1 |
| An `initial` load fails with code 3 "an extraction checkpoint already exists" | The space already has a load; use `incremental` or `reprocess` |
| The charts show "Capa analítica en publicación o recuperación; intente más tarde" | A publication is in progress and the gate is closed; the charts answer again when it finishes (seconds). If it stays closed because a run died, the next run recovers it in its first task |
| What was triggered does not progress | The DAG is paused: `airflow dags unpause medicitas_olap_pipeline` |

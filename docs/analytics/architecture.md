# Architecture of the analytics layer

MediCitas adds to its multi-tenant OLTP (8 TypeScript microservices, API gateway, RabbitMQ, Keycloak, Redis and PostgreSQL with one database per service and per-clinic RLS) a **batch analytics layer**: reliable incremental extraction → PySpark transformations orchestrated by Airflow → dimensional warehouse in Parquet catalogued in Hive Metastore → Spark SQL queries through the Spark Thrift Server → Apache Superset dashboard with per-clinic isolation. Everything runs in the same `docker compose` as the OLTP.

## 1. Diagram

![Architecture of the analytics layer](../architecture/OLAP-Stage/SystemArchitectureMediCitas__V2.png)

Editable source: [`SystemArchitectureMediCitas__V2.excalidraw`](../architecture/OLAP-Stage/SystemArchitectureMediCitas__V2.excalidraw) (opens in [excalidraw.com](https://excalidraw.com) or with the Excalidraw extension for VS Code).

## 2. Path of a record

1. **OLTP.** A receptionist books or cancels an appointment through the API gateway. The scheduler stores it; a trigger increments its `version` and sets `change_xid` to the transaction that wrote it.
2. **Extraction** (`extract_batch`, Python). Under a `REPEATABLE READ` snapshot, it reads the appointments with `change_xid ≥ xmin` of the previous batch and the full dimensions, and writes an **immutable raw batch** (gzip JSON Lines + a manifest with counts and SHA-256) through a temporary write and a `rename` ([extraction](extraction.md)).
3. **Batch validation** (`validate_raw_batch`). Measures the batch again from disk; only then does the checkpoint advance.
4. **Staging** (`spark_stage_batch`, PySpark). Typing with an explicit schema, the clinic's local dates, quality rules with quarantine, scope and deduplication by version ([transformation](dimensional-model.md)).
5. **Model** (`spark_build_dimensions`, `spark_build_facts`). SCD1 and SCD2 dimensions and integration with the fact: only a version greater than the applied one changes a row; the affected months are rebuilt in full in new `pub=<id>` directories.
6. **Publication** (`spark_validate_publication` … `unlock_gate`). Full validation, gate closed, `LOCATION` swaps in the metastore recorded in a journal, `REFRESH TABLE`, gate open ([protocol](publication-protocol.md)).
7. **Query.** Superset asks the Spark Thrift Server for the exposed views, with the RLS rule of the account's clinic; the cache is invalidated after every publication ([indicators](indicators.md), [security](security.md)).

Every step leaves queryable evidence: the batch and its manifest in the lake, its status and the checkpoint in `analytics_control`, the rejections in `quarantine_records`, the publication and its journal entries, and the run in `run_metrics` and in the Airflow history.

## 3. Services

Services of the analytics plane (the OLTP ones do not change). Limits of the 8 GB profile; the 16 GB one is commented out in `.env.example` ([operations.md](operations.md#3-memory-profiles)).

| Service | Type | Image | Role | Limit |
|---|---|---|---|---|
| `analytics-postgres` | long-running | `postgres:18` | Metadata of Hive Metastore, Airflow and Superset, and the control database `analytics_control` | 256 MB |
| `analytics-db-bootstrap` | one-shot | `postgres:18` | Idempotent roles and databases, `REVOKE ALL … FROM PUBLIC` | — |
| `analytics-control-migrate` | one-shot | `flyway/flyway:13.11.1` | Control schemas (`control`, `control_test`, `control_perf`) | — |
| `hive-metastore-init` | one-shot | `medicitas/hive-metastore:local` (Hive 3.1.3) | `schematool -info` and, only if it fails, `-initSchema` | — |
| `hive-metastore` | long-running | same | Standalone Hive Metastore at `thrift://hive-metastore:9083` (catalog in PostgreSQL) | 512 MB |
| `warehouse-ddl` | one-shot | `medicitas/spark:local` (Spark 3.5.10) | Lake roots and permissions, and catalog DDL per space (`sql/ddl/*.sql` with `spark-sql`) | — |
| `spark-thrift-server` | long-running | same | Spark SQL over HiveServer2 (port 10000), `local[2]`, single session | 1 GB |
| `airflow-init` | one-shot | `medicitas/airflow:local` (Airflow 3.3.2 + Java 17 + PySpark) | Metadata migration and administrator | — |
| `airflow-api-server` | long-running | same | UI and REST API on `127.0.0.1:8081` | 512 MB |
| `airflow-scheduler` | long-running | same | `LocalExecutor`: runs the tasks, including the local `spark-submit` jobs (1 GB driver) | 1.75 GB |
| `airflow-dag-processor` | long-running | same | DAG parsing | 384 MB |
| `superset-init` | one-shot | `medicitas/superset:local` (Superset 5.0.0 + PyHive) | Migration, connection, dashboard import, roles, accounts and RLS | — |
| `superset` | long-running | same | UI on `127.0.0.1:8088` | 768 MB |
| `analytics-tests` | tool (profile `tools`) | `medicitas/analytics-tests:local` | pytest with the same package as the pipeline | — |

**Startup** (idempotent one-shot containers, chained with `depends_on`): `analytics-postgres` → `analytics-db-bootstrap` → `analytics-control-migrate` → `hive-metastore-init` → `hive-metastore` → `warehouse-ddl` → `spark-thrift-server` → (`airflow-init` → `airflow-api-server` → `airflow-scheduler`, with `airflow-dag-processor`) and (`superset-init` → `superset`). `airflow-scheduler` also waits for the OLTP Flyway, which creates the extraction accounts. Running `docker compose up` again does not repeat initializations: every one-shot checks what already exists.

**Volumes:** `medicitas-analytics-postgres-data` (metadata and control), `medicitas-lakehouse` (the lake, mounted at the same path `/opt/medicitas/lake` in every service that uses it, so the catalog `LOCATION`s resolve the same everywhere) and `medicitas-superset-home` (Superset cache and state). Together with the OLTP volumes, they persist the OLTP, the batches, the Parquet files, the catalog and the Superset metadata.

**Networks:** `analytics-internal` for the whole analytics plane; only `airflow-scheduler` and `analytics-tests` are also on `medicitas` to read the OLTP.

## 4. Code

```
analytics-plane/
  dags/medicitas_olap_pipeline.py            DAG
  etl/src/medicitas_analytics/
    config/          execution spaces, lake paths, configuration from the environment
    domain/          schemas, quality rules, keys, statuses, errors (no infrastructure)
    application/     use cases: extraction, staging, dimensions, facts, publication
    infrastructure/  adapters: PostgreSQL (OLTP and control), lake, Spark, metastore, Superset
    jobs/            entry point of each task (dependency composition)
    generators/      performance data set generator
    tools/           requirement–test–evidence matrix generator
  sql/ddl/           catalog (databases, gate, staging, warehouse, meta, views)
  sql/indicators/    queries of indicators a–d
  superset/          versioned dashboard export and provisioning of roles, accounts and RLS
  bootstrap/         initialization of analytics-postgres, control, lake, Airflow and Superset
  docker/            Dockerfiles and configuration of Spark, Hive, Airflow and Superset
  benchmarks/        optimization experiment
  tests/             unit, integration, acceptance, control data set and expected values
```

Layers with inward dependencies: `domain` knows neither Spark nor databases; `application` receives its ports through the constructor (protocols); `infrastructure` implements them; `jobs` composes. Patterns where they solve a concrete problem: **Strategy** for the quality rules, **Repository** for the control database, **Facade** for the metastore, **Template method** for per-source staging, **dependency injection** in the use cases (the unit tests use in-memory doubles).

## 5. Decisions and discarded alternatives

| Topic | Chosen | Discarded | Why |
|---|---|---|---|
| Change mark in the OLTP | `change_xid xid8` column with an index + a trigger that guarantees the version | `updated_at`; the `xmin` system column; a log table filled by a trigger | `updated_at` has ties and late commits; `xmin` is 32-bit (wraps around) and cannot be indexed; a log doubles the writes |
| Incremental cut | Transaction snapshot: `change_xid ≥ xmin` of the previous snapshot | Short lock + timestamp; timestamp with a re-read window; logical CDC | The only method with a demonstrable absence of gaps that does not pause bookings; the window is heuristic, the lock degrades the OLTP, and CDC/Kafka are out of scope |
| Extraction accounts | Dedicated roles with a `SELECT` policy and per-column grants | Reusing the `*_readonly` accounts; a `BYPASSRLS` role; a `SECURITY DEFINER` function | Least privilege, and the database itself guarantees that patient data is excluded |
| Extractor | Python package (psycopg 3, server-side cursor) | Spark JDBC; `psql COPY`; a TypeScript service | Exact control of the snapshot and the transaction; it only serializes |
| Raw format | gzip JSON Lines + manifest | CSV; Parquet; Avro | Faithful to the source and readable; a corrupt record is isolated per line |
| Complete batch | Temporary directory → manifest with counts and SHA-256 → `rename` → status in control | Only `_SUCCESS`; only status in the database; a single renamed file | Detects truncated or altered batches and allows leftovers to be cleaned up deterministically |
| Checkpoint | Transactional control database (`analytics_control`) | JSON file; Airflow Variables; Hive table | Advances in the same transaction that validates the batch |
| Data layers | raw → staging → quarantine → warehouse | raw → warehouse directly; Spark SQL only; full recomputation | Every layer leaves evidence and rejections have a reason |
| Deduplication | Highest version per batch + comparison with the fact's applied version | A separate version ledger; latest by `updated_at`; content hash | The version is monotonic by construction; repeating a batch changes nothing |
| Quality | Own rule engine in PySpark (Strategy) + catalogued quarantine | Great Expectations; PyDeequ; filter and count | Every reason per record, no heavy dependencies, tested rule by rule |
| Dates | UTC + local date in the clinic's time zone | Local only; UTC only; convert in Superset | The indicators are per local day of the clinic |
| Grain | Accumulating snapshot per appointment | Transactional per version; periodic snapshot; aggregated fact | One row per appointment answers the four indicators without duplicating appointments |
| Dimensions | Star: date with roles, clinic, professional (SCD2), service, status | Snowflake; wide table; junk dimension | Simple to query from Superset |
| Surrogate keys | Deterministic `xxhash64` with a uniqueness check | Persisted sequences; business UUID; `monotonically_increasing_id` | A rebuild produces the same keys without shared state |
| Partition | Local month of the scheduled care | Clinic + month; day; creation month | Matches the period filter of the indicators without creating tiny files |
| Table format | External Parquet in Hive Metastore | Delta Lake; Iceberg; Hive ACID | What the statement asks for; atomicity comes from the publication protocol |
| SCD2 | Specialty as a historical attribute; change detected by hash; validity from `replicated_at` | One row per source version; validity = batch time; history from the outbox | Only a real change creates a version, and the validity reflects when the system learned about it |
| Dimension not yet available | Inferred member with a stable key + unknown member | Holding the fact in quarantine; failing the batch; null FK | No appointment is lost and the key does not change when the member is completed |
| Rebuild | Affected partitions (previous ∪ new) = previous − changed + new versions | Dynamic `INSERT OVERWRITE`; append + compaction; full rewrite | Work proportional to the change, verifiable by balance |
| Atomicity | Immutable directories per publication + journal + `SET LOCATION` | Renaming directories; blue/green tables + view; overwrite with backup | Each swap is atomic in the metastore and the journal allows finishing or undoing |
| Queries during publication | Catalogued gate + views with `raise_error` | Stopping the Thrift Server; blocking only in Superset; no blocking | Nobody reads a half-done publication, through any path |
| Retention | Last 3 publications + safe collection | Delete on publish; keep everything; manual cleanup | Leaves room for recovery without growing without bound |
| Orchestration | Airflow 3 + `LocalExecutor` + PostgreSQL; one parameterized DAG with recovery first | Airflow 2; Celery; chained DAGs; one DAG per mode | A single flow with modes, retries and state in the control database |
| Concurrency | `max_active_runs=1` + lease with an advisory lock | Only `max_active_runs`; pool; file lock | Every job that writes checks the lease: a straggler task of an expired run cannot write over the next one |
| Spark execution | `spark-submit --master local` in the Airflow container | DockerOperator; standalone cluster; Spark Connect | Fits in 8 GB and needs no cluster |
| Stack | Extend the existing `docker-compose.yml`; own metadata PostgreSQL; named volume; official images with own Dockerfiles | Separate project; reusing the OLTP PostgreSQL; MinIO; all-in-one images | A single `up` starts everything without coupling the OLTP to the analytics |
| Semantic layer | Spark SQL views + ratio-of-sums metrics + versioned queries | Pre-aggregated KPIs; formulas only in Superset; virtual datasets | One definition per indicator, verifiable through two paths |
| Isolation in Superset | One role per clinic + RLS on every dataset + minimal role without SQL Lab or editing | Dynamic RLS with Jinja; one dashboard per clinic; Gamma/Alpha roles | Authorization lives in the query, not in a dashboard filter |
| Access to Thrift, metastore and lake | Internal network without host ports | Port on `127.0.0.1`; LDAP/Kerberos authentication | The Thrift Server does not authenticate; nobody outside the internal network reaches it |
| Tests | pytest in a container + existing Vitest for the regression; matrix generated from the markers | Everything in Vitest; venv on the host; manual matrix | The matrix never goes stale and the tests run with the same dependencies as the pipeline |
| Optimization | Partitioning + pruning in the indicator query, measured with the plan and Spark metrics | Broadcast vs sort-merge; compaction; `cache()` | It is the main use of the warehouse ([report](performance-report.md)) |

The exact versions and the measured resources are in [operations.md](operations.md); the accepted limitations, in [limitations.md](limitations.md).

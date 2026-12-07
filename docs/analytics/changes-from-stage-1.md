# Changes from Stage 1

## Stage 1 version

Stage 1 is identified by the `main` commit from which the `OLAP` branch starts:

**`60ca257601c6a7272a25a4ebde809a470ac94a1b`** — *Separa el README en distintos archivos y los ubica en la carpeta `docs/` del proyecto.*

```bash
git merge-base main OLAP     # 60ca257601c6a7272a25a4ebde809a470ac94a1b
git diff 60ca257..OLAP --stat
```

No tag was created: the Stage 1 defense already took place and the statement accepts identifying the version by commit. The increment of this stage is `git diff 60ca257..OLAP`.

## Summary

The analytics layer lives in `analytics-plane/` (code, DAG, DDL, queries, Superset, tests) and in `docs/analytics/` (this documentation). On top of what existed in Stage 1 there are only **additive, minimal** changes to enable incremental extraction and to start the new stack with the same `docker compose up`. No TypeScript service changed, nor its tests, nor the Stage 1 documentation.

| File | Change |
|---|---|
| `application-plane/scheduler-management/migrations/V7__analytics_extraction.sql` | New Flyway migration of the scheduler (section 1) |
| `application-plane/catalog-service-management/migrations/V4__analytics_extraction.sql` | New Flyway migration of the catalog (section 1) |
| `database/roles/roles.sql` | Roles `sch_etl_extractor` and `cat_etl_extractor` (`LOGIN`, `NOBYPASSRLS`, `INHERIT`, no memberships); their passwords are applied again on every run |
| `database/migrations/databases.sql` | `CONNECT` of each role to its database and session defaults: read-only, `search_path`, `statement_timeout = 120s`, `idle_in_transaction_session_timeout = 60s` |
| `database/bootstrap.sh` | Requires `SCH_ETL_EXTRACTOR_PASSWORD` and `CAT_ETL_EXTRACTOR_PASSWORD` and passes them to `roles.sql` |
| `docker-compose.yml` | New section for the analytics plane (services, volumes and the `analytics-internal` network); in the existing part, only the two new passwords in the `db-bootstrap` environment |
| `.env.example` | New analytics-plane block: development secrets, UI ports and the 8 GB and 16 GB memory profiles |
| `.gitignore` | Local Python and Spark artifacts (`__pycache__`, `.venv`, `spark-warehouse`, `metastore_db`…) and local working folders that are not part of the deliverable; re-includes `docs/analytics/evidence/logs/`, which the existing `logs/` rule excluded |
| `.dockerignore` | Excludes `analytics-plane/` from the build context of the OLTP images (the analytics images use their own context) |
| `metrics/results/olap-partition-pruning*.json` | Raw results of the optimization experiment (new files next to the Stage 1 ones) |

## 1. OLTP schema

These changes are not reflected in `docs/erd/` or `docs/data/`, which are kept as delivered in Stage 1. This document is the reference for the updated schema.

### Scheduler (`V7__analytics_extraction.sql`)

| Object | Definition | Purpose |
|---|---|---|
| `scheduling.appointments.change_xid` | `xid8 NOT NULL DEFAULT pg_current_xact_id()` | Change mark of the snapshot-based incremental cut ([extraction](extraction.md#2-initial-and-incremental-cut)). Existing rows receive the xid of the migration transaction |
| `appointments_change_xid_idx` | B-tree index on `change_xid` | The incremental load filters `change_xid >= xmin` without scanning the table |
| Trigger `appointments_track_change` | `BEFORE UPDATE`: `version := OLD.version + 1` and `change_xid := pg_current_xact_id()` | Monotonic version guaranteed by the database. It overrides whatever the statement writes, so the service's `version = version + 1` is not counted twice; it fires after `appointments_guard_update` (alphabetical order), so a rejected transition does not consume a version |
| `USAGE` on `scheduling` for `sch_etl_extractor` | — | Access to the schema |
| Policy `etl_extraction` | `FOR SELECT TO sch_etl_extractor USING (true)` on `appointments`, `tenants`, `catalog_services`, `catalog_professionals` | Read every clinic without `app.tenant_id` and without `BYPASSRLS`. The `tenant_isolation` policies still apply to every other role |
| `GRANT SELECT (columns)` | Exactly those of the extraction schema | No column with patient data is readable |

### Catalog (`V4__analytics_extraction.sql`)

`USAGE` on `catalog`, policy `etl_extraction` on `specialties`, and `GRANT SELECT (id, tenant_id, name)` for `cat_etl_extractor`.

### How the migrations are applied

On a new database, Flyway applies them in natural order before the seeds. On an existing Stage 1 volume, it applies them out of order (`outOfOrder=true`, because the `V900+` seeds were already applied). In both cases the seed ends up with the same versions: the 9 appointments rescheduled by the seed end at `version = 2`.

## 2. Container stack

`docker-compose.yml` keeps every OLTP service without changes to images, ports or networks, and adds the analytics plane (details in [architecture](architecture.md#3-services)):

- **Long-running services:** `analytics-postgres`, `hive-metastore`, `spark-thrift-server`, `airflow-api-server`, `airflow-scheduler`, `airflow-dag-processor`, `superset`.
- **Idempotent one-shots:** `analytics-db-bootstrap`, `analytics-control-migrate`, `hive-metastore-init`, `warehouse-ddl`, `airflow-init`, `superset-init`.
- **Tool:** `analytics-tests` (profile `tools`, not started by `up`).
- **Volumes:** `medicitas-analytics-postgres-data`, `medicitas-lakehouse`, `medicitas-superset-home`.
- **Network:** `analytics-internal`. Only `airflow-scheduler` and `analytics-tests` also join `medicitas` to read the OLTP; no OLTP service joins `analytics-internal`.
- **Dependency on the OLTP:** `airflow-scheduler` waits for Flyway to finish, because the extraction accounts are created by the OLTP bootstrap.

## 3. Stage 1 regression

The Stage 1 Vitest suite (`npm test`: 93 unit tests and 98 integration tests, including concurrent booking, authentication with Keycloak, isolation between clinics, cache and resilience) was run with the full stack up after every change to the OLTP or to the compose file, and kept passing. Its JUnit reports are part of the CA8 evidence in [testing.md](testing.md).

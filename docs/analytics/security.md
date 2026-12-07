# Isolation, privacy and security

The analytics layer uses only synthetic data, never receives patient data and exposes to each clinic only its own results. The service accounts have the minimum they need and the secrets arrive only through environment variables.

## 1. Privacy: exclusion at the source

Patient data is not filtered out afterwards: **it is never extracted**. The extraction accounts only have `SELECT` on the columns of the extraction schema ([extraction](extraction.md#1-extraction-schema)), so `patient_id`, `cancel_reason`, Keycloak subjects, `saga_id`, clinical notes, audit and `identity.patients` cannot reach the raw batches, the warehouse or the logs.

| Guarantee | Check |
|---|---|
| The extraction accounts cannot read forbidden columns | `tests/integration/test_oltp_extraction_contract.py`: `SELECT patient_id`, `SELECT *`, `cancel_reason`, `clinical_notes`, `audit_log`, `outbox_messages`… fail with a privilege error |
| The raw batches only have the contract's fields | `tests/integration/test_raw_privacy.py` checks every record and every manifest |
| Staging, quarantine and warehouse have no forbidden columns | `tests/unit/test_staging_schemas.py`, `tests/unit/test_warehouse_model.py` |
| The logs do not copy records | The jobs log only the fields they pass explicitly (appointment and batch identifiers, counts, paths, statuses) |

Professional names are in the warehouse: they are needed for the breakdown by professional that the statement requires, and they are data about the clinic's staff, not about patients.

## 2. Isolation between clinics in Superset

| Layer | Mechanism |
|---|---|
| Data | Each exposed view keeps `tenant_id` |
| Role per clinic | `clinic_<slug>` with a *Regular* RLS rule `tenant_id = '<clinic uuid>'` over **the three** exposed datasets (`v_appointment_analytics`, `v_load_status`, `v_pipeline_operations`) |
| Minimal role | `clinic_viewer` (section 3), shared by every clinic account |
| Account | `admin.<slug>` = `clinic_viewer` + `clinic_<slug>` |
| Connection | "MediCitas Warehouse" with `allow_dml=false`, `expose_in_sqllab=false`, without CTAS/CVAS, file upload, asynchronous queries or impersonation |
| Templates | `ENABLE_TEMPLATE_PROCESSING = False`: no user parameter becomes SQL |

The RLS is applied in the query Superset sends to the Thrift Server, so it holds for the charts, for the data API (`POST /api/v1/chart/data`) and for cached content: the cache key includes the RLS filter, so a clinic never receives another clinic's cached answer. A dashboard filter is not the authorization: the clinic filter only offers the options the RLS already allows.

`tests/integration/test_superset_security.py` checks it with browser-like sessions (login form and CSRF token): each clinic account receives only its clinic even if it filters by another clinic's `tenant_id` or adds `OR 1 = 1`; the same query with two accounts gives two different and correct results; the second identical query comes from the cache without crossing clinics.

## 3. Permissions of the Superset accounts

| Account | Roles | Can | Cannot |
|---|---|---|---|
| Administrator (`SUPERSET_ADMIN_USERNAME`, reserved for the evaluator) | `Admin` | Everything, without RLS | — |
| `admin.<slug>` (one per clinic: `clinica-san-jose`, `centro-medico-heredia`, `clinica-del-istmo`) | `clinic_viewer` + `clinic_<slug>` | View the "Indicadores de citas" dashboard and its charts, use the native filters, only the `v_appointment_analytics` and `v_load_status` datasets, always with their own `tenant_id` | SQL Lab, editing datasets, charts, dashboards, RLS rules or connections, explore, exporting CSV or the dashboard, listing datasets, `v_pipeline_operations`, the operations dashboard, the base tables |
| `SUPERSET_PIPELINE_USERNAME` | `pipeline_cache_invalidation` | `can_read`/`can_write` on `Dataset` and co-ownership of the three exposed datasets (to update them and invalidate the cache), `can_read on SecurityRestApi` (CSRF token) | Everything else |

Exact permissions of `clinic_viewer`: `can_read on Dashboard`, `can_read on Chart`, `can_dashboard on Superset`, `can_read`/`can_write on DashboardFilterStateRestApi` (state of the page's filters), `can_time_range on Api`, `can_log on Superset`, `can_get on MenuApi`, `menu_access on Dashboards` and `datasource_access` on the two datasets. `superset-init` sets each role's permissions **exactly** on every start, so a permission added by hand disappears on restart. The negative tests verify each prohibition: SQL Lab, editing, export, the pipeline's dataset and the dataset list answer 403; the operations dashboard, 404.

## 4. Network and access to the services

| Element | Configuration |
|---|---|
| `analytics-internal` network | Only the analytics services and the test container. The OLTP services are not on it: the API gateway does not resolve `spark-thrift-server` |
| `medicitas` network (OLTP) | Of the analytics services, only `airflow-scheduler` (to extract) and `analytics-tests` |
| Published ports | Only the two UIs, on `127.0.0.1`: Airflow `127.0.0.1:8081` and Superset `127.0.0.1:8088`. `analytics-postgres`, Hive Metastore and the Thrift Server publish no ports |
| Lake volume | Mounted only in the trusted services (`hive-metastore`, `spark-thrift-server`, `warehouse-ddl`, `airflow-*`, `analytics-tests`), with a common group (GID 1500) |
| Thrift Server | No authentication (`hive.server2.authentication=NONE`): that is why no port is published, only services on the internal network reach it, and Superset uses it through a connection without DML and without SQL Lab for clinics |

End users have no direct access to the warehouse or the metastore. The administrative consoles are evaluator tools: the UIs with the administrator account and beeline through `docker compose exec` ([operations.md](operations.md#7-evaluator-access)).

## 5. Service accounts

| Account | Where | Permissions | Secret |
|---|---|---|---|
| `sch_etl_extractor` | OLTP PostgreSQL, `medicitas_scheduler` | `CONNECT`; `USAGE` on `scheduling`; per-column `SELECT` on `appointments`, `tenants`, `catalog_services` and `catalog_professionals`; read-only `etl_extraction` policy; `NOBYPASSRLS`; read-only session | `SCH_ETL_EXTRACTOR_PASSWORD` |
| `cat_etl_extractor` | OLTP PostgreSQL, `medicitas_catalog` | `SELECT (id, tenant_id, name)` on `catalog.specialties`; otherwise like the previous one | `CAT_ETL_EXTRACTOR_PASSWORD` |
| `analytics_superuser` | `analytics-postgres` | Superuser, only for the `analytics-db-bootstrap` and `analytics-control-migrate` one-shots | `ANALYTICS_POSTGRES_PASSWORD` |
| `analytics_control_owner` | `analytics-postgres/analytics_control` | `NOLOGIN`; owner of the control schemas and tables (Flyway does `SET ROLE` to it) | — |
| `analytics_control_app` | `analytics-postgres/analytics_control` | `CONNECT`, `USAGE` and `SELECT/INSERT/UPDATE/DELETE` on the control tables; no `TRUNCATE` or `CREATE`. Used by the pipeline | `ANALYTICS_CONTROL_DB_PASSWORD` |
| `hive_metastore_owner` | `analytics-postgres/hive_metastore` | Owner of the metastore schema | `HIVE_METASTORE_DB_PASSWORD` |
| `airflow_owner` | `analytics-postgres/airflow` | Owner of the Airflow metadata | `AIRFLOW_DB_PASSWORD` |
| `superset_owner` | `analytics-postgres/superset` | Owner of the Superset metadata | `SUPERSET_DB_PASSWORD` |
| Pipeline account | Superset | Section 3: only updating the exposed datasets | `SUPERSET_PIPELINE_USERNAME`, `SUPERSET_PIPELINE_PASSWORD` |
| Airflow administrator | Airflow | `Admin` role (reserved for the evaluator) | `AIRFLOW_ADMIN_USERNAME`, `AIRFLOW_ADMIN_PASSWORD` |
| Superset administrator | Superset | `Admin` role (reserved for the evaluator) | `SUPERSET_ADMIN_USERNAME`, `SUPERSET_ADMIN_PASSWORD` |
| Clinic accounts | Superset | Section 3 | `SUPERSET_CLINIC_USER_PASSWORD` (shared, for testing) |
| `superset` (connection user) | Spark Thrift Server | Session user without authentication; the connection does not allow DML | — |

`analytics-postgres` revokes everything from `PUBLIC` in each database: each account can only enter its own.

## 6. Secrets

- Every secret arrives through environment variables from `.env`, which Git ignores. `.env.example` has local development placeholders so the stack starts without manual steps; they must be changed in any shared environment.
- Airflow receives the connections as `AIRFLOW_CONN_*` in JSON and the URI of its metadata is built from the environment at startup; Superset reads everything from `superset_config.py`, which in turn reads the environment; the metastore password is injected into `hive-site.xml` when the container starts (with XML escaping).
- `AnalyticsConfig` never shows passwords in its `repr`, and the logs do not record secrets.
- The repository contains no real credentials, `.venv`, `node_modules` or data volumes.

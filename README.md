# MediCitas

Multi-tenant SaaS platform for medical appointments: backend and data platform (no frontend).
Course project: Arquitectura e Ingeniería de Datos, OLTP core. 
Group module selected: **Row-Level Security as a second multi-tenancy strategy** (module 2).

This README holds the reproducible instructions. The route contract and the other deliverables the course statement asks for are in [`docs/`](docs/):

| Document | Content |
|---|---|
| [Design](docs/design.md) | Architecture, microservices and their communications, design decisions with alternatives and costs, entity-relationship diagrams, normalization and invariants enforced by PostgreSQL |
| [Multi-tenancy](docs/multi-tenancy.md) | Strategies compared, the decision (discriminator + RLS), module 2 measurements and delegated identity with Keycloak |
| [Isolation level](docs/isolation-level.md) | Isolation level per transaction, the race for the last slot and the trade-offs |
| [Test report](docs/test-report.md) | Test suites, and which test covers each functional requirement and each invariant |
| [Route contract](docs/route-contract.md) | Conventions of every route (JSON, authentication, errors, idempotency, pagination, long-running operations), the 47 routes with permission, input, success and specific errors, and the three booking outcomes |

The declaration of AI use (Stage 1 and Stage 2) is in [`docs/ai-usage-declaration.md`](docs/ai-usage-declaration.md).

---

## Reproducible instructions

### Requirements

| Tool | Check | Expected |
|---|---|---|
| Docker Desktop / Engine with Compose v2 (approx. 4 GB of RAM for the stack) | `docker compose version` | v2.x or higher |
| Node.js 24 | `node -v` | v24.x |

For the project to function correctly, its necessary to have the next host ports free (bound to 127.0.0.1 only): 8000, 8080, 5432, 5672, 15672, 6379 - its possible to configure them in `.env`.

On Windows PowerShell, if `npm` reports that running scripts is disabled, call `npm.cmd` / `npx.cmd`.

### Start the system (one command)

```bash
npm ci  #Its not needed to run the system, only to run tests and metrics evaluations.
cp .env.example .env    #Configure the passwords and ports if needed
docker compose up --build          # or: docker compose up -d --build --wait  (returns when everything is healthy)
```

| Component | Result | Host access |
|---|---|---|
| API gateway | The only public entry point: validates the Keycloak token, enforces the permission matrix, forwards | `http://localhost:8000/api/v1` |
| 7 domain services | tenant-management, onboarding-orchestrator, user-management, user-management-orchestrator, catalog-service-management, scheduler-management, appointment-orchestrator | internal only |
| PostgreSQL 18 | 7 databases (one per service), least-privilege roles, RLS, migrations and a seed of 3 clinics | `5432` |
| RabbitMQ 4.3 | Exchanges, quorum queues, retry tiers, DLQs, one broker user per service | `5672`, UI `15672` |
| Redis 8.8 | Availability cache only | `6379` |
| Keycloak 26.7.4 | Realm `medicitas` with roles, clients, `tenant_id` claim mapper and seeded users | `http://localhost:8080` |

Migrations, seeds, the broker topology and the Keycloak realm are applied automatically by one-shot containers, nothing is configured by hand.

Automated demostrations of the whole appointment cycle (RF7–RF13) and of the read-only route contract. They can be run with:
```bash
npm run smoke          # 10 read-only checks through the gateway
npm run demo -- --pause   # step-by-step walkthrough of the whole appointment cycle
```

Seeded logins. Passwords are never in the repository; they are read from the local `.env`.

| Tenant | User | Role | Password variable |
|---|---|---|---|
| Clínica San José (clinic 1) | `ana.mora@sanjose.medicitas.test` | Clinic administrator | `MEDICITAS_DEMO_USER_PASSWORD` |
| Clínica San José (clinic 1) | `carlos.jimenez@sanjose.medicitas.test` | Receptionist | `MEDICITAS_DEMO_USER_PASSWORD` |
| Clínica San José (clinic 1) | `laura.vargas@sanjose.medicitas.test` | Receptionist | `MEDICITAS_DEMO_USER_PASSWORD` |
| Clínica San José (clinic 1) | `andres.rojas@sanjose.medicitas.test` | Health professional | `MEDICITAS_DEMO_USER_PASSWORD` |
| Centro Médico Heredia (clinic 2) | `diego.araya@heredia.medicitas.test` | Receptionist | `MEDICITAS_DEMO_USER_PASSWORD` |
| Platform (no tenant) | `platform.admin@medicitas.test` | Platform administrator | `MEDICITAS_PLATFORM_ADMIN_PASSWORD` |

Manual call (tokens are issued by Keycloak, never by MediCitas):

```bash
set -a; . ./.env; set +a
TOKEN=$(curl -s -d grant_type=password -d client_id=medicitas-cli -d username=carlos.jimenez@sanjose.medicitas.test \
  --data-urlencode "password=$MEDICITAS_DEMO_USER_PASSWORD" \
  http://localhost:8080/realms/medicitas/protocol/openid-connect/token | node -pe 'JSON.parse(require("fs").readFileSync(0)).access_token')
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8000/api/v1/me
```

### Run the tests (one command, with the stack up)

```bash
npm test                  # unit, then integration against the running stack (≈ 2 minutes)
npm run test:unit         # 93 unit tests, no Docker needed (≈ 3 s)
npm run test:integration  # 98 integration tests against the Compose stack (≈ 2 minutes)
npm run typecheck && npm run check:no-any
```

The tests create their own data (a fresh clinic per run, onboarded through the API) and need no manual preparation. Vite/Vitest cannot run from a directory whose path contains `#`; in that case run them through a junction, see [`tests/README.md`](tests/README.md).

Reset to the pristine seed: `docker compose down -v && docker compose up -d --build --wait`.

---

## Repository layout

```text
application-plane/   api-gateway, user-management, user-management-orchestrator, catalog-service-management,
                     scheduler-management, appointment-orchestrator — each with src/, migrations/, seed/, tests/unit/, Dockerfile
control-plane/       onboarding-orchestrator, tenant-management
shared-plane/        kernel, observability, identity (+ Keycloak realm), messaging (+ broker bootstrap), cache, runtime
database/            cluster bootstrap (roles, databases), shared kernel migrations, Flyway runner, SQL tools
demo/                demo script (npm run demo), narrated demo guide, HTTP request collection
metrics/             RLS vs discriminator, index plans and cache benchmarks (npm run bench:*, evidence:explain); results/
scripts/             smoke check, no-any check
tests/               acceptance, contract, concurrency and integration suites, helpers
docs/                design, route contract, multi-tenancy, isolation level and test report; data model, data dictionary,
                     seed data, index, cache and multi-tenancy reports; ERD (DBML sources and images); architecture
                     diagram; AI-use declaration
```

---

## Analytics layer (Stage 2)

Batch OLAP layer (Airflow, PySpark, Parquet, Hive Metastore, Spark Thrift Server and Superset), started by the same `docker compose up`. Code in [`analytics-plane/`](analytics-plane/) and documentation in [`docs/analytics/`](docs/analytics/README.md) (the Stage 2 documents are written in Spanish):

| Document | Content |
|---|---|
| [Operations](docs/analytics/operations.md) | Reproducible instructions: requirements, versions, 8 GB and 16 GB profiles, starting the stack, loading, operating the DAG, tests and evaluator access |
| [Architecture](docs/analytics/architecture.md) | Diagram, path of a record, services and decisions |
| [Extraction](docs/analytics/extraction.md) · [Dimensional model](docs/analytics/dimensional-model.md) · [Data dictionary](docs/analytics/data-dictionary.md) | Initial and incremental cut, batches, data quality, star schema, SCD2, partitioning and Parquet locations |
| [Publication and recovery](docs/analytics/publication-protocol.md) · [DAG](docs/analytics/dag.md) | Gate, partition swap, recovery, tasks, retries and concurrency |
| [Indicators](docs/analytics/indicators.md) · [Security](docs/analytics/security.md) | Formulas, dashboard, per-clinic RLS and accounts |
| [Requirement–test–evidence matrix](docs/analytics/testing.md) · [Performance](docs/analytics/performance-report.md) | Evidence for each requirement and the optimization experiment |
| [Changes from Stage 1](docs/analytics/changes-from-stage-1.md) · [Limitations](docs/analytics/limitations.md) · [AI use](docs/ai-usage-declaration.md#stage-2-analytics-layer) | Increment over the Stage 1 commit, declared risks and the AI-use declaration |

## Run the analytics layer (Stage 2)

Quick start of the whole stack (OLTP + analytics layer). The detailed procedure is in [`docs/analytics/operations.md`](docs/analytics/operations.md): incremental runs, reprocessing, execution spaces, the experiment, evaluator access and troubleshooting.

**Requirements in addition to Stage 1:**

- **Memory.** The whole stack peaks at about 5.2 GB with the 8 GB profile of `.env.example`. On Windows, the WSL2 VM needs at least 6 GB: create `%UserProfile%\.wslconfig` with `[wsl2]` and `memory=6GB`, then run `wsl --shutdown` and restart Docker Desktop. The 16 GB profile is in [operations.md](docs/analytics/operations.md#3-perfiles-de-memoria).
- **Free ports on `127.0.0.1`.** `8081` (Airflow) and `8088` (Superset), configurable with `AIRFLOW_HOST_PORT` and `SUPERSET_HOST_PORT`.

**1. Start.** The same Stage 1 command also builds and configures the analytics layer: metastore, warehouse DDL, Airflow, and Superset with its dashboards, roles and RLS. There are no manual steps.

```bash
cp .env.example .env
docker compose up -d --build --wait
```

**2. Initial load.** The `medicitas_olap_pipeline` DAG is created paused. Once unpaused it runs an incremental load every hour; the first time, trigger the initial load:

```bash
docker compose exec airflow-scheduler airflow dags unpause medicitas_olap_pipeline
docker compose exec airflow-scheduler airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"initial"}'
docker compose exec airflow-scheduler airflow dags list-runs medicitas_olap_pipeline   # wait for success
```

Unpausing the DAG also creates the scheduled run for the current hour. If that run starts before the initial load, it fails with exit code 3 ("no checkpoint yet"). This is expected: the following runs work.

**3. Query.** Passwords are read from `.env`.

| Tool | URL | Account |
|---|---|---|
| Superset: "Indicadores de citas" dashboard | `http://127.0.0.1:8088` | `SUPERSET_ADMIN_USERNAME` / `SUPERSET_ADMIN_PASSWORD` (all clinics) |
| Superset as a clinic | `http://127.0.0.1:8088` | `admin.clinica-san-jose`, `admin.centro-medico-heredia` or `admin.clinica-del-istmo` with `SUPERSET_CLINIC_USER_PASSWORD` (own clinic only) |
| Airflow: runs, parameters and logs | `http://127.0.0.1:8081` | `AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD` |
| Spark SQL (beeline, internal network only) | `docker compose exec spark-thrift-server /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000` | — |

To see an OLTP change on the dashboard: book, cancel or reschedule an appointment through the API gateway (for example with `npm run demo -- --pause`), trigger an incremental run (`--conf '{"mode":"incremental"}'`) and reload the dashboard.

**4. Tests** (with the stack up):

```bash
docker compose run --rm analytics-tests pytest -m "not slow"   # without real DAG runs
docker compose run --rm analytics-tests pytest                 # full suite, including CA1–CA8 and SCD2
npm test                                                       # Stage 1 regression (CA8)
```

To clean up the environment, see [operations.md](docs/analytics/operations.md#8-detener-y-limpiar). `docker compose down -v` deletes every volume, including the OLTP ones.

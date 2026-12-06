# MediCitas

Multi-tenant SaaS platform for medical appointments: backend and data platform (no frontend).
Course project: Arquitectura e Ingeniería de Datos, OLTP core. 
Group module selected: **Row-Level Security as a second multi-tenancy strategy** (module 2).

This README holds the reproducible instructions and the route contract. The other deliverables the course statement asks for are in [`docs/`](docs/):

| Document | Content |
|---|---|
| [Design](docs/design.md) | Architecture, microservices and their communications, design decisions with alternatives and costs, entity-relationship diagrams, normalization and invariants enforced by PostgreSQL |
| [Multi-tenancy](docs/multi-tenancy.md) | Strategies compared, the decision (discriminator + RLS), module 2 measurements and delegated identity with Keycloak |
| [Isolation level](docs/isolation-level.md) | Isolation level per transaction, the race for the last slot and the trade-offs |
| [Test report](docs/test-report.md) | Test suites, and which test covers each functional requirement and each invariant |

The declaration of AI use is in [`docs/ai-usage-declaration.md`](docs/ai-usage-declaration.md).

## Capa analítica (Etapa 2)

Capa OLAP por lotes (Airflow, PySpark, Parquet, Hive Metastore, Spark Thrift Server y Superset), levantada con el mismo `docker compose up`. Código en [`analytics-plane/`](analytics-plane/) y documentación en [`docs/analytics/`](docs/analytics/README.md):

| Documento | Contenido |
|---|---|
| [Operación](docs/analytics/operations.md) | Instrucciones reproducibles: requisitos, versiones, perfiles de 8 y 16 GB, levantar la pila, cargar, operar el DAG, pruebas y acceso del evaluador |
| [Arquitectura](docs/analytics/architecture.md) | Diagrama, recorrido de un registro, servicios y decisiones |
| [Extracción](docs/analytics/extraction.md) · [Modelo dimensional](docs/analytics/dimensional-model.md) · [Diccionario](docs/analytics/data-dictionary.md) | Corte inicial e incremental, lotes, calidad, esquema estrella, SCD2, particionamiento y ubicaciones Parquet |
| [Publicación y recuperación](docs/analytics/publication-protocol.md) · [DAG](docs/analytics/dag.md) | Compuerta, intercambio de particiones, recuperación, tareas, reintentos y concurrencia |
| [Indicadores](docs/analytics/indicators.md) · [Seguridad](docs/analytics/security.md) | Fórmulas, dashboard, RLS por clínica y cuentas |
| [Matriz requisito–prueba–evidencia](docs/analytics/testing.md) · [Rendimiento](docs/analytics/performance-report.md) | Evidencia de cada requisito y experimento de optimización |
| [Cambios respecto de la Etapa 1](docs/analytics/changes-from-stage-1.md) · [Límites](docs/analytics/limitations.md) · [Uso de IA](docs/analytics/ai-usage-declaration.md) | Incremento sobre el commit de la Etapa 1, riesgos declarados y declaración de IA |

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

## Route contract

### Conventions (every route)

* **JSON only** (`415` otherwise, body ≤ 64 KB → `413`); unknown body or query properties → `400 VALIDATION_FAILED` (this also blocks any injected `tenantId`).
* **Authentication:** `Authorization: Bearer <Keycloak access token>` on every `/api` route. Missing token → `401 AUTHENTICATION_REQUIRED`; invalid signature, issuer, audience or expiry → `401 TOKEN_INVALID`; valid token without the permission → `403 FORBIDDEN`. The clinic is **always** taken from the token.
* **Not found:** an id that does not exist in the caller's clinic (including ids of other clinics) → `404 RESOURCE_NOT_FOUND`; existence in another clinic is never revealed. Unknown route → `404 ROUTE_NOT_FOUND`; known path with another method → `405` with `Allow`.
* **Errors** are RFC 9457 `application/problem+json` with a stable `code` and the `correlationId`; `X-Correlation-Id` is echoed on every response.
* **Idempotency:** `Idempotency-Key` (16–64 chars) — the same key and body replays the original answer (`Idempotent-Replayed: true`); the same key with another body → `422 IDEMPOTENCY_KEY_REUSED`; missing where required → `400 IDEMPOTENCY_KEY_REQUIRED`.
* **Lists:** `{ data: [...], page: { limit, nextCursor } }`, keyset pagination with `limit` (1–100) and an opaque `cursor`.
* **Long-running operations** (sagas): `201`/`200` when finished within 8 s, otherwise `202 Accepted` with `Location` of an operation resource `{ operationId, status: running|completed|failed, result, error }`. A `202` is not a failure.
* **Dependencies down:** `503 DEPENDENCY_UNAVAILABLE` with `Retry-After`.

### Routes

Common errors above apply to every route; the table lists the route-specific ones. *IK* = `Idempotency-Key` required.

| # | Method & path | Permission | Input | Success | Specific errors |
|---|---|---|---|---|---|
| 1 | `GET /me` | any authenticated | — | `200 { subject, tenantId, roles, permissions }` | — |
| 2 | `POST /tenants` *(IK)* | `tenants:onboard` | `{ name, slug, timezone, firstAdmin: { email, firstName, lastName, temporaryPassword } }` | `201 { tenantId, slug, name, timezone, status, operationId, firstAdmin }` or `202` | `409 TENANT_SLUG_TAKEN, EMAIL_TAKEN`; `422 INVALID_TIMEZONE` |
| 3 | `GET /tenant-onboardings/{operationId}` | `tenants:read` | — | `200` operation | — |
| 4 | `GET /tenants?status&limit&cursor` | `tenants:read` | — | `200` list of tenants | — |
| 5 | `GET /tenants/{tenantId}` | `tenants:read` | — | `200 { tenantId, name, slug, timezone, status, createdAt }` | — |
| 6 | `POST /users` *(IK)* | `users:manage` | `{ email, firstName, lastName, role, temporaryPassword }` | `201 User` + `Location`, or `202` | `400` (role `platform_admin`); `409 EMAIL_TAKEN` |
| 7 | `PATCH /users/{userId}/role` | `users:manage` | `{ role }` | `200 User` or `202` | `409 LAST_CLINIC_ADMIN, INVALID_STATE_TRANSITION` |
| 8 | `POST /users/{userId}/deactivate` | `users:manage` | — | `200 User` (`inactive`) or `202` | `409 LAST_CLINIC_ADMIN, INVALID_STATE_TRANSITION` |
| 9 | `GET /user-operations/{operationId}` | `users:manage` | — | `200` operation | — |
| 10 | `GET /users?role&status&q&limit&cursor` | `users:manage` | — | `200` list of users | — |
| 11 | `GET /users/{userId}` | `users:manage` | — | `200 { userId, keycloakSubject, email, firstName, lastName, role, status }` | — |
| 12 | `POST /specialties` | `catalog:manage` | `{ name }` | `201 { specialtyId, name }` | `409 SPECIALTY_NAME_TAKEN` |
| 13 | `GET /specialties?limit&cursor` | `catalog:read` | — | `200` list | — |
| 14 | `POST /services` | `catalog:manage` | `{ name, specialtyId, durationMinutes }` (5–480, multiple of 5) | `201 { serviceId, name, specialtyId, durationMinutes, status, version }` | `409 SERVICE_NAME_TAKEN` |
| 15 | `GET /services?status&specialtyId&limit&cursor` | `catalog:read` | — | `200` list | — |
| 16 | `GET /services/{serviceId}` | `catalog:read` | — | `200` service | — |
| 17 | `PATCH /services/{serviceId}` | `catalog:manage` | any of `{ name, durationMinutes, status }` | `200` service (future bookings use the new duration) | `409 SERVICE_NAME_TAKEN` |
| 18 | `POST /professionals` | `catalog:manage` | `{ userId, specialtyId, displayName, licenseNumber }` | `201 { professionalId, userId, keycloakSubject, displayName, licenseNumber, specialtyId, status }` | `409 PROFESSIONAL_ALREADY_REGISTERED`; `422 USER_NOT_ELIGIBLE` |
| 19 | `GET /professionals?status&specialtyId&serviceId&limit&cursor` | `catalog:read` | — | `200` list | — |
| 20 | `GET /professionals/{professionalId}` | `catalog:read` | — | `200` professional | — |
| 21 | `PATCH /professionals/{professionalId}` | `catalog:manage` | any of `{ displayName, licenseNumber, specialtyId, status }` | `200` professional | `409 SPECIALTY_CHANGE_CONFLICT` |
| 22 | `PUT /professionals/{professionalId}/services` | `catalog:manage` | `{ serviceIds: [...] }` (replaces the set) | `200 { professionalId, serviceIds, version }` | `422 SPECIALTY_MISMATCH, SERVICE_INACTIVE` |
| 23 | `GET /professionals/{professionalId}/services` | `catalog:read` | — | `200` services offered | — |
| 24 | `PUT /professionals/{professionalId}/weekly-schedule` | `schedule:manage` or `schedule:manage-own` | `{ blocks: [{ dayOfWeek 1–7, startTime, endTime }] }` (several per day) | `200 { professionalId, timezone, scheduleVersion, blocks, conflicts }` | `403` (not own); `409 SCHEDULE_OVERLAP`; `422 PROFESSIONAL_INACTIVE` |
| 25 | `GET /professionals/{professionalId}/weekly-schedule` | `schedule:read` | — | `200 { professionalId, timezone, scheduleVersion, blocks }` | — |
| 26 | `POST /professionals/{professionalId}/calendar-blocks` | `schedule:manage` or `schedule:manage-own` | `{ startAt, endAt, reason: vacation\|leave\|other, note? }` | `201 { blockId, …, conflicts }` (booked appointments are listed, not cancelled) | `403`; `422 PROFESSIONAL_INACTIVE, DATE_RANGE_TOO_LARGE` |
| 27 | `GET /professionals/{professionalId}/calendar-blocks?from&to` | `schedule:read` | — | `200` list of blocks | — |
| 28 | `DELETE /professionals/{professionalId}/calendar-blocks/{blockId}` | `schedule:manage` or `schedule:manage-own` | — | `204` (availability restored at once) | `403` |
| 29 | `GET /schedule-conflicts?professionalId&from&to` | `schedule:read` | — | `200 [{ appointment, reasons: [CALENDAR_BLOCK \| OUTSIDE_WORKING_HOURS] }]` | — |
| 30 | `GET /availability?professionalId&serviceId&date` | `availability:read` | — | `200 { date, timezone, durationMinutes, stepMinutes, version, slots: [{ startAt, endAt, localStartTime }] }` + `X-Cache` | `422 PROFESSIONAL_NOT_QUALIFIED, SERVICE_INACTIVE, PROFESSIONAL_INACTIVE` |
| 31 | `GET /availability/search?serviceId&from&to` (≤ 14 days) | `availability:read` | — | `200 { professionals: [{ professionalId, displayName, days: [{ date, slots }] }] }` | `422 DATE_RANGE_TOO_LARGE` |
| 32 | `POST /appointments` *(IK)* | `appointments:book` | `{ patient: { id } \| { new: {…patient} }, professionalId, serviceId, startAt }` (no end or duration accepted) | `201 Appointment` + `Location`, or `202` | see the three outcomes below |
| 33 | `GET /appointment-operations/{operationId}` | `appointments:book` | — | `200` operation (`result` = Appointment) | — |
| 34 | `GET /appointments/{appointmentId}` | `appointments:read` | — | `200 Appointment` | — |
| 35 | `POST /appointments/{appointmentId}/reschedule` | `appointments:book` | `{ startAt, professionalId? }` | `200 { previous (rescheduled), current (booked) }` — one transaction | `409 SLOT_TAKEN, PATIENT_OVERLAP, INVALID_STATE_TRANSITION, CONCURRENCY_CONFLICT`; `422` schedule codes |
| 36 | `POST /appointments/{appointmentId}/cancel` | `appointments:book` | `{ reason }` | `200 Appointment` (`cancellation: { reason, cancelledBy, cancelledAt }`) | `409 INVALID_STATE_TRANSITION` |
| 37 | `POST /appointments/{appointmentId}/outcome` | `appointments:outcome` | `{ outcome: attended \| no_show }` | `200 Appointment` | `409 INVALID_STATE_TRANSITION`; `422 OUTCOME_BEFORE_START` |
| 38 | `POST /appointments/{appointmentId}/clinical-note` | `clinical-notes:own` (appointment's professional) | `{ content }` | `201 { noteId, appointmentId, patientId, authorSubject, createdAt }` (audited) | `403`; `409 CLINICAL_NOTE_EXISTS`; `422 CLINICAL_NOTE_REQUIRES_ATTENDED` |
| 39 | `GET /appointments/{appointmentId}/clinical-note` | `clinical-notes:own` | — | `200 { noteId, …, content }` (audited) | `403` |
| 40 | `POST /patients` | `patients:write` | `{ identificationType, identificationNumber, firstName, lastName, birthDate, contact? }` | `201 Patient` (contact write audited) | `409 PATIENT_IDENTIFICATION_TAKEN` |
| 41 | `GET /patients?q&limit&cursor` | `patients:read` | — | `200` list without contact data | — |
| 42 | `GET /patients/{patientId}` | `patients:read` | — | `200 Patient` (contact read audited) | — |
| 43 | `PATCH /patients/{patientId}` | `patients:write` | any of `{ firstName, lastName, birthDate, contact, status }` | `200 Patient` | `409 PATIENT_IDENTIFICATION_TAKEN` |
| 44 | `GET /patients/{patientId}/appointments?status&from&to&limit&cursor` | `patient-history:read` | — | `200` appointments, newest first (unknown patient → empty list) | — |
| 45 | `GET /agenda?date&professionalId?` | `agenda:read` or `agenda:read-own` | — | `200 { date, timezone, items: [{ appointmentId, startAt, endAt, status, patientId, professionalId, … }] }` | `403` (a professional asking for another agenda) |
| 46 | `GET /reports/appointment-status-counts?from&to&professionalId?` | `reports:read` | — | `200 { counts: { booked, attended, no_show, cancelled, rescheduled }, total }` | `422 DATE_RANGE_TOO_LARGE` |
| 47 | `GET /audit-log?actorSubject&patientId&from&to&action&resourceType&limit&cursor` | `audit:read` | — | `200` audit entries `{ occurredAt, actorSubject, actorRole, patientId, resourceType, action, outcome, correlationId }` | — |

All paths are under `/api/v1`. `Appointment` = `{ appointmentId, patientId, professionalId, serviceId, startAt, endAt, durationMinutes, timezone, status: booked|attended|no_show|cancelled|rescheduled, rescheduledFromId, rescheduledToId, cancellation, outcome }`. Allowed transitions: `booked → attended | no_show | cancelled | rescheduled`; the four final states have no exit.

### The three booking outcomes (`POST /appointments`)

| Outcome | Status | Code |
|---|---|---|
| Granted | `201` + `Location: /api/v1/appointments/{id}` | — |
| Slot already taken | `409` | `SLOT_TAKEN` (or `PATIENT_OVERLAP` when the patient is busy) |
| Invalid request | `400` / `422` / `404` | `VALIDATION_FAILED`, `IDEMPOTENCY_KEY_REQUIRED` / `OUTSIDE_WORKING_HOURS`, `SLOT_BLOCKED`, `SLOT_MISALIGNED`, `SLOT_IN_PAST`, `PROFESSIONAL_NOT_QUALIFIED`, `SERVICE_INACTIVE`, `PROFESSIONAL_INACTIVE`, `PATIENT_INACTIVE` / `RESOURCE_NOT_FOUND` |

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
docs/                design, multi-tenancy, isolation level and test report; data model, data dictionary,
                     seed data, index, cache and multi-tenancy reports; ERD (DBML sources and images); architecture
                     diagram; AI-use declaration
```

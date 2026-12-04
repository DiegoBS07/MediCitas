# Design

## Architecture

```text
client ───HTTP───► api-gateway ──REST──► owning service (token re-validated, tenant taken from the token)

control plane:     onboarding-orchestrator (RF1 saga) · tenant-management
application plane: user-management-orchestrator (RF2 saga) · appointment-orchestrator (RF9 saga)
                   user-management · catalog-service-management · scheduler-management (owner of appointments)
between services:  RabbitMQ only — commands, replies, events, queries; transactional outbox and inbox,
                   retries with back-off, dead-letter queues
data plane:        PostgreSQL, one database per service (discriminator + RLS, least-privilege roles)
shared plane:      Keycloak (identity, tenant claim) · Redis (availability cache) · RabbitMQ
```

The scheduler owns the appointment aggregate and decides time conflicts (I1–I3). Booking (RF9) is an orchestrated saga that validates the patient, the catalog and the slot in parallel and compensates explicitly; rescheduling, cancellation and outcomes are single local transactions.

### Microservices and their communications

```mermaid
flowchart LR
    client(["Client<br/>demo · tests · .http"])
    gw["api-gateway<br/>/api/v1 · 47 routes"]

    subgraph control["Control plane"]
        onb["onboarding-orchestrator<br/>RF1 saga · medicitas_onboarding"]
        tm["tenant-management<br/>medicitas_tenant"]
    end

    subgraph app["Application plane"]
        umo["user-management-orchestrator<br/>RF2 sagas · medicitas_user_orchestrator"]
        ao["appointment-orchestrator<br/>RF9 saga · medicitas_appointment_orchestrator"]
        um["user-management<br/>medicitas_user"]
        cat["catalog-service-management<br/>medicitas_catalog"]
        sch["scheduler-management<br/>medicitas_scheduler"]
    end

    subgraph shared["Shared plane"]
        kc[("Keycloak<br/>realm medicitas")]
        redis[("Redis<br/>availability cache")]
    end

    %% HTTP (0-2)
    client -->|"HTTPS + Bearer token"| gw
    gw -->|"REST to the owning service"| control
    gw -->|"REST to the owning service"| app

    %% RabbitMQ commands, reply on medicitas.replies (3-7)
    onb ==>|"CreateTenant · ActivateTenant<br/>MarkTenantOnboardingFailed"| tm
    umo ==>|"ReserveUser · ActivateUser<br/>CancelUserReservation<br/>ChangeUserRole · DeactivateUser"| um
    ao ==>|EnsurePatient| um
    ao ==>|ValidateBookingCatalog| cat
    ao ==>|"HoldSlot · ConfirmAppointment<br/>ReleaseSlot"| sch

    %% RabbitMQ query, direct reply-to (8)
    cat -->|"GetTenantUserQuery"| um

    %% RabbitMQ domain events (9-15)
    tm -.->|TenantOnboarded| um
    tm -.->|TenantOnboarded| cat
    tm -.->|TenantOnboarded| sch
    um -.->|TenantUserDeactivated| cat
    um -.->|"PatientContactAccessed<br/>(audit)"| sch
    cat -.->|"Service* · Professional*<br/>ProfessionalServicesChanged"| sch
    sch -.->|"AvailabilityChanged<br/>(cache invalidation)"| sch

    %% Keycloak and Redis (16-19)
    gw -->|"JWKS: token validation"| kc
    onb -->|"admin API: group, first admin"| kc
    umo -->|"admin API: user, role, disable"| kc
    sch -->|"read-through cache"| redis

    linkStyle 0,1,2 stroke:#6C757D,stroke-width:1.5px
    linkStyle 3,4,5,6,7 stroke:#E67E22,stroke-width:2.5px
    linkStyle 8 stroke:#D4AC0D,stroke-width:2px
    linkStyle 9,10,11,12,13,14,15 stroke:#2E86C1,stroke-width:1.5px
    linkStyle 16,17,18,19 stroke:#27AE60,stroke-width:1.5px
```

Every arrow goes from the sender to the receiver. 
- Grey: HTTP (the gateway validates the token and forwards each route to the owning service). 
- Orange, thick: saga commands from an orchestrator; the reply returns on `medicitas.replies`. 
- Yellow: the `GetTenantUserQuery` query (direct reply-to). 
- Blue, dotted: domain events consumed by another service (events that no other service consumes are not drawn). 
- Green: Keycloak (token validation, admin API) and Redis. 
Every service-to-service message goes through RabbitMQ (transactional outbox and inbox, retries, dead-letter queues); each service reaches only its own PostgreSQL database, named in its box.

## Design decisions

Each decision states what was chosen, why, which alternatives were rejected and what it costs.

### Service boundaries and data ownership

**Decision.** Seven domain services, each the only owner of its PostgreSQL database; no service reads another service's tables. `scheduler-management` owns the appointment together with the weekly schedules and the calendar blocks. Professionals live in the catalog, next to specialties and services. The scheduler keeps read replicas of tenants and catalog data, fed by versioned domain events.

**Why.** I1, I2, I3 and I7 compare an appointment with other appointments, schedules and blocks; keeping them in one database lets PostgreSQL enforce them inside one transaction (exclusion constraints and a trigger). The rule "a professional only performs services of their specialty" needs professionals, specialties and services in the same database. RF7, the most frequent query, must not wait on another service, hence the replicas.

| Alternative | Why rejected |
|---|---|
| One shared database | Couples every service and contradicts database-per-service |
| Appointments in the booking orchestrator, slots in the scheduler | Two sources of truth for one appointment; every transition (RF10–RF13) would need distributed coordination |
| Ask the catalog on every RF7 call instead of keeping replicas | Adds a broker round trip to the most frequent query and ties availability to the catalog being up |

**Cost.** Replicas are eventually consistent (normally sub-second); every event carries `aggregateVersion` and older versions are ignored. The booking saga cross-checks the catalog's authoritative reply, so a stale replica can only cause a rejected or retried booking, never an appointment with a wrong duration (I4).

### Communication: REST at the edge, RabbitMQ between services

**Decision.** The gateway forwards each route over REST to the service that owns it and strips client headers such as `X-Tenant-Id`; **every service validates the token again** and rebuilds the tenant context by itself. Between services there is only RabbitMQ: saga commands with their replies, one correlated query and domain events. A message caused by a database change is written to a transactional outbox in the same transaction and marked published only after the broker confirms it. Consumers record each message in an inbox in the same transaction as its effects (a duplicate is not applied twice), acknowledge after the commit, retry transient failures with back-off (2 s, 10 s, 30 s) and send the rest to dead-letter queues. Each service has its own broker user that can only write to its exchanges and read its queues, and the broker verifies the producer of every message.

**Why.** Isolation (I5) must not depend on the gateway being the only caller, and a message must never be lost between a commit and the broker nor applied twice.

| Alternative | Why rejected |
|---|---|
| Services trust a tenant header set by the gateway | Any internal caller could impersonate a clinic (I5) |
| The gateway signs its own internal token | MediCitas would issue and sign tokens, which the statement forbids |
| RabbitMQ request/reply from the gateway | An extra hop and reply correlation on every read; harder to map to HTTP semantics |
| Publish right after the commit, without an outbox | A crash between the commit and the publish loses the message |
| `nack` with requeue for retries | Hot loops on poison messages |

**Cost.** The token is verified twice per request (about 0.1 ms with cached keys); every database has outbox and inbox tables and a relay; events are not globally ordered, so consumers rely on versions or are order-insensitive.

### Sagas: booking, onboarding and user provisioning

**Decision.** Booking (RF9) is an orchestrated saga. The orchestrator first generates the appointment id (and the patient id for a new patient), then sends three commands in parallel: ensure the patient, validate the catalog and hold the slot. The hold inserts the appointment as `held` (it expires after 60 s), so the exclusion constraints already decide I1 and I2. When the three replies succeed and the duration and service version agree, the saga confirms (`held → booked`); any rejection or the 15 s deadline releases the hold. A missing reply is never treated as a failure: the command is re-sent with the same id. The HTTP request waits up to 8 s and then answers `202` with an operation resource. Rescheduling, cancellation and outcomes (RF10–RF13) are single local transactions in the scheduler. Onboarding (RF1) and user provisioning (RF2) are sagas because they change a MediCitas database and Keycloak: the database record is reserved first, Keycloak calls are made idempotent by looking the identity up before creating it, a failure compensates only what the same saga created, and temporary passwords are never stored.

**Why.** There is no transaction across services and Keycloak; the scheduler must stay the only authority on time; registering a patient is a valid fact by itself, so it is not compensated.

| Alternative | Why rejected |
|---|---|
| Two-phase commit across databases | Blocking and fragile, and Keycloak cannot take part |
| Choreography without an orchestrator | Harder to reason about compensation and to answer the HTTP request |
| Create the appointment directly as `booked` and cancel it on failure | Would publish `AppointmentCreated` for appointments that then disappear |
| Keycloak first, database record afterwards (RF1/RF2) | A crash leaves an orphan identity that MediCitas does not know about |

**Cost.** A slow participant turns a `201` into a `202` that the client polls. A crash before the Keycloak user exists cannot recover the temporary password: the saga compensates (`PROVISIONING_INTERRUPTED`) and the client retries.

### Data protection and audit

**Decision.** Each service database has an owner role used only by Flyway and a runtime login role that **owns nothing and has no table privileges**: every transaction runs `SET LOCAL ROLE` to an actor role chosen from the validated token. The actor roles follow the permission matrix (`clinic_admin`, `receptionist`, `professional`), plus `system` for message consumers and `worker` for cross-tenant background discovery, with grants per table and column. Restrictive RLS policies add the "own" rules: a professional only changes their own schedule and blocks, only reads and writes notes of their own appointments and only records outcomes. The platform administrator has no role in the application databases. The audit log (I6) is append-only in the engine: no runtime role has UPDATE, DELETE or TRUNCATE on it, and a trigger rejects them even for the owner. Clinical-note accesses are audited in the same transaction (if the audit insert fails, the access fails), including denied attempts; patient-contact accesses produce an outbox event that the scheduler appends once. All SQL uses bind parameters (`$1…$n`): dynamic filters append fixed fragments and push only values, sort fields come from fixed lists, and the tenant context is set with `set_config($1, $2, true)`.

**Why.** The statement asks for at least three database profiles aligned with the permission matrix and an audit log protected by the engine, not by convention. A code path that forgets `SET LOCAL ROLE` fails closed (`permission denied`) instead of open.

| Alternative | Why rejected |
|---|---|
| One runtime role per service | Not aligned with the matrix; a bug in the professional path could read the audit log |
| One login role and connection pool per actor profile | Same isolation as `SET LOCAL ROLE`, but three times the connection pools |

**Cost.** Grants and policies to maintain per table; the patient-contact audit is eventually consistent (normally sub-second).

### Availability cache (Redis)

**Decision.** Redis caches the RF7 answer of one professional × one service × one local date under a **versioned key**: `availability:v1:tenant:{t}:professional:{p}:service:{s}:date:{d}:version:{schedule}.{date}.{service}`. The three versions live in PostgreSQL and are bumped **in the same transaction** as every booking, release, cancellation, reschedule, schedule change or block. A read opens a `REPEATABLE READ` snapshot, reads the versions and asks for that exact key; on a miss it computes the slots from the same snapshot and stores them (TTL 300 s). After a commit the writer deletes the old keys, and the `AvailabilityChanged` event deletes them again, only to free memory. The cached value repeats tenant, professional, service, date and versions, and is discarded if they do not match the request. If Redis fails, the answer is computed from PostgreSQL (`X-Cache: BYPASS`). RF8 reuses the same entries.

**Why I8 always holds.** As soon as a booking commits, every new reader asks for a key with the new version, so the old entries are unreachable from that instant. A slow reader that stores an old value after the commit stores it under the old key, which nobody reads. Correctness depends only on the PostgreSQL commit, not on deletions, event order or clocks.

| Alternative | Why rejected |
|---|---|
| Delete the keys after the commit (alone) | A crash between the commit and the delete leaves a stale entry, and a slow reader can write the old value back after the delete |
| Invalidation by event (alone) | Not immediate: there is a window in which stale slots are served |
| Timestamps instead of versions | Clock skew and late events |
| TTL only | Stale by design |

**Cost.** Every request still reads three versions from PostgreSQL (sub-millisecond); old keys stay until their TTL. Measurement before and after: [`data/cache-report.md`](data/cache-report.md).

### Deployment and technology stack

**Decision.** One PostgreSQL container with seven databases instead of seven containers, so the stack fits in about 4 GB of RAM. The separation is still real (separate databases and login roles, no cross-database grants), and any database can move to its own server by changing a connection string. Node.js 24 with TypeScript, Express 5, `pg` **without an ORM**, `amqplib`, `redis`, `jose` for token validation, `zod` to validate every HTTP input and message, `pino` with redaction of tokens, passwords and contact data, Vitest and Flyway.

**Why no ORM.** Isolation levels, `set_config`, `SET LOCAL ROLE`, exclusion constraints and `EXPLAIN` are written explicitly, so the team always knows which isolation level is active and why, which an ORM would hide behind its defaults.

## Entity-relationship diagram

Each service owns one PostgreSQL database, so the model is drawn as one diagram per database. The diagrams are rendered from the DBML sources in [`erd/`](erd/) and show the deployed tables, columns, primary keys, unique keys and foreign keys. How to read them:

* **Composite foreign keys `(tenant_id, id)`** between tenant tables: a row can never point to a row of another clinic (I5).
* **Cross-database references are logical** and therefore not drawn.
* **Replicas**: `tenants` in every application database and the `catalog` tables in `medicitas_scheduler` are read replicas kept current by domain events.
* Row-Level Security policies, CHECK constraints, GiST exclusion constraints and triggers cannot be drawn in DBML; they are described in the column notes of each source file and in the invariant table below.

| Domain entity (statement) | Table | Database |
|---|---|---|
| Clinic | `tenants` (source of truth; replicated to the application databases) | `medicitas_tenant` |
| User, role | `users`, `roles`, `permissions`, `role_permissions` | `medicitas_user` |
| Patient | `patients` | `medicitas_user` |
| Service, professional | `specialties`, `services`, `professionals`, `professional_services` | `medicitas_catalog` |
| Working hours, agenda block | `weekly_schedule_blocks`, `calendar_blocks` (anchored by `professional_agendas`) | `medicitas_scheduler` |
| Appointment, clinical note, audit record | `appointments`, `clinical_notes`, `audit_log` | `medicitas_scheduler` |

### Scheduling core: `medicitas_scheduler` (scheduler-management)

Catalog and tenant replicas, professional agendas, availability versions (cache keys), appointments, clinical notes and the append-only audit log.

![ERD medicitas_scheduler](erd/Images/06-scheduler-management.png)

### Identity and patients: `medicitas_user` (user-management)

Clinic users with a single role, the role → permission matrix and the patients of each clinic.

![ERD medicitas_user](erd/Images/03-user-management.png)

### Catalog: `medicitas_catalog` (catalog-service-management)

Specialties, services (their duration defines the slot length) and professionals with the services they perform.

![ERD medicitas_catalog](erd/Images/05-catalog-service-management.png)

### Control plane: `medicitas_tenant` (tenant-management) and `medicitas_onboarding` (onboarding-orchestrator)

The clinics of the SaaS and the state of the onboarding saga (RF1).

![ERD medicitas_tenant](erd/Images/01-tenant-management.png)

![ERD medicitas_onboarding](erd/Images/02-onboarding-orchestrator.png)

### Saga state: `medicitas_user_orchestrator` and `medicitas_appointment_orchestrator`

State of the user provisioning sagas (RF2) and of the booking saga (RF9): one `saga_instances` row per operation and one `saga_steps` row per step.

![ERD medicitas_user_orchestrator](erd/Images/04-user-management-orchestrator.png)

![ERD medicitas_appointment_orchestrator](erd/Images/07-appointment-orchestrator.png)

### Reliability tables (present in every database)

Transactional outbox, consumer inbox and HTTP idempotency records; identical in the seven databases and without foreign keys.

![ERD reliability tables](erd/Images/00-reliability-tables.png)

**Normalization.** Every schema is in 3NF: each non-key attribute depends on the whole key and only on it (step-by-step justification, from 1NF to 3NF, in [`data/data-model.md`](data/data-model.md)). Deliberate denormalizations, each kept correct by the engine or by events: scheduler replicas of catalog and tenant data (RF7 must not call another service; I1–I4 are checked in one transaction), generated columns `appointments.starts_at/ends_at` and `patients.search_last_name/search_first_name` (index conditions under RLS), and availability versions (cache keys).

**Invariants enforced by PostgreSQL** (not only by the application):

| Invariant | Mechanism |
|---|---|
| I1, I2 | GiST exclusion constraints on `tstzrange [start, end)` per professional and per patient, for active appointments |
| I3 | Booking trigger checks weekly blocks and calendar blocks under a lock on the professional's agenda |
| I4 | The interval is computed from the service duration inside the transaction; a CHECK and a trigger reject any other length |
| I5 | `tenant_id` in every table, composite foreign keys, forced RLS policies |
| I6 | No UPDATE/DELETE/TRUNCATE grants on `audit_log`, plus an append-only trigger that applies even to the owner |
| I7, I8 | Cancellation/rescheduling and the availability version bump happen in the same transaction |

Data dictionary (generated from the catalog): [`data/data-dictionary.md`](data/data-dictionary.md). Seed: three clinics, several professionals each, appointments spread over past and future ([`data/seed-data.md`](data/seed-data.md)).

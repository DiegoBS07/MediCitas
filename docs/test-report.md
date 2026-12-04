# Test report

`npm test` runs the unit tests and then the integration tests against the running Compose stack (191 tests). The integration tests exercise the API through the gateway, create their own clinic per run and leave the demo clinics untouched.

| Suite | Location | Tests |
|---|---|--:|
| Unit (pure logic) | `shared-plane/*/tests`, `*/tests/unit` | 93 |
| Integration — appointment cycle and RF1–RF21 | `tests/acceptance/appointment-lifecycle.test.ts` | 17 |
| Integration — authentication and authorization (47 routes × 5 principals) | `tests/acceptance/authorization.test.ts` | 9 |
| Integration — tenant isolation (leak attempts, RLS, altered messages) | `tests/acceptance/tenant-isolation.test.ts` | 11 |
| Integration — availability cache | `tests/acceptance/availability-cache.test.ts` | 6 |
| Integration — audit log | `tests/acceptance/audit.test.ts` | 11 |
| Integration — invariants I1–I4 (API and engine) | `tests/acceptance/invariants.test.ts` | 9 |
| Integration — dependency failure and restart | `tests/acceptance/resilience.test.ts` | 4 |
| Contract — error model, idempotency, pagination, booking outcomes, message envelope | `tests/contract/contracts.test.ts` | 9 |
| Concurrency — race for the last slot | `tests/concurrency/last-slot-race.test.ts` | 9 |
| Integration — transactions: isolation, RLS context, deadlock/serialization retries | `tests/integration/shared-plane/database-transaction.test.ts` | 7 |
| Integration — messaging: retries, dead-letter, de-duplication | `tests/integration/shared-plane/messaging-reliability.test.ts` | 6 |

## Functional requirements → tests

| RF | Covered by |
|---|---|
| RF1 Onboard a clinic | `appointment-lifecycle` "RF1: the clinic is active…" (every run onboards its clinic through the API); unit `onboarding.test.ts`, `tenant-domain.test.ts` |
| RF2 Users: create, role, logical delete | `appointment-lifecycle` "RF2: changes a role, deactivates the user…"; unit `provisioning.test.ts`, `user-domain.test.ts` |
| RF3 Services catalog | `appointment-lifecycle` "RF3/RF4…"; `availability-cache` (duration change); `invariants` (I4); unit `catalog-domain.test.ts` |
| RF4 Professionals and their services | `appointment-lifecycle` "RF3/RF4…" |
| RF5 Weekly schedule, several blocks per day | `appointment-lifecycle` "RF5…" (split day, own schedule, `SCHEDULE_OVERLAP`); `authorization` (ownership) |
| RF6 Calendar blocks and conflicts | `appointment-lifecycle` "RF6…"; `invariants` (`SLOT_BLOCKED`); `availability-cache` |
| RF7 Availability of a professional | `appointment-lifecycle` "RF7…"; `availability-cache` |
| RF8 Availability by service and range | `appointment-lifecycle` "…RF8 finds the professional"; `contracts` (`DATE_RANGE_TOO_LARGE`) |
| RF9 Book | `appointment-lifecycle` "RF9…"; `contracts` (three outcomes, idempotency); `last-slot-race`; `resilience`; unit `booking-saga.test.ts` |
| RF10 Reschedule atomically | `appointment-lifecycle` "RF10…"; `last-slot-race` (reschedule race); `invariants` |
| RF11 Cancel with reason and author | `appointment-lifecycle` "RF11…"; `availability-cache`; `resilience` |
| RF12 Outcome after the start time | `appointment-lifecycle` "RF12…" (before → 422, after → 200) |
| RF13 State machine | `appointment-lifecycle` "RF13…"; unit `scheduler-domain.test.ts` |
| RF14 Patients | `appointment-lifecycle` (patient inside a booking); `audit` (contact update); `contracts` (idempotent registration); unit `user-domain.test.ts` |
| RF15 Clinical note by the appointment's professional | `appointment-lifecycle`; `audit` |
| RF16 Patient history | `appointment-lifecycle` "RF16…"; `tenant-isolation` |
| RF17 Delegated authentication and authorization | `authorization`; `contracts`; `resilience` (Keycloak down); unit `permissions.test.ts`, `tenant-context.test.ts` |
| RF18 Audit of notes and patient contact | `audit` "RF18…" |
| RF19 Audit log queries with filters | `audit` "RF19…" |
| RF20 Day agenda | `appointment-lifecycle` "RF20…" |
| RF21 Counts by status | `appointment-lifecycle` "RF21…" |

## Invariants → tests

| Invariant | Covered by |
|---|---|
| I1 No overlapping appointments per professional | `invariants` "I1…" (API 409 and engine `23P01`); `last-slot-race` (5 rounds, 10-way race, overlap count 0) |
| I2 No overlapping appointments per patient | `invariants` "I2…"; `last-slot-race` (patient race) |
| I3 Inside working hours, outside blocks | `invariants` "I3…" (API 422 codes and engine trigger) |
| I4 Duration defined by the service | `invariants` "I4…"; `appointment-lifecycle` |
| I5 No data reachable across clinics | `tenant-isolation` (foreign ids, manipulated parameters, injected headers, foreign cursors, foreign mutations, altered RabbitMQ messages, RLS); `authorization` |
| I6 Audit log not modifiable | `audit` "I6…" (every runtime role and the owner) |
| I7 Slot freed immediately | `availability-cache`; `appointment-lifecycle`; `resilience` (even with the broker down) |
| I8 Cache never contradicts the database | `availability-cache` (query → book → query; duplicated and out-of-order events; Redis down); `last-slot-race` |

Acceptance criteria of the statement: 1 → `docker compose up`; 2 → `appointment-lifecycle`; 3 → `authorization`; 4 → `tenant-isolation`; 5 → `availability-cache`; 6 → `last-slot-race`; 7 → `npm test`.

Measurements: indexes justified with execution plans ([`data/index-justification.md`](data/index-justification.md), `npm run evidence:explain`) and the availability cache before/after ([`data/cache-report.md`](data/cache-report.md), `npm run bench:cache`).

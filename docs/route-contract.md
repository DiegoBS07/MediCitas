# Route contract

Contract of the API gateway of the Stage 1 OLTP, the only public entry point (`http://localhost:8000/api/v1`). How to start the stack and obtain a token: [README](../README.md#reproducible-instructions).


## Conventions (every route)

* **JSON only** (`415` otherwise, body ≤ 64 KB → `413`); unknown body or query properties → `400 VALIDATION_FAILED` (this also blocks any injected `tenantId`).
* **Authentication:** `Authorization: Bearer <Keycloak access token>` on every `/api` route. Missing token → `401 AUTHENTICATION_REQUIRED`; invalid signature, issuer, audience or expiry → `401 TOKEN_INVALID`; valid token without the permission → `403 FORBIDDEN`. The clinic is **always** taken from the token.
* **Not found:** an id that does not exist in the caller's clinic (including ids of other clinics) → `404 RESOURCE_NOT_FOUND`; existence in another clinic is never revealed. Unknown route → `404 ROUTE_NOT_FOUND`; known path with another method → `405` with `Allow`.
* **Errors** are RFC 9457 `application/problem+json` with a stable `code` and the `correlationId`; `X-Correlation-Id` is echoed on every response.
* **Idempotency:** `Idempotency-Key` (16–64 chars) — the same key and body replays the original answer (`Idempotent-Replayed: true`); the same key with another body → `422 IDEMPOTENCY_KEY_REUSED`; missing where required → `400 IDEMPOTENCY_KEY_REQUIRED`.
* **Lists:** `{ data: [...], page: { limit, nextCursor } }`, keyset pagination with `limit` (1–100) and an opaque `cursor`.
* **Long-running operations** (sagas): `201`/`200` when finished within 8 s, otherwise `202 Accepted` with `Location` of an operation resource `{ operationId, status: running|completed|failed, result, error }`. A `202` is not a failure.
* **Dependencies down:** `503 DEPENDENCY_UNAVAILABLE` with `Retry-After`.

## Routes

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

## The three booking outcomes (`POST /appointments`)

| Outcome | Status | Code |
|---|---|---|
| Granted | `201` + `Location: /api/v1/appointments/{id}` | — |
| Slot already taken | `409` | `SLOT_TAKEN` (or `PATIENT_OVERLAP` when the patient is busy) |
| Invalid request | `400` / `422` / `404` | `VALIDATION_FAILED`, `IDEMPOTENCY_KEY_REQUIRED` / `OUTSIDE_WORKING_HOURS`, `SLOT_BLOCKED`, `SLOT_MISALIGNED`, `SLOT_IN_PAST`, `PROFESSIONAL_NOT_QUALIFIED`, `SERVICE_INACTIVE`, `PROFESSIONAL_INACTIVE`, `PATIENT_INACTIVE` / `RESOURCE_NOT_FOUND` |

# Control data set — manual derivation of the expected values

> Step 10.2 of the traceability plan (D10.3). Every value of `indicators.yaml` is derived here **by hand**, row by row, from the records written in `tests/fixtures/control/source/`, without running any ETL code. **Author:** implementation agent (Stage 10). **Cross-review:** Diego Bonilla Solano (I1), 2026-12-06, with no changes to the expected values. Before that, the agent compared every source record with sections 2–9, and every formula with section 6.8 of the decision, without finding differences.

## 1. Data and procedure

- **Clinics** (own UUIDs, unrelated to the OLTP seed):
  - C1 *Clínica Control Norte* (`90000000-0000-4000-8000-000000000001`, America/Costa_Rica);
  - C2 *Clínica Control Sur* (`…000000000002`, America/Costa_Rica);
  - C3 *Clínica Control Istmo* (`…000000000003`, America/Panama).
- **Catalog per clinic:** specialties *Medicina general* (GEN, general medicine) and *Pediatría* (PED, pediatrics); services *Consulta general* (GEN, 30 min) and *Control pediátrico* (PED, 20 min).
- **Professionals:**
  - C1: *Dra. Ana Control* (P11) and *Dr. Beto Control* (P12, PED). P11 is GEN and moves to PED on 2026-10-15 12:00 UTC (batch 2); batch 3 repeats the change;
  - C2: *Dr. Carlos Control* (P21, GEN) and *Dra. Diana Control* (P22, PED);
  - C3: *Dr. Ernesto Control* (P31, GEN) and *Dra. Fabiola Control* (P32, PED).
- **Hours.** Every appointment starts at 15:00 UTC: 09:00 in Costa Rica and 10:00 in Panama, the same local day. Every `created_at` is also at 15:00 UTC, so the lead time is always a whole number of days × 24 h.
- **Batches**, applied **one per run and in order**, each in its own publication:
  1. `fixture-20261101T000000Z-1`
  2. `fixture-20261102T000000Z-2`
  3. `fixture-20261103T000000Z-3`
- **Full period:** from 2026-09-01 to 2026-12-31. November has no scheduled appointments: it is the empty month.

The record and clinic names are in Spanish because they are the data shown on the dashboard; dates written `DD-MM` are in 2026.

## 2. Records per batch and their destination

### Batch 1 (19 appointments)

| Appointment | Clinic | Status | Destination |
|---|---|---|---|
| a101, a102, a103, a104 | C1 | attended, no_show, attended, cancelled | facts (inserted) |
| a105, a106, a109, a112 | C1 | booked | facts (inserted) |
| a113 | C1 | held | **deferred** (not a fact) |
| a114 | C1 | released | **out of scope** |
| a201, a202, a205, a206, a208 | C2 | attended, booked, no_show, cancelled, attended | facts (inserted) |
| a301, a302, a303, a304 | C3 | booked, booked, booked, cancelled | facts (inserted) |

Staging: read 19 = valid 17 + rejected 0 + deferred 1 + out of scope 1 + duplicate 0. Facts: 17 inserted.

### Batch 2 (23 lines)

| Appointment | Change | Destination |
|---|---|---|
| a105 | v2 attended | updated |
| a106 | v2 cancelled | updated |
| a107, a108 | new (P11, created on 20-10 and 25-10: **after** the specialty change) attended, no_show | inserted |
| a109 | v2 no_show | updated |
| a110 | new attended, **two identical lines** | 1 inserted + 1 duplicate |
| a202 | v2 rescheduled | updated |
| a203 | new booked, `rescheduled_from` = a202 | inserted |
| a207 | new booked | inserted |
| a209 | released | out of scope |
| a302 | v2 cancelled | updated |
| a305 | held | deferred |
| a901 … a910 | one broken rule each (§4) | **quarantine** |

Staging: read 23 = valid 10 + rejected 10 + deferred 1 + out of scope 1 + duplicate 1. Facts: 5 inserted (a107, a108, a110, a203, a207) and 5 updated (a105, a106, a109, a202, a302).

### Batch 3 (5 appointments)

| Appointment | Change | Destination |
|---|---|---|
| a106 | **v1 booked** (the batch 1 version), when the fact already has `applied_version` 2 | R11 `STALE_VERSION` to quarantine; the fact **stays cancelled** |
| a110 | v2 resent (same version) | already applied (overlap): nothing changes |
| a111 | new booked (P11, created on 03-11) | inserted |
| a203 | v2 rescheduled | updated |
| a204 | new booked, `rescheduled_from` = a203 | inserted |

Staging: read 5 = valid 5. Facts: 2 inserted, 1 updated, 1 already applied, 1 stale (R11).

**Total facts:** 17 + 5 + 2 = **24** (C1 12, C2 8, C3 4).

## 3. Final state of each fact

Lead time = days between `created_at` and `starts_at` (× 24 = hours).

| Appointment | Clinic | Professional | Service | Month | Final status | Days | Professional's specialty (SCD2) |
|---|---|---|---|---|---|---|---|
| a101 | C1 | P11 Ana | Consulta general | 2026-09 | attended | 5 (05-09→10-09) | Medicina general |
| a102 | C1 | P11 Ana | Consulta general | 2026-09 | no_show | 10 (02-09→12-09) | Medicina general |
| a103 | C1 | P12 Beto | Control pediátrico | 2026-09 | attended | 2 (13-09→15-09) | Pediatría |
| a104 | C1 | P12 Beto | Control pediátrico | 2026-09 | cancelled | 10 (08-09→18-09) | Pediatría |
| a105 | C1 | P11 Ana | Consulta general | 2026-10 | attended | 15 (05-10→20-10) | Medicina general |
| a106 | C1 | P11 Ana | Consulta general | 2026-10 | cancelled | 14 (08-10→22-10) | Medicina general |
| a107 | C1 | P11 Ana | Control pediátrico | 2026-10 | attended | 8 (20-10→28-10) | **Pediatría** |
| a108 | C1 | P11 Ana | Control pediátrico | 2026-10 | no_show | 5 (25-10→30-10) | **Pediatría** |
| a109 | C1 | P12 Beto | Control pediátrico | 2026-10 | no_show | 4 (10-10→14-10) | Pediatría |
| a110 | C1 | P12 Beto | Control pediátrico | 2026-10 | attended | 10 (06-10→16-10) | Pediatría |
| a111 | C1 | P11 Ana | Consulta general | 2026-12 | booked | 30 (03-11→03-12) | **Pediatría** |
| a112 | C1 | P12 Beto | Control pediátrico | 2026-12 | booked | 10 (25-11→05-12) | Pediatría |
| a201 | C2 | P21 Carlos | Consulta general | 2026-09 | attended | 10 (10-09→20-09) | Medicina general |
| a202 | C2 | P21 Carlos | Consulta general | 2026-10 | rescheduled | 10 (25-09→05-10) | Medicina general |
| a203 | C2 | P21 Carlos | Consulta general | 2026-10 | rescheduled | 11 (01-10→12-10) | Medicina general |
| a204 | C2 | P21 Carlos | Consulta general | 2026-12 | booked | 61 (10-10→10-12: 31 + 30) | Medicina general |
| a205 | C2 | P22 Diana | Control pediátrico | 2026-10 | no_show | 7 (01-10→08-10) | Pediatría |
| a206 | C2 | P22 Diana | Control pediátrico | 2026-10 | cancelled | 6 (03-10→09-10) | Pediatría |
| a207 | C2 | P22 Diana | Control pediátrico | 2026-12 | booked | 44 (01-11→15-12: 30 + 14) | Pediatría |
| a208 | C2 | P21 Carlos | Control pediátrico | 2026-09 | attended | 5 (20-09→25-09) | Medicina general |
| a301 | C3 | P31 Ernesto | Consulta general | 2026-10 | booked | 5 (05-10→10-10) | Medicina general |
| a302 | C3 | P31 Ernesto | Consulta general | 2026-10 | cancelled | 10 (01-10→11-10) | Medicina general |
| a303 | C3 | P32 Fabiola | Control pediátrico | 2026-12 | booked | 30 (01-11→01-12) | Pediatría |
| a304 | C3 | P32 Fabiola | Control pediátrico | 2026-09 | cancelled | 2 (28-09→30-09) | Pediatría |

## 4. Quarantine (batch 2: R01–R10; batch 3: R11)

| Record | Rule | Reason | Why |
|---|---|---|---|
| a901 | R01 | `CORRUPT_RECORD` | Truncated JSON line |
| a902 | R02 | `MISSING_REQUIRED_FIELD` | `status` null |
| a903 | R03 | `INVALID_UUID` | `professional_id` = `not-a-uuid` |
| a904 | R04 | `INVALID_TIMESTAMP` | `starts_at` without an offset |
| a905 | R05 | `INVALID_INTERVAL` | `ends_at` = `starts_at` |
| a906 | R06 | `UNKNOWN_STATUS` | `status` = `pending` |
| a907 | R07 | `INVALID_VERSION` | `version` = 0 |
| a908 | R08 | `INCONSISTENT_CANCELLATION` | `cancelled` without `cancelled_at` |
| a909 | R09 | `INCONSISTENT_OUTCOME` | `attended` without `outcome_recorded_at` |
| a910 | R10 | `UNRESOLVABLE_CLINIC` | `tenant_id` `…000000000099` with no clinic in the batch or in the warehouse |
| a106 (batch 3) | R11 | `STALE_VERSION` | Version 1 < `applied_version` 2 |

Each invalid record breaks **a single** rule: the rest of its fields are valid. In a904, the unconvertible start leaves R05 unevaluated (comparison with NULL).

## 5. Formulas (section 6.8 of the decision)

- **a** = count by status and month.
- **b** = no-shows / (attended + no-shows); no denominator → NULL ("Sin datos", no data).
- **c** = cancelled / (booked + attended + no-shows + cancelled); rescheduled appointments do not enter the denominator.
- **d** = average lead time in hours, without the rescheduled appointments.

## 6. Indicators per clinic (full period)

### C1 — Clínica Control Norte (12 facts)

- By status: attended a101, a103, a105, a107, a110 = **5**; no-shows a102, a108, a109 = **3**; cancelled a104, a106 = **2**; booked a111, a112 = **2**; rescheduled **0**.
- **a** by month:
  - 2026-09: Atendida 2 (a101, a103), Ausente 1 (a102), Cancelada 1 (a104);
  - 2026-10: Atendida 3 (a105, a107, a110), Ausente 2 (a108, a109), Cancelada 1 (a106);
  - 2026-12: Reservada 2 (a111, a112).
- **b** = 3 / (5 + 3) = **0.375**.
- **c** = 2 / (2 + 5 + 3 + 2) = 2 / 12 = **0.166667**.
- **d** = (5 + 10 + 2 + 10 + 15 + 14 + 8 + 5 + 4 + 10 + 30 + 10) = 123 days / 12 = 10.25 days = **246.0 h**.

| Breakdown | Facts | Attended | No-shows | Cancelled | Booked | b | c | d (h) |
|---|---|---|---|---|---|---|---|---|
| Dra. Ana Control (a101, a102, a105, a106, a107, a108, a111) | 7 | 3 | 2 | 1 | 1 | 2/5 = 0.4 | 1/7 = 0.142857 | 87 d × 24 / 7 = 298.285714 |
| Dr. Beto Control (a103, a104, a109, a110, a112) | 5 | 2 | 1 | 1 | 1 | 1/3 = 0.333333 | 1/5 = 0.2 | 36 d × 24 / 5 = 172.8 |
| Consulta general (a101, a102, a105, a106, a111) | 5 | 2 | 1 | 1 | 1 | 1/3 = 0.333333 | 1/5 = 0.2 | 74 d × 24 / 5 = 355.2 |
| Control pediátrico (a103, a104, a107, a108, a109, a110, a112) | 7 | 3 | 2 | 1 | 1 | 2/5 = 0.4 | 1/7 = 0.142857 | 49 d × 24 / 7 = 168.0 |

Day sums: Ana 5 + 10 + 15 + 14 + 8 + 5 + 30 = 87; Beto 2 + 10 + 4 + 10 + 10 = 36; Consulta 5 + 10 + 15 + 14 + 30 = 74; Control 2 + 10 + 8 + 5 + 4 + 10 + 10 = 49.

### C2 — Clínica Control Sur (8 facts)

- By status: attended a201, a208 = **2**; no-shows a205 = **1**; cancelled a206 = **1**; booked a204, a207 = **2**; rescheduled a202, a203 = **2**.
- **a** by month:
  - 2026-09: Atendida 2;
  - 2026-10: Reprogramada 2, Ausente 1, Cancelada 1;
  - 2026-12: Reservada 2.
- **b** = 1 / (2 + 1) = **0.333333**.
- **c** = 1 / (2 + 2 + 1 + 1) = 1 / 6 = **0.166667**: a202 and a203 do not enter.
- **d** = without a202 and a203: 10 + 61 + 7 + 6 + 44 + 5 = 133 days / 6 = **532.0 h**.

| Breakdown | Facts | Attended | No-shows | Cancelled | Booked | Rescheduled | b | c | d (h) |
|---|---|---|---|---|---|---|---|---|---|
| Dr. Carlos Control (a201, a202, a203, a204, a208) | 5 | 2 | 0 | 0 | 1 | 2 | 0/2 = 0.0 | 0/3 = 0.0 | (10 + 61 + 5) × 24 / 3 = 608.0 |
| Dra. Diana Control (a205, a206, a207) | 3 | 0 | 1 | 1 | 1 | 0 | 1/1 = 1.0 | 1/3 = 0.333333 | (7 + 6 + 44) × 24 / 3 = 456.0 |
| Consulta general (a201, a202, a203, a204) | 4 | 1 | 0 | 0 | 1 | 2 | 0/1 = 0.0 | 0/2 = 0.0 | (10 + 61) × 24 / 2 = 852.0 |
| Control pediátrico (a205, a206, a207, a208) | 4 | 1 | 1 | 1 | 1 | 0 | 1/2 = 0.5 | 1/4 = 0.25 | (7 + 6 + 44 + 5) × 24 / 4 = 372.0 |

### C3 — Clínica Control Istmo (4 facts): the group with a null denominator

- By status: booked a301, a303 = **2**; cancelled a302, a304 = **2**; no outcomes.
- **a** by month:
  - 2026-09: Cancelada 1 (a304);
  - 2026-10: Reservada 1 (a301), Cancelada 1 (a302);
  - 2026-12: Reservada 1 (a303).
- **b** = 0 / (0 + 0) → **NULL (Sin datos)**.
- **c** = 2 / (2 + 0 + 0 + 2) = **0.5**.
- **d** = (5 + 10 + 30 + 2) = 47 days / 4 = **282.0 h**.

| Breakdown | Facts | b | c | d (h) |
|---|---|---|---|---|
| Dr. Ernesto Control / Consulta general (a301, a302) | 2 | NULL | 1/2 = 0.5 | (5 + 10) × 24 / 2 = 180.0 |
| Dra. Fabiola Control / Control pediátrico (a303, a304) | 2 | NULL | 1/2 = 0.5 | (30 + 2) × 24 / 2 = 384.0 |

The status labels of indicator a (Reservada, Atendida, Ausente, Cancelada, Reprogramada) are those of `dim_appointment_status`, which the queries return.

## 7. Empty period

From 2026-11-01 to 2026-11-30 no clinic has scheduled appointments: the four queries return **zero rows** (the dashboard shows "Sin datos").

## 8. SCD2 of `dim_professional` (P11, Dra. Ana Control)

| Version | `valid_from_utc` | `valid_to_utc` | Specialty | Current |
|---|---|---|---|---|
| 1 | 0001-01-01 00:00:00 | 2026-10-15 12:00:00 | Medicina general | no |
| 2 | 2026-10-15 12:00:00 | 9999-12-31 00:00:00 | Pediatría | yes |

- Association by the appointment's creation (D04.7):
  - created before the change → version 1 (*Medicina general*): a101 (05-09), a102 (02-09), a105 (05-10), a106 (08-10);
  - created after it → version 2 (*Pediatría*): a107 (20-10), a108 (25-10), a111 (03-11).
- **a105 and a106 change status in batch 2 and keep version 1.** Repeating the change in batch 3 (version 3, same specialty) **does not create another version**. The other 5 professionals have a single version.

## 9. Reschedules (C2)

Chain a202 → a203 → a204:

| Appointment | `rescheduled_from` | `rescheduled_to` | Status |
|---|---|---|---|
| a202 | — | a203 | rescheduled |
| a203 | a202 | a204 | rescheduled |
| a204 | a203 | — | booked |

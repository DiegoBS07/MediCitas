# Conjunto de control — derivación manual de los valores esperados

> Paso 10.2 de la trazabilidad (D10.3). Todos los valores de `indicators.yaml` se derivan aquí **a mano**, fila por fila, desde los registros escritos en `tests/fixtures/control/source/`, sin ejecutar código del ETL. **Autor:** agente de implementación (Etapa 10). **Revisión cruzada:** Diego Bonilla Solano (I1), 2026-12-06, sin cambios en los valores esperados. Antes, el agente comparó cada registro de las fuentes con las secciones 2–9, y cada fórmula con la sección 6.8 de la decisión, sin encontrar diferencias.

## 1. Datos y procedimiento

- **Clínicas** (UUID propios, sin relación con la semilla del OLTP):
  - C1 *Clínica Control Norte* (`90000000-0000-4000-8000-000000000001`, America/Costa_Rica);
  - C2 *Clínica Control Sur* (`…000000000002`, America/Costa_Rica);
  - C3 *Clínica Control Istmo* (`…000000000003`, America/Panama).
- **Catálogo por clínica:** especialidades *Medicina general* (GEN) y *Pediatría* (PED); servicios *Consulta general* (GEN, 30 min) y *Control pediátrico* (PED, 20 min).
- **Profesionales:**
  - C1: *Dra. Ana Control* (P11) y *Dr. Beto Control* (P12, PED). P11 es GEN y pasa a PED el 2026-10-15 12:00 UTC (lote 2); el lote 3 repite el cambio;
  - C2: *Dr. Carlos Control* (P21, GEN) y *Dra. Diana Control* (P22, PED);
  - C3: *Dr. Ernesto Control* (P31, GEN) y *Dra. Fabiola Control* (P32, PED).
- **Horas.** Todas las citas empiezan a las 15:00 UTC: 09:00 en Costa Rica y 10:00 en Panamá, el mismo día local. Toda `created_at` es también a las 15:00 UTC, así que la anticipación es siempre un número entero de días × 24 h.
- **Lotes**, aplicados **uno por corrida y en orden**, cada uno en su propia publicación:
  1. `fixture-20261101T000000Z-1`
  2. `fixture-20261102T000000Z-2`
  3. `fixture-20261103T000000Z-3`
- **Periodo completo:** del 2026-09-01 al 2026-12-31. Noviembre no tiene citas programadas: es el mes vacío.

## 2. Registros por lote y su destino

### Lote 1 (19 citas)

| Cita | Clínica | Estado | Destino |
|---|---|---|---|
| a101, a102, a103, a104 | C1 | attended, no_show, attended, cancelled | hechos (insertados) |
| a105, a106, a109, a112 | C1 | booked | hechos (insertados) |
| a113 | C1 | held | **diferida** (no es hecho) |
| a114 | C1 | released | **fuera de alcance** |
| a201, a202, a205, a206, a208 | C2 | attended, booked, no_show, cancelled, attended | hechos (insertados) |
| a301, a302, a303, a304 | C3 | booked, booked, booked, cancelled | hechos (insertados) |

Staging: leídas 19 = válidas 17 + rechazadas 0 + diferidas 1 + fuera de alcance 1 + duplicadas 0. Hechos: 17 insertados.

### Lote 2 (23 líneas)

| Cita | Cambio | Destino |
|---|---|---|
| a105 | v2 attended | actualizada |
| a106 | v2 cancelled | actualizada |
| a107, a108 | nuevas (P11, creadas el 20-10 y el 25-10: **después** del cambio de especialidad) attended, no_show | insertadas |
| a109 | v2 no_show | actualizada |
| a110 | nueva attended, **dos líneas idénticas** | 1 insertada + 1 duplicada |
| a202 | v2 rescheduled | actualizada |
| a203 | nueva booked, `rescheduled_from` = a202 | insertada |
| a207 | nueva booked | insertada |
| a209 | released | fuera de alcance |
| a302 | v2 cancelled | actualizada |
| a305 | held | diferida |
| a901 … a910 | una regla inválida cada una (§4) | **cuarentena** |

Staging: leídas 23 = válidas 10 + rechazadas 10 + diferidas 1 + fuera de alcance 1 + duplicadas 1. Hechos: 5 insertados (a107, a108, a110, a203, a207) y 5 actualizados (a105, a106, a109, a202, a302).

### Lote 3 (5 citas)

| Cita | Cambio | Destino |
|---|---|---|
| a106 | **v1 booked** (la versión del lote 1), cuando el hecho ya tiene `applied_version` 2 | R11 `STALE_VERSION` a cuarentena; el hecho **sigue cancelled** |
| a110 | v2 reenviada (misma versión) | ya aplicada (solape): no cambia nada |
| a111 | nueva booked (P11, creada el 03-11) | insertada |
| a203 | v2 rescheduled | actualizada |
| a204 | nueva booked, `rescheduled_from` = a203 | insertada |

Staging: leídas 5 = válidas 5. Hechos: 2 insertados, 1 actualizado, 1 ya aplicado, 1 atrasado (R11).

**Total de hechos:** 17 + 5 + 2 = **24** (C1 12, C2 8, C3 4).

## 3. Estado final de cada hecho

Anticipación = días entre `created_at` y `starts_at` (× 24 = horas).

| Cita | Clínica | Profesional | Servicio | Mes | Estado final | Días | Especialidad del profesional (SCD2) |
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

## 4. Cuarentena (lote 2: R01–R10; lote 3: R11)

| Registro | Regla | Motivo | Por qué |
|---|---|---|---|
| a901 | R01 | `CORRUPT_RECORD` | Línea JSON truncada |
| a902 | R02 | `MISSING_REQUIRED_FIELD` | `status` nulo |
| a903 | R03 | `INVALID_UUID` | `professional_id` = `not-a-uuid` |
| a904 | R04 | `INVALID_TIMESTAMP` | `starts_at` sin offset |
| a905 | R05 | `INVALID_INTERVAL` | `ends_at` = `starts_at` |
| a906 | R06 | `UNKNOWN_STATUS` | `status` = `pending` |
| a907 | R07 | `INVALID_VERSION` | `version` = 0 |
| a908 | R08 | `INCONSISTENT_CANCELLATION` | `cancelled` sin `cancelled_at` |
| a909 | R09 | `INCONSISTENT_OUTCOME` | `attended` sin `outcome_recorded_at` |
| a910 | R10 | `UNRESOLVABLE_CLINIC` | `tenant_id` `…000000000099` sin clínica en el lote ni en el warehouse |
| a106 (lote 3) | R11 | `STALE_VERSION` | Versión 1 < `applied_version` 2 |

Cada registro inválido rompe **una sola** regla: el resto de sus campos es válido. En a904, el inicio no convertible deja R05 sin evaluar (comparación con NULL).

## 5. Fórmulas (sección 6.8 de la decisión)

- **a** = conteo por estado y mes.
- **b** = ausentes / (atendidas + ausentes); sin denominador → NULL ("Sin datos").
- **c** = canceladas / (reservadas + atendidas + ausentes + canceladas); las reprogramadas no entran al denominador.
- **d** = promedio de la anticipación en horas, sin las reprogramadas.

## 6. Indicadores por clínica (periodo completo)

### C1 — Clínica Control Norte (12 hechos)

- Por estado: atendidas a101, a103, a105, a107, a110 = **5**; ausentes a102, a108, a109 = **3**; canceladas a104, a106 = **2**; reservadas a111, a112 = **2**; reprogramadas **0**.
- **a** por mes:
  - 2026-09: Atendida 2 (a101, a103), Ausente 1 (a102), Cancelada 1 (a104);
  - 2026-10: Atendida 3 (a105, a107, a110), Ausente 2 (a108, a109), Cancelada 1 (a106);
  - 2026-12: Reservada 2 (a111, a112).
- **b** = 3 / (5 + 3) = **0,375**.
- **c** = 2 / (2 + 5 + 3 + 2) = 2 / 12 = **0,166667**.
- **d** = (5 + 10 + 2 + 10 + 15 + 14 + 8 + 5 + 4 + 10 + 30 + 10) = 123 días / 12 = 10,25 días = **246,0 h**.

| Desglose | Hechos | Atendidas | Ausentes | Canceladas | Reservadas | b | c | d (h) |
|---|---|---|---|---|---|---|---|---|
| Dra. Ana Control (a101, a102, a105, a106, a107, a108, a111) | 7 | 3 | 2 | 1 | 1 | 2/5 = 0,4 | 1/7 = 0,142857 | 87 d × 24 / 7 = 298,285714 |
| Dr. Beto Control (a103, a104, a109, a110, a112) | 5 | 2 | 1 | 1 | 1 | 1/3 = 0,333333 | 1/5 = 0,2 | 36 d × 24 / 5 = 172,8 |
| Consulta general (a101, a102, a105, a106, a111) | 5 | 2 | 1 | 1 | 1 | 1/3 = 0,333333 | 1/5 = 0,2 | 74 d × 24 / 5 = 355,2 |
| Control pediátrico (a103, a104, a107, a108, a109, a110, a112) | 7 | 3 | 2 | 1 | 1 | 2/5 = 0,4 | 1/7 = 0,142857 | 49 d × 24 / 7 = 168,0 |

Sumas de días: Ana 5 + 10 + 15 + 14 + 8 + 5 + 30 = 87; Beto 2 + 10 + 4 + 10 + 10 = 36; Consulta 5 + 10 + 15 + 14 + 30 = 74; Control 2 + 10 + 8 + 5 + 4 + 10 + 10 = 49.

### C2 — Clínica Control Sur (8 hechos)

- Por estado: atendidas a201, a208 = **2**; ausentes a205 = **1**; canceladas a206 = **1**; reservadas a204, a207 = **2**; reprogramadas a202, a203 = **2**.
- **a** por mes:
  - 2026-09: Atendida 2;
  - 2026-10: Reprogramada 2, Ausente 1, Cancelada 1;
  - 2026-12: Reservada 2.
- **b** = 1 / (2 + 1) = **0,333333**.
- **c** = 1 / (2 + 2 + 1 + 1) = 1 / 6 = **0,166667**: a202 y a203 no entran.
- **d** = sin a202 ni a203: 10 + 61 + 7 + 6 + 44 + 5 = 133 días / 6 = **532,0 h**.

| Desglose | Hechos | Atendidas | Ausentes | Canceladas | Reservadas | Reprogramadas | b | c | d (h) |
|---|---|---|---|---|---|---|---|---|---|
| Dr. Carlos Control (a201, a202, a203, a204, a208) | 5 | 2 | 0 | 0 | 1 | 2 | 0/2 = 0,0 | 0/3 = 0,0 | (10 + 61 + 5) × 24 / 3 = 608,0 |
| Dra. Diana Control (a205, a206, a207) | 3 | 0 | 1 | 1 | 1 | 0 | 1/1 = 1,0 | 1/3 = 0,333333 | (7 + 6 + 44) × 24 / 3 = 456,0 |
| Consulta general (a201, a202, a203, a204) | 4 | 1 | 0 | 0 | 1 | 2 | 0/1 = 0,0 | 0/2 = 0,0 | (10 + 61) × 24 / 2 = 852,0 |
| Control pediátrico (a205, a206, a207, a208) | 4 | 1 | 1 | 1 | 1 | 0 | 1/2 = 0,5 | 1/4 = 0,25 | (7 + 6 + 44 + 5) × 24 / 4 = 372,0 |

### C3 — Clínica Control Istmo (4 hechos): el grupo con denominador nulo

- Por estado: reservadas a301, a303 = **2**; canceladas a302, a304 = **2**; sin desenlaces.
- **a** por mes:
  - 2026-09: Cancelada 1 (a304);
  - 2026-10: Reservada 1 (a301), Cancelada 1 (a302);
  - 2026-12: Reservada 1 (a303).
- **b** = 0 / (0 + 0) → **NULL (Sin datos)**.
- **c** = 2 / (2 + 0 + 0 + 2) = **0,5**.
- **d** = (5 + 10 + 30 + 2) = 47 días / 4 = **282,0 h**.

| Desglose | Hechos | b | c | d (h) |
|---|---|---|---|---|
| Dr. Ernesto Control / Consulta general (a301, a302) | 2 | NULL | 1/2 = 0,5 | (5 + 10) × 24 / 2 = 180,0 |
| Dra. Fabiola Control / Control pediátrico (a303, a304) | 2 | NULL | 1/2 = 0,5 | (30 + 2) × 24 / 2 = 384,0 |

## 7. Periodo vacío

Del 2026-11-01 al 2026-11-30 ninguna clínica tiene citas programadas: las cuatro consultas devuelven **cero filas** (el dashboard muestra "Sin datos").

## 8. SCD2 de `dim_professional` (P11, Dra. Ana Control)

| Versión | `valid_from_utc` | `valid_to_utc` | Especialidad | Vigente |
|---|---|---|---|---|
| 1 | 0001-01-01 00:00:00 | 2026-10-15 12:00:00 | Medicina general | no |
| 2 | 2026-10-15 12:00:00 | 9999-12-31 00:00:00 | Pediatría | sí |

- Asociación por la creación de la cita (D04.7):
  - creadas antes del cambio → versión 1 (*Medicina general*): a101 (05-09), a102 (02-09), a105 (05-10), a106 (08-10);
  - creadas después → versión 2 (*Pediatría*): a107 (20-10), a108 (25-10), a111 (03-11).
- **a105 y a106 cambian de estado en el lote 2 y conservan la versión 1.** La repetición del cambio en el lote 3 (versión 3, misma especialidad) **no crea otra versión**. Los otros 5 profesionales tienen una sola versión.

## 9. Reprogramación (C2)

Cadena a202 → a203 → a204:

| Cita | `rescheduled_from` | `rescheduled_to` | Estado |
|---|---|---|---|
| a202 | — | a203 | rescheduled |
| a203 | a202 | a204 | rescheduled |
| a204 | a203 | — | booked |

# Indicators and dashboard

The four indicators have **a single definition** that exists in two places checked against each other: versioned Spark SQL queries (`analytics-plane/sql/indicators/`) and metrics of the `v_appointment_analytics` dataset in Superset. The test `test_dashboard_metrics_equal_the_versioned_indicator_queries` runs both for a clinic and requires the same result, and the CA6 test compares the queries with values derived by hand from the control data set.

## 1. Formulas

All of them are computed over `medicitas_dw.v_appointment_analytics` (the fact with its labels, protected by the gate), per clinic and per **period of scheduled care** (local date of `scheduled_start`), with an optional breakdown by professional or service.

| # | Indicator | Formula | Unit | What it represents |
|---|---|---|---|---|
| a | Appointments by status and period | `COUNT(*)` by `status_code` and month of care | appointments | Volume of appointments scheduled in the period according to their current status. "Reprogramada" (rescheduled) is a status of its own: the original appointment stays rescheduled and the new one counts separately in its own month |
| b | No-show rate | `SUM(is_no_show) / NULLIF(SUM(is_attended) + SUM(is_no_show), 0)` | % | Of the appointments with a recorded outcome, the fraction that did not show up. Booked appointments without an outcome and cancelled ones are not included |
| c | Cancellation rate | `SUM(is_cancelled) / NULLIF(SUM(is_booked) + SUM(is_attended) + SUM(is_no_show) + SUM(is_cancelled), 0)` | % | Of the appointments scheduled in the period, the fraction that was cancelled. Excludes rescheduled ones, which are neither a cancellation nor a live appointment |
| d | Average lead time | `AVG(lead_time_hours)` with `status_code <> 'rescheduled'` | hours | Mean time between the creation of the appointment and its scheduled start. An appointment born from a reschedule uses its own `created_at` |

**Null denominator.** `NULLIF(…, 0)` turns a zero denominator into `NULL`: the indicator does not exist for that group (for example, a clinic without outcomes in the period) and the dashboard shows "Sin datos" ("no data"), never a misleading 0 %.

**Ratio of sums.** The rates are recomputed as the sum of numerators over the sum of denominators for any combination of filters. Already computed rates are never averaged, which would give a group of 2 appointments the same weight as one of 200.

## 2. Versioned queries

| File | Output columns |
|---|---|
| `a_citas_por_estado.sql` | `periodo` (month of care), `desglose` (breakdown), `estado` (status), `citas` (appointments) |
| `b_tasa_ausentismo.sql` | `desglose`, `ausentes` (no-shows), `denominador`, `tasa_ausentismo` (no-show rate) |
| `c_tasa_cancelacion.sql` | `desglose`, `canceladas` (cancelled), `denominador`, `tasa_cancelacion` (cancellation rate) |
| `d_anticipacion_promedio.sql` | `desglose`, `citas`, `anticipacion_promedio_horas` (average lead time in hours) |

The file and column names are in Spanish because they are the labels the dashboard shows.

Markers: `:warehouse` (database of the execution space, never from the user), `:tenant_id` (UUID), `:period_from`, `:period_to` (`YYYY-MM-DD`, both included) and `:breakdown` (allow-list: `none`, `professional` or `service`, translated into a fixed column). Before running anything, `run_indicator` strictly validates every value: lowercase UUID, real dates in order and a breakdown from the list; an injection attempt is rejected without querying.

Besides the `scheduled_date` range, each query filters the partition column: `scheduled_month BETWEEN date_format(:period_from, 'yyyy-MM') AND date_format(:period_to, 'yyyy-MM')`. The predicate does not change the result (both values derive from the same local instant), but it makes Spark read only the months of the period instead of every partition of the fact ([performance report](performance-report.md#9-applied-finding-pruning-in-the-indicator-queries)).

Run in the `analytics-tests` container, which mounts `sql/indicators/` (one JSON line per row):

```bash
docker compose run --rm analytics-tests python -m medicitas_analytics.jobs.run_indicator --indicator b \
  --tenant-id 10000000-0000-4000-8000-000000000001 \
  --period-from 2026-10-01 --period-to 2026-12-31 --breakdown professional [--env main|test|perf]
```

## 3. "Indicadores de citas" dashboard

Superset (`http://127.0.0.1:8088`), provisioned automatically on every start from the versioned export `analytics-plane/superset/bundle/medicitas/`. The dashboard labels are in Spanish, the language of the clinics' users.

| Element | Content |
|---|---|
| Última carga completada (last completed load) | Per clinic: instant and publication (`v_load_status`) |
| Note | The dashboard is not real time; "Sin datos" means there is no denominator; the period is the date of scheduled care in local time; the professional's specialty is the one they had when the appointment was booked |
| a. Citas por estado y mes de atención | Stacked bars by status |
| b. Tasa de ausentismo, c. Tasa de cancelación | Percentage |
| d. Anticipación promedio | Hours |
| Desglose por profesional, Desglose por servicio | Tables with the four indicators |
| Native filters | Clinic, Period of scheduled care, Professional, Service, Specialty |

The clinic filter is a convenience of the dashboard, not the authorization: for a clinic account its options are already restricted by the RLS to its own clinic ([security](security.md)). The **Operación del pipeline** dashboard (runs, counts and status, over `v_pipeline_operations`) is for administrators only.

After every publication in `main`, the `invalidate_superset_cache` task updates the exposed datasets; that changes their `changed_on`, which is part of the charts' cache key, so the next query is recomputed with the new data. While the gate is closed, the charts show the gate's message and the error is not cached.

## 4. Limitations

- **Batch, not real time.** The indicators reflect the last publication (at most one hour late with the DAG active); the last-load card shows it.
- **Current status, not history.** The fact is an accumulating snapshot: an appointment cancelled after being booked counts only as cancelled. Indicator a describes today's status of the period's appointments, not how many were booked at a past date.
- **Period by date of care.** An appointment booked in October for December counts in December. Booked future appointments appear in months that have not happened yet.
- **No-shows only with a recorded outcome.** A past appointment without a recorded outcome stays booked and does not enter the denominator of b.
- **Historical specialty.** The breakdown uses the specialty the professional had when the appointment was created; if the scheduler received a specialty change late, the appointment keeps the previous version.
- **`held` and `released` are not appointments.** A temporary hold that expired or was released never reaches the fact; each run's reconciliation counts them separately.
- **Superset does not prune partitions.** The dashboard's period filter filters by `scheduled_date` and not by the partition column; adding the month predicate would require Jinja templates, which are disabled so that a clinic account cannot inject SQL. With the volume of `main` it is not noticeable; with large volumes every chart would read every partition.

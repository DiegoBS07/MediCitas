# Data dictionary

Columns of every table of the analytics layer. The definitions live in `analytics-plane/sql/ddl/` (catalog) and `analytics-plane/bootstrap/control/migrations/` (control), and are mirrored in the schemas of `medicitas_analytics/domain/`; `tests/unit/test_staging_schemas.py` and `tests/unit/test_warehouse_model.py` check that both definitions match column by column.

Conventions:
- Database names carry the space suffix: `medicitas_dw` (`main`), `medicitas_dw_test`, `medicitas_dw_perf`; the same for `medicitas_stage` and `medicitas_meta`. The control schema is `control`, `control_test` or `control_perf`.
- `*_utc`: instant in UTC. `*_local` and `*_date_key`/`scheduled_month`: values in the clinic's time zone.
- `*_date_key`: `yyyymmdd`; `-1` = the milestone did not happen; `-2` = unknown date or outside `dim_date`.
- Surrogate keys: `xxhash64` with a type prefix ([dimensional model](dimensional-model.md#33-surrogate-keys)); `-2` = unknown member.
- No table contains patient data or clinical notes.

## 1. Staging (`medicitas_stage`)

External Parquet tables partitioned by `batch_id`; one partition per batch.

### `stg_appointments`

| Column | Type | Description |
|---|---|---|
| `appointment_id` | STRING | Appointment UUID (business key together with `tenant_id`) |
| `tenant_id` | STRING | Clinic UUID |
| `professional_id` | STRING | Professional UUID |
| `service_id` | STRING | Service UUID |
| `starts_at_utc`, `ends_at_utc` | TIMESTAMP | Scheduled start and end |
| `status` | STRING | `booked`, `attended`, `no_show`, `cancelled` or `rescheduled` (`held`/`released` never reach staging) |
| `rescheduled_from_id` | STRING | Appointment this one comes from (reschedule) |
| `created_at_utc`, `updated_at_utc` | TIMESTAMP | Creation and last update in the OLTP |
| `cancelled_at_utc`, `outcome_recorded_at_utc` | TIMESTAMP | Cancellation and outcome milestones |
| `version` | BIGINT | Version of the appointment in the OLTP |
| `change_xid` | BIGINT | Transaction that wrote the version |
| `clinic_timezone` | STRING | IANA time zone of the clinic used for the local dates |
| `scheduled_start_local` | TIMESTAMP | Scheduled start in local time |
| `scheduled_date_key` | INT | Local date of the scheduled care |
| `scheduled_month` | STRING | Local month of care (`YYYY-MM`), the future partition of the fact |
| `created_date_key`, `cancelled_date_key`, `outcome_date_key` | INT | Local dates of the milestones (null if they did not happen) |
| `batch_id` | STRING | Batch (partition) |

### `stg_clinics`, `stg_professionals`, `stg_services`, `stg_specialties`

| Table | Columns |
|---|---|
| `stg_clinics` | `tenant_id`, `slug`, `name`, `timezone`, `version` (BIGINT), `replicated_at_utc`, `batch_id` |
| `stg_professionals` | `professional_id`, `tenant_id`, `display_name`, `specialty_id`, `status`, `version`, `replicated_at_utc`, `batch_id` |
| `stg_services` | `service_id`, `tenant_id`, `specialty_id`, `name`, `duration_minutes` (INT), `status`, `version`, `replicated_at_utc`, `batch_id` |
| `stg_specialties` | `specialty_id`, `tenant_id`, `name`, `batch_id` |

Each one holds the highest version per business key of the batch. `replicated_at_utc` is the instant the scheduler received the version (validity of the SCD2).

### `quarantine_records`

| Column | Type | Description |
|---|---|---|
| `source` | STRING | Source of the record (`appointments`, `clinics`, …) |
| `record_key` | STRING | Business key, if it could be read |
| `rule_ids` | ARRAY<STRING> | Broken rules (R01–R11), in order |
| `reason_codes` | ARRAY<STRING> | Code of each rule (`MISSING_REQUIRED_FIELD`, …) |
| `reason_detail` | STRING | Explanation of each reason |
| `raw_record` | STRING | The corrupt line as is (R01) or the record with only the fields of the extraction schema |
| `quarantined_at_utc` | TIMESTAMP | Instant of the rejection |
| `batch_id` | STRING | Batch (partition) |

## 2. Warehouse (`medicitas_dw`)

### `dim_date`

| Column | Type | Description |
|---|---|---|
| `date_key` | INT | `yyyymmdd`; `-1` "No aplica" (not applicable), `-2` "Desconocida" (unknown) |
| `date` | DATE | Date |
| `year`, `quarter`, `month`, `day` | INT | Parts of the date |
| `month_name_es` | STRING | Month name in Spanish |
| `year_month` | STRING | `YYYY-MM` |
| `day_of_week` | INT | ISO day (1 = Monday) |
| `day_name_es` | STRING | Day name in Spanish |
| `is_weekend` | BOOLEAN | Saturday or Sunday |

### `dim_clinic` (SCD1)

| Column | Type | Description |
|---|---|---|
| `clinic_key` | BIGINT | `xxhash64('clinic', tenant_id)` |
| `tenant_id` | STRING | Clinic UUID |
| `slug`, `clinic_name` | STRING | Short identifier and name |
| `timezone` | STRING | IANA time zone |
| `is_inferred` | BOOLEAN | Inferred member (`"Pendiente"`) not yet completed |

### `dim_service` (SCD1)

| Column | Type | Description |
|---|---|---|
| `service_key` | BIGINT | `xxhash64('service', tenant_id, service_id)` |
| `tenant_id`, `service_id` | STRING | Business key |
| `service_name` | STRING | Name |
| `duration_minutes` | INT | Configured duration |
| `specialty_id`, `specialty_name` | STRING | Specialty of the service (current name) |
| `status` | STRING | Status in the catalog |
| `is_inferred` | BOOLEAN | Inferred member |

### `dim_professional` (SCD2)

| Column | Type | Description |
|---|---|---|
| `professional_key` | BIGINT | `xxhash64('professional', tenant_id, professional_id, valid_from_utc)`: one key per version |
| `tenant_id`, `professional_id` | STRING | Business key |
| `display_name` | STRING | Display name (type 1: the same in every version) |
| `specialty_id`, `specialty_name` | STRING | Specialty of this version (historical attribute) |
| `status` | STRING | Status (type 1) |
| `valid_from_utc`, `valid_to_utc` | TIMESTAMP | Validity `[from, to)`; the first one starts at `0001-01-01` and the current one ends at `9999-12-31` |
| `is_current` | BOOLEAN | Current version |
| `source_version` | BIGINT | Last source version applied to this row |
| `attr_hash` | BIGINT | Hash of the specialty: a change of hash opens a version |
| `is_inferred` | BOOLEAN | Inferred member |

### `dim_appointment_status`

| `status_code` | `status_label_es` | `status_order` | `in_no_show_denominator` | `in_cancellation_denominator` |
|---|---|---|---|---|
| `booked` | Reservada | 1 | false | true |
| `attended` | Atendida | 2 | true | true |
| `no_show` | Ausente | 3 | true | true |
| `cancelled` | Cancelada | 4 | false | true |
| `rescheduled` | Reprogramada | 5 | false | false |

The labels are in Spanish because they are shown as is on the dashboard.

### `fact_appointment` (accumulating snapshot, partition `scheduled_month`)

| Column | Type | Description |
|---|---|---|
| `appointment_key` | BIGINT | `xxhash64('appointment', tenant_id, appointment_id)` |
| `tenant_id`, `appointment_id` | STRING | Business key (unique) |
| `clinic_key`, `service_key`, `professional_key` | BIGINT | Foreign keys; `professional_key` is the version in effect when the appointment was created |
| `created_date_key`, `scheduled_date_key`, `cancelled_date_key`, `outcome_date_key` | INT | Roles of `dim_date` (local dates) |
| `status_code` | STRING | Current status of the appointment |
| `created_at_utc` | TIMESTAMP | Creation (business instant) |
| `scheduled_start_utc`, `scheduled_end_utc` | TIMESTAMP | Scheduled care |
| `scheduled_start_local` | TIMESTAMP | Scheduled start in local time |
| `cancelled_at_utc`, `outcome_recorded_at_utc` | TIMESTAMP | Milestones |
| `rescheduled_from_appointment_id`, `rescheduled_to_appointment_id` | STRING | Reschedule link in both directions |
| `lead_time_hours` | DOUBLE | `(scheduled_start_utc − created_at_utc)` in hours |
| `duration_minutes` | INT | Scheduled duration |
| `is_booked`, `is_attended`, `is_no_show`, `is_cancelled`, `is_rescheduled` | INT | 1 if that is the current status; the indicators add up these flags |
| `applied_version` | BIGINT | Applied source version (never decreases) |
| `source_batch_id` | STRING | Batch that contributed that version |
| `published_at_utc` | TIMESTAMP | Instant of the publication that wrote the row |
| `scheduled_month` | STRING | Partition: local month of care (`YYYY-MM`) |

### Exposed views

All of them fail with *"Capa analítica en publicación o recuperación; intente más tarde"* ("analytics layer being published or recovered; try again later") while the gate is not `OPEN` ([publication protocol](publication-protocol.md#3-gate)). They are the only thing Superset reads.

| View | Content |
|---|---|
| `v_appointment_analytics` | Every column of the fact plus labels: `clinic_name`, `status_label_es`, `status_order`, `scheduled_date`, `scheduled_year`, `scheduled_month_name`, `scheduled_day_name`, `created_date`, `professional_id`, `professional_name`, `professional_specialty_id`, `professional_specialty` (historical), `service_id`, `service_name`, `service_specialty_id`, `service_specialty`. Keeps `tenant_id` for the RLS |
| `v_load_status` | `meta.load_status` (RLS by `tenant_id`) |
| `v_pipeline_operations` | `meta.pipeline_runs` (administrators only) |

## 3. Meta (`medicitas_meta`)

| Table | Columns | Description |
|---|---|---|
| `publication_gate` | `state` STRING | `OPEN` or `LOCKED`; the table points to `meta/gate/open` or `meta/gate/locked` |
| `publication_gate_open`, `publication_gate_locked` | `state` STRING | The two fixed locations of the gate (one row each) |
| `load_status` | `tenant_id`, `clinic_name`, `publication_id`, `completed_at_utc` (TIMESTAMP), `batch_ids` (ARRAY<STRING>) | Last completed load, one row per real clinic |
| `pipeline_runs` | `run_id`, `publication_id`, `tenant_id` (null = whole run), `rows_read`, `rows_valid`, `rows_rejected`, `rows_applied` (BIGINT), `status`, `finished_at_utc` | History of published runs; `rows_applied` = inserted + updated |

## 4. Control (`analytics_control`, in `analytics-postgres`)

One schema per space (`control`, `control_test`, `control_perf`), migrated with Flyway.

| Table | Main columns | Use |
|---|---|---|
| `raw_batch` | `batch_id` PK, `mode` (`initial`, `incremental`, `fixture`, `perf`), `status` (`WRITING`, `COMPLETE`, `VALIDATED`, `ABANDONED`, `FAILED`), `snapshot`, `xmin_from`/`xmin_to` (xid8), `schema_version`, `record_counts` jsonb, `files` jsonb, `path`, `created_at`, `completed_at`, `validated_at`, `error` | Raw batch protocol |
| `extraction_checkpoint` | `source` PK (5 sources), `last_batch_id` FK, `snapshot`, `snapshot_xmin` xid8, `advanced_at` | Checkpoint; advances with `VALIDATED` |
| `warehouse_apply` | `batch_id` PK/FK, `status` (`PENDING`, `STAGED`, `PUBLISHED`, `FAILED`), `publication_id`, `staged_at`, `published_at` | Each batch's own application state |
| `publication` | `publication_id` PK, `dag_run_id`, `mode`, `batch_ids` text[], `status` (`PLANNED`, `STAGED`, `VALIDATED`, `LOCKED`, `SWAPPING`, `COMPLETED`, `ROLLED_BACK`, `FAILED`), `created_at`, `finished_at`, `error` | Publication journal (write-ahead) |
| `publication_partition` | PK (`publication_id`, `table_name`, `partition_spec`), `old_location` (null = new partition), `new_location`, `status` (`PENDING`, `SWAPPED`, `ROLLED_BACK`), `updated_at` | One entry per table or partition to swap |
| `pipeline_lease` | `lease_name` PK, `owner`, `acquired_at`, `expires_at` | Mutual exclusion of runs per space |
| `run_metrics` | `run_id` PK, `dag_run_id`, `mode`, `batch_ids`, `publication_id`, `rows_read`, `rows_valid`, `rows_rejected`, `rows_deferred`, `rows_out_of_scope`, `rows_duplicate`, `rows_stale`, `rows_inserted`, `rows_updated`, `inferred_members`, `overlap_rows`, `partitions_affected`, `rejected_by_reason` jsonb, `task_durations` jsonb, `status`, `started_at`, `finished_at` | Metrics and status of each run. Reconciliation: `rows_read = rows_valid + rows_rejected + rows_deferred + rows_out_of_scope + rows_duplicate` |

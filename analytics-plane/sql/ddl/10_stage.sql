-- Staging and quarantine tables of one execution space (step 5.5; contracts C2 and C6).
-- Run by warehouse-ddl once per space, after 00_databases.sql. Idempotent: IF NOT EXISTS.
-- External Parquet tables partitioned by batch_id. The staging job writes each batch to
-- <location>/batch_id=<id>/ and registers it with ALTER TABLE ... ADD IF NOT EXISTS PARTITION.
-- Columns: medicitas_analytics.domain.schemas (STAGING_SCHEMAS, QUARANTINE_SCHEMA); a unit test
-- checks that both definitions stay identical. Instants are UTC (*_utc); local values use the
-- clinic time zone (decision D03.5).

CREATE TABLE IF NOT EXISTS medicitas_stage${env_suffix}.stg_appointments (
  appointment_id          STRING,
  tenant_id               STRING,
  professional_id         STRING,
  service_id              STRING,
  starts_at_utc           TIMESTAMP,
  ends_at_utc             TIMESTAMP,
  status                  STRING,
  rescheduled_from_id     STRING,
  created_at_utc          TIMESTAMP,
  updated_at_utc          TIMESTAMP,
  cancelled_at_utc        TIMESTAMP,
  outcome_recorded_at_utc TIMESTAMP,
  version                 BIGINT,
  change_xid              BIGINT,
  clinic_timezone         STRING,
  scheduled_start_local   TIMESTAMP,
  scheduled_date_key      INT,
  scheduled_month         STRING,
  created_date_key        INT,
  cancelled_date_key      INT,
  outcome_date_key        INT,
  batch_id                STRING
)
USING PARQUET
PARTITIONED BY (batch_id)
LOCATION '${lake_root}/staging/stg_appointments';

CREATE TABLE IF NOT EXISTS medicitas_stage${env_suffix}.stg_clinics (
  tenant_id         STRING,
  slug              STRING,
  name              STRING,
  timezone          STRING,
  version           BIGINT,
  replicated_at_utc TIMESTAMP,
  batch_id          STRING
)
USING PARQUET
PARTITIONED BY (batch_id)
LOCATION '${lake_root}/staging/stg_clinics';

CREATE TABLE IF NOT EXISTS medicitas_stage${env_suffix}.stg_professionals (
  professional_id   STRING,
  tenant_id         STRING,
  display_name      STRING,
  specialty_id      STRING,
  status            STRING,
  version           BIGINT,
  replicated_at_utc TIMESTAMP,
  batch_id          STRING
)
USING PARQUET
PARTITIONED BY (batch_id)
LOCATION '${lake_root}/staging/stg_professionals';

CREATE TABLE IF NOT EXISTS medicitas_stage${env_suffix}.stg_services (
  service_id        STRING,
  tenant_id         STRING,
  specialty_id      STRING,
  name              STRING,
  duration_minutes  INT,
  status            STRING,
  version           BIGINT,
  replicated_at_utc TIMESTAMP,
  batch_id          STRING
)
USING PARQUET
PARTITIONED BY (batch_id)
LOCATION '${lake_root}/staging/stg_services';

CREATE TABLE IF NOT EXISTS medicitas_stage${env_suffix}.stg_specialties (
  specialty_id STRING,
  tenant_id    STRING,
  name         STRING,
  batch_id     STRING
)
USING PARQUET
PARTITIONED BY (batch_id)
LOCATION '${lake_root}/staging/stg_specialties';

-- Rejected records of every source with all their reasons (rule_ids / reason_codes of contract C9)
-- and the raw record: only the contract fields of C4, never patient data (decision D09.1).
CREATE TABLE IF NOT EXISTS medicitas_stage${env_suffix}.quarantine_records (
  source             STRING,
  record_key         STRING,
  rule_ids           ARRAY<STRING>,
  reason_codes       ARRAY<STRING>,
  reason_detail      STRING,
  raw_record         STRING,
  quarantined_at_utc TIMESTAMP,
  batch_id           STRING
)
USING PARQUET
PARTITIONED BY (batch_id)
LOCATION '${lake_root}/quarantine';

-- Dimensional warehouse of one execution space (step 6.1; contracts C2, C6 and C7; decisions D04.1–D04.5).
-- Run by warehouse-ddl once per space, after 00_databases.sql. Idempotent: IF NOT EXISTS never alters
-- a table, so a re-run never moves a published LOCATION back.
-- Columns: medicitas_analytics.domain.warehouse (WAREHOUSE_SCHEMAS); a unit test checks that both
-- definitions stay identical. Instants are UTC (*_utc); local values use the clinic time zone (D03.5).
--
-- Publication layout (D05.2): every publication writes immutable directories
--   warehouse/<dimension>/pub=<publication_id>/                        (non-partitioned tables)
--   warehouse/fact_appointment/scheduled_month=YYYY-MM/pub=<publication_id>/
-- and Etapa 7 swaps them in with ALTER TABLE ... [PARTITION ...] SET LOCATION. Until the first
-- publication each dimension points at an empty pub=initial directory, never at the table root, so
-- staged but unpublished pub=<id> directories are never read as published data.

-- Calendar with roles creation / scheduled care / cancellation / outcome (D04.2). Keys yyyymmdd,
-- 2020-01-01..2035-12-31, plus -1 (No aplica) and -2 (Desconocida).
CREATE TABLE IF NOT EXISTS medicitas_dw${env_suffix}.dim_date (
  date_key      INT,
  date          DATE,
  year          INT,
  quarter       INT,
  month         INT,
  month_name_es STRING,
  year_month    STRING,
  day           INT,
  day_of_week   INT,
  day_name_es   STRING,
  is_weekend    BOOLEAN
)
USING PARQUET
LOCATION '${lake_root}/warehouse/dim_date/pub=initial';

-- SCD1 (D04.2). clinic_key = xxhash64('clinic', tenant_id) (D04.3); -2 = unknown member.
CREATE TABLE IF NOT EXISTS medicitas_dw${env_suffix}.dim_clinic (
  clinic_key  BIGINT,
  tenant_id   STRING,
  slug        STRING,
  clinic_name STRING,
  timezone    STRING,
  is_inferred BOOLEAN
)
USING PARQUET
LOCATION '${lake_root}/warehouse/dim_clinic/pub=initial';

-- SCD1 with the specialty denormalized (D04.2). service_key = xxhash64('service', tenant_id, service_id).
CREATE TABLE IF NOT EXISTS medicitas_dw${env_suffix}.dim_service (
  service_key      BIGINT,
  tenant_id        STRING,
  service_id       STRING,
  service_name     STRING,
  duration_minutes INT,
  specialty_id     STRING,
  specialty_name   STRING,
  status           STRING,
  is_inferred      BOOLEAN
)
USING PARQUET
LOCATION '${lake_root}/warehouse/dim_service/pub=initial';

-- SCD2 on the specialty (D04.6): one row per version, [valid_from_utc, valid_to_utc) without
-- overlaps, valid_to_utc = 9999-12-31 for the current version.
-- professional_key = xxhash64('professional', tenant_id, professional_id, valid_from_utc).
CREATE TABLE IF NOT EXISTS medicitas_dw${env_suffix}.dim_professional (
  professional_key BIGINT,
  tenant_id        STRING,
  professional_id  STRING,
  display_name     STRING,
  specialty_id     STRING,
  specialty_name   STRING,
  status           STRING,
  valid_from_utc   TIMESTAMP,
  valid_to_utc     TIMESTAMP,
  is_current       BOOLEAN,
  source_version   BIGINT,
  attr_hash        BIGINT,
  is_inferred      BOOLEAN
)
USING PARQUET
LOCATION '${lake_root}/warehouse/dim_professional/pub=initial';

-- Static: Spanish label, display order and the denominators of indicators b and c (section 6.8).
CREATE TABLE IF NOT EXISTS medicitas_dw${env_suffix}.dim_appointment_status (
  status_code                 STRING,
  status_label_es             STRING,
  status_order                INT,
  in_no_show_denominator      BOOLEAN,
  in_cancellation_denominator BOOLEAN
)
USING PARQUET
LOCATION '${lake_root}/warehouse/dim_appointment_status/pub=initial';

-- Accumulating snapshot: one row per appointment of a clinic (D04.1), partitioned by the local month
-- of the scheduled start (D04.4). Partitions are registered one by one with their own pub=<id>
-- LOCATION (Etapa 7); the table location is only the root of those directories.
-- appointment_key = xxhash64('appointment', tenant_id, appointment_id).
CREATE TABLE IF NOT EXISTS medicitas_dw${env_suffix}.fact_appointment (
  appointment_key                 BIGINT,
  tenant_id                       STRING,
  appointment_id                  STRING,
  clinic_key                      BIGINT,
  service_key                     BIGINT,
  professional_key                BIGINT,
  created_date_key                INT,
  scheduled_date_key              INT,
  cancelled_date_key              INT,
  outcome_date_key                INT,
  status_code                     STRING,
  created_at_utc                  TIMESTAMP,
  scheduled_start_utc             TIMESTAMP,
  scheduled_end_utc               TIMESTAMP,
  scheduled_start_local           TIMESTAMP,
  cancelled_at_utc                TIMESTAMP,
  outcome_recorded_at_utc         TIMESTAMP,
  rescheduled_from_appointment_id STRING,
  rescheduled_to_appointment_id   STRING,
  lead_time_hours                 DOUBLE,
  duration_minutes                INT,
  is_booked                       INT,
  is_attended                     INT,
  is_no_show                      INT,
  is_cancelled                    INT,
  is_rescheduled                  INT,
  applied_version                 BIGINT,
  source_batch_id                 STRING,
  published_at_utc                TIMESTAMP,
  scheduled_month                 STRING
)
USING PARQUET
PARTITIONED BY (scheduled_month)
LOCATION '${lake_root}/warehouse/fact_appointment';

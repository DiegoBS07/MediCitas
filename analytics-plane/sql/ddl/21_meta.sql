-- Load status and pipeline runs published in the warehouse (step 6.1; contracts C2, C6 and C7;
-- decision D06.6). Run by warehouse-ddl once per space, after 01_gate.sql. Idempotent: IF NOT EXISTS.
-- Superset reads "last completed load" from here, never from PostgreSQL. Both tables are published
-- together with the data (Etapa 7): a new meta/<table>/pub=<publication_id>/ directory + SET LOCATION.
-- Until the first publication they point at an empty pub=initial directory.
-- Columns: medicitas_analytics.domain.warehouse (META_SCHEMAS), checked by a unit test.

-- One row per clinic (tenant_id), so the Superset RLS rule of each clinic applies to it (D09.2).
CREATE TABLE IF NOT EXISTS medicitas_meta${env_suffix}.load_status (
  tenant_id        STRING,
  clinic_name      STRING,
  publication_id   STRING,
  completed_at_utc TIMESTAMP,
  batch_ids        ARRAY<STRING>
)
USING PARQUET
LOCATION '${lake_root}/meta/load_status/pub=initial';

-- Per-run and per-clinic counters for the administrators' "Operación del pipeline" dashboard.
CREATE TABLE IF NOT EXISTS medicitas_meta${env_suffix}.pipeline_runs (
  run_id          STRING,
  publication_id  STRING,
  tenant_id       STRING,
  rows_read       BIGINT,
  rows_valid      BIGINT,
  rows_rejected   BIGINT,
  rows_applied    BIGINT,
  status          STRING,
  finished_at_utc TIMESTAMP
)
USING PARQUET
LOCATION '${lake_root}/meta/pipeline_runs/pub=initial';

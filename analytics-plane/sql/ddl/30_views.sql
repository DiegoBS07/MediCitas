-- Exposed views of one execution space (step 7.7; contract C8; decisions D05.3, D08.1, D09.2).
-- Run by warehouse-ddl once per space, after 20_dw.sql and 21_meta.sql. Idempotent: CREATE OR REPLACE.
-- Superset only reads these views, never the base tables. Each one joins the publication gate and
-- raises an error unless it reads OPEN: while a publication or a recovery has it LOCKED, every query
-- fails with a clear message instead of returning a partial result (and an error is never cached).
-- Every view keeps tenant_id (Superset RLS per clinic, D09.2).
-- The gate is checked twice, as approved by the developers (Etapa 7): the CROSS JOIN condition of
-- contract C8 and a scalar subquery over the gate. The scalar subquery is always evaluated; the join
-- condition alone is not when any joined table is empty (Spark removes a join with an empty relation,
-- verified on the Thrift Server), which would return no rows instead of the error, e.g. while the
-- first publication has swapped the fact but not yet the dimensions.

-- One row per appointment: the fact with the labels of its dimensions (D08.1). The professional's
-- specialty is the historical one (SCD2 version at creation, D04.7); the service's is the current one.
CREATE OR REPLACE VIEW medicitas_dw${env_suffix}.v_appointment_analytics AS
SELECT
  f.appointment_key,
  f.tenant_id,
  f.appointment_id,
  c.clinic_name,
  f.status_code,
  st.status_label_es,
  st.status_order,
  f.scheduled_date_key,
  sd.`date` AS scheduled_date,
  f.scheduled_month,
  sd.year AS scheduled_year,
  sd.month_name_es AS scheduled_month_name,
  sd.day_name_es AS scheduled_day_name,
  f.created_date_key,
  cd.`date` AS created_date,
  f.cancelled_date_key,
  f.outcome_date_key,
  f.professional_key,
  p.professional_id,
  p.display_name AS professional_name,
  p.specialty_id AS professional_specialty_id,
  p.specialty_name AS professional_specialty,
  f.service_key,
  s.service_id,
  s.service_name,
  s.specialty_id AS service_specialty_id,
  s.specialty_name AS service_specialty,
  f.clinic_key,
  f.created_at_utc,
  f.scheduled_start_utc,
  f.scheduled_end_utc,
  f.scheduled_start_local,
  f.cancelled_at_utc,
  f.outcome_recorded_at_utc,
  f.rescheduled_from_appointment_id,
  f.rescheduled_to_appointment_id,
  f.lead_time_hours,
  f.duration_minutes,
  f.is_booked,
  f.is_attended,
  f.is_no_show,
  f.is_cancelled,
  f.is_rescheduled,
  f.applied_version,
  f.source_batch_id,
  f.published_at_utc
FROM medicitas_dw${env_suffix}.fact_appointment f
JOIN medicitas_dw${env_suffix}.dim_clinic c ON c.clinic_key = f.clinic_key
JOIN medicitas_dw${env_suffix}.dim_appointment_status st ON st.status_code = f.status_code
JOIN medicitas_dw${env_suffix}.dim_date sd ON sd.date_key = f.scheduled_date_key
JOIN medicitas_dw${env_suffix}.dim_date cd ON cd.date_key = f.created_date_key
JOIN medicitas_dw${env_suffix}.dim_professional p ON p.professional_key = f.professional_key
JOIN medicitas_dw${env_suffix}.dim_service s ON s.service_key = f.service_key
CROSS JOIN medicitas_meta${env_suffix}.publication_gate g
WHERE CASE WHEN g.state = 'OPEN' THEN TRUE
           ELSE raise_error('Capa analítica en publicación o recuperación; intente más tarde') END
  AND (SELECT CASE WHEN gs.state = 'OPEN' THEN TRUE
                   ELSE raise_error('Capa analítica en publicación o recuperación; intente más tarde') END
       FROM medicitas_meta${env_suffix}.publication_gate gs);

-- Last completed load, one row per clinic (E2-9: "mostrar cuándo se actualizó la capa analítica").
CREATE OR REPLACE VIEW medicitas_dw${env_suffix}.v_load_status AS
SELECT l.tenant_id, l.clinic_name, l.publication_id, l.completed_at_utc, l.batch_ids
FROM medicitas_meta${env_suffix}.load_status l
CROSS JOIN medicitas_meta${env_suffix}.publication_gate g
WHERE CASE WHEN g.state = 'OPEN' THEN TRUE
           ELSE raise_error('Capa analítica en publicación o recuperación; intente más tarde') END
  AND (SELECT CASE WHEN gs.state = 'OPEN' THEN TRUE
                   ELSE raise_error('Capa analítica en publicación o recuperación; intente más tarde') END
       FROM medicitas_meta${env_suffix}.publication_gate gs);

-- Pipeline runs for the administrators' "Operación del pipeline" dashboard only (P2).
CREATE OR REPLACE VIEW medicitas_dw${env_suffix}.v_pipeline_operations AS
SELECT r.run_id, r.publication_id, r.tenant_id, r.rows_read, r.rows_valid, r.rows_rejected, r.rows_applied,
       r.status, r.finished_at_utc
FROM medicitas_meta${env_suffix}.pipeline_runs r
CROSS JOIN medicitas_meta${env_suffix}.publication_gate g
WHERE CASE WHEN g.state = 'OPEN' THEN TRUE
           ELSE raise_error('Capa analítica en publicación o recuperación; intente más tarde') END
  AND (SELECT CASE WHEN gs.state = 'OPEN' THEN TRUE
                   ELSE raise_error('Capa analítica en publicación o recuperación; intente más tarde') END
       FROM medicitas_meta${env_suffix}.publication_gate gs);

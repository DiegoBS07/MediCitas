-- a. Cantidad de citas por estado y periodo (section 6.8 of the decision; E2-9).
-- "Reprogramada" is a state of its own. Period = month of the scheduled care (local date of the clinic).
-- Markers, substituted by medicitas_analytics.jobs.run_indicator after strict validation:
--   :warehouse (database of the execution space), :tenant_id (UUID), :period_from / :period_to
--   (YYYY-MM-DD, both included), :breakdown (whitelisted column: none, professional or service).
-- The scheduled_month predicate is redundant with the scheduled_date range (both are the clinic's local
-- date) but it is on the partition column, so Spark prunes the fact to the months of the period instead
-- of reading every partition (docs/analytics/performance-report.md, section 9).
SELECT
  scheduled_month AS periodo,
  :breakdown AS desglose,
  status_order,
  status_label_es AS estado,
  COUNT(*) AS citas
FROM :warehouse.v_appointment_analytics
WHERE tenant_id = :tenant_id
  AND scheduled_date BETWEEN :period_from AND :period_to
  AND scheduled_month BETWEEN date_format(:period_from, 'yyyy-MM') AND date_format(:period_to, 'yyyy-MM')
GROUP BY scheduled_month, :breakdown, status_order, status_label_es
ORDER BY periodo, desglose, status_order

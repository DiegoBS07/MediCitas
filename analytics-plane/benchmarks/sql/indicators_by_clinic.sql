-- Query under study (Etapa 11, decision D11.1): the four indicators of section 6.8 per clinic for a
-- period of scheduled care, read straight from the fact (the dimensions only add labels and are
-- broadcast; leaving them out keeps the measurement on the scan the optimization changes).
-- Markers, substituted by benchmarks.config.render_query after strict validation:
--   :table (fully qualified name of the variant), :predicate (period filter of the variant).
SELECT
  tenant_id,
  COUNT(*) AS citas,
  SUM(is_booked) AS reservadas,
  SUM(is_attended) AS atendidas,
  SUM(is_no_show) AS ausentes,
  SUM(is_cancelled) AS canceladas,
  SUM(is_rescheduled) AS reprogramadas,
  SUM(is_no_show) / NULLIF(SUM(is_attended) + SUM(is_no_show), 0) AS tasa_ausentismo,
  SUM(is_cancelled) / NULLIF(SUM(is_booked) + SUM(is_attended) + SUM(is_no_show) + SUM(is_cancelled), 0)
    AS tasa_cancelacion,
  AVG(CASE WHEN status_code <> 'rescheduled' THEN lead_time_hours END) AS anticipacion_promedio_horas
FROM :table
WHERE :predicate
GROUP BY tenant_id
ORDER BY tenant_id

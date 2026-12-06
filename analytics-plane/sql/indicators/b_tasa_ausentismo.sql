-- b. Tasa de ausentismo = ausentes / (atendidas + ausentes) (section 6.8; E2-9).
-- NULLIF: a group without outcomes has no denominator and returns NULL ("Sin datos", D08.2).
-- Markers: see a_citas_por_estado.sql.
SELECT
  :breakdown AS desglose,
  SUM(is_no_show) AS ausentes,
  SUM(is_attended) + SUM(is_no_show) AS denominador,
  SUM(is_no_show) / NULLIF(SUM(is_attended) + SUM(is_no_show), 0) AS tasa_ausentismo
FROM :warehouse.v_appointment_analytics
WHERE tenant_id = :tenant_id
  AND scheduled_date BETWEEN :period_from AND :period_to
  AND scheduled_month BETWEEN date_format(:period_from, 'yyyy-MM') AND date_format(:period_to, 'yyyy-MM')
GROUP BY :breakdown
ORDER BY desglose

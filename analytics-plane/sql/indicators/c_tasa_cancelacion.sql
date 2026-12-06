-- c. Tasa de cancelación = canceladas / (reservadas + atendidas + ausentes + canceladas)
-- (section 6.8; E2-9). Rescheduled appointments are excluded from the denominator.
-- NULLIF: no denominator → NULL ("Sin datos", D08.2). Markers: see a_citas_por_estado.sql.
SELECT
  :breakdown AS desglose,
  SUM(is_cancelled) AS canceladas,
  SUM(is_booked) + SUM(is_attended) + SUM(is_no_show) + SUM(is_cancelled) AS denominador,
  SUM(is_cancelled) / NULLIF(SUM(is_booked) + SUM(is_attended) + SUM(is_no_show) + SUM(is_cancelled), 0)
    AS tasa_cancelacion
FROM :warehouse.v_appointment_analytics
WHERE tenant_id = :tenant_id
  AND scheduled_date BETWEEN :period_from AND :period_to
  AND scheduled_month BETWEEN date_format(:period_from, 'yyyy-MM') AND date_format(:period_to, 'yyyy-MM')
GROUP BY :breakdown
ORDER BY desglose

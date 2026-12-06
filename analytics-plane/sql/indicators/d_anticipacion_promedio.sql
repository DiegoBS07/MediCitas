-- d. Anticipación promedio = AVG(lead_time_hours) of the appointments that are not rescheduled
-- (section 6.8; E2-9). An appointment born from a reschedule uses its own created_at.
-- No appointment in the group → NULL ("Sin datos", D08.2). Markers: see a_citas_por_estado.sql.
SELECT
  :breakdown AS desglose,
  COUNT(CASE WHEN status_code <> 'rescheduled' THEN 1 END) AS citas,
  AVG(CASE WHEN status_code <> 'rescheduled' THEN lead_time_hours END) AS anticipacion_promedio_horas
FROM :warehouse.v_appointment_analytics
WHERE tenant_id = :tenant_id
  AND scheduled_date BETWEEN :period_from AND :period_to
  AND scheduled_month BETWEEN date_format(:period_from, 'yyyy-MM') AND date_format(:period_to, 'yyyy-MM')
GROUP BY :breakdown
ORDER BY desglose

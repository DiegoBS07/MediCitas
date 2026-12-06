# Indicadores y dashboard

Los cuatro indicadores tienen **una sola definición** que existe en dos lugares verificados entre sí: consultas Spark SQL versionadas (`analytics-plane/sql/indicators/`) y métricas del dataset `v_appointment_analytics` en Superset. La prueba `test_dashboard_metrics_equal_the_versioned_indicator_queries` ejecuta ambas para una clínica y exige el mismo resultado, y la prueba CA6 compara las consultas con valores derivados a mano del conjunto de control.

## 1. Fórmulas

Todas se calculan sobre `medicitas_dw.v_appointment_analytics` (el hecho con sus etiquetas, protegido por la compuerta), por clínica y por **periodo de atención programada** (fecha local de `scheduled_start`), con desglose opcional por profesional o servicio.

| # | Indicador | Fórmula | Unidad | Qué representa |
|---|---|---|---|---|
| a | Citas por estado y periodo | `COUNT(*)` por `status_code` y mes de atención | citas | Volumen de citas programadas en el periodo según su estado actual. "Reprogramada" es un estado propio: la cita original queda reprogramada y la nueva cuenta por separado en su propio mes |
| b | Tasa de ausentismo | `SUM(is_no_show) / NULLIF(SUM(is_attended) + SUM(is_no_show), 0)` | % | De las citas con desenlace registrado, qué fracción no se presentó. Las reservadas sin desenlace y las canceladas no entran |
| c | Tasa de cancelación | `SUM(is_cancelled) / NULLIF(SUM(is_booked) + SUM(is_attended) + SUM(is_no_show) + SUM(is_cancelled), 0)` | % | De las citas programadas en el periodo, qué fracción se canceló. Excluye las reprogramadas, que no son una cancelación ni una cita vigente |
| d | Anticipación promedio | `AVG(lead_time_hours)` con `status_code <> 'rescheduled'` | horas | Tiempo medio entre la creación de la cita y su inicio programado. Una cita nacida de una reprogramación usa su propio `created_at` |

**Denominador nulo.** `NULLIF(…, 0)` convierte un denominador cero en `NULL`: el indicador no existe para ese grupo (por ejemplo, una clínica sin desenlaces en el periodo) y el dashboard muestra "Sin datos", nunca un 0 % engañoso.

**Cociente de sumas.** Las tasas se recalculan como suma de numeradores entre suma de denominadores para cualquier combinación de filtros. Nunca se promedian tasas ya calculadas, que daría el mismo peso a un grupo de 2 citas que a uno de 200.

## 2. Consultas versionadas

| Archivo | Columnas de salida |
|---|---|
| `a_citas_por_estado.sql` | `periodo` (mes de atención), `desglose`, `estado`, `citas` |
| `b_tasa_ausentismo.sql` | `desglose`, `ausentes`, `denominador`, `tasa_ausentismo` |
| `c_tasa_cancelacion.sql` | `desglose`, `canceladas`, `denominador`, `tasa_cancelacion` |
| `d_anticipacion_promedio.sql` | `desglose`, `citas`, `anticipacion_promedio_horas` |

Marcadores: `:warehouse` (base del espacio de ejecución, nunca del usuario), `:tenant_id` (UUID), `:period_from`, `:period_to` (`YYYY-MM-DD`, ambos incluidos) y `:breakdown` (lista blanca: `none`, `professional` o `service`, traducida a una columna fija). Antes de ejecutar nada, `run_indicator` valida estrictamente cada valor: UUID en minúsculas, fechas reales en orden y desglose de la lista; un intento de inyección se rechaza sin consultar.

Además del rango de `scheduled_date`, cada consulta filtra la columna de partición: `scheduled_month BETWEEN date_format(:period_from, 'yyyy-MM') AND date_format(:period_to, 'yyyy-MM')`. El predicado no cambia el resultado (los dos valores se derivan del mismo instante local), pero hace que Spark lea solo los meses del periodo en lugar de todas las particiones del hecho ([informe de rendimiento](performance-report.md#9-hallazgo-aplicado-poda-en-las-consultas-de-los-indicadores)).

Ejecución en el contenedor `analytics-tests`, que monta `sql/indicators/` (una línea JSON por fila):

```bash
docker compose run --rm analytics-tests python -m medicitas_analytics.jobs.run_indicator --indicator b \
  --tenant-id 10000000-0000-4000-8000-000000000001 \
  --period-from 2026-10-01 --period-to 2026-12-31 --breakdown professional [--env main|test|perf]
```

## 3. Dashboard "Indicadores de citas"

Superset (`http://127.0.0.1:8088`), provisionado automáticamente en cada arranque desde la exportación versionada `analytics-plane/superset/bundle/medicitas/`.

| Elemento | Contenido |
|---|---|
| Última carga completada | Por clínica: instante y publicación (`v_load_status`) |
| Nota | El tablero no es tiempo real; "Sin datos" significa que no hay denominador; el periodo es la fecha de atención programada en hora local; la especialidad del profesional es la que tenía al reservarse la cita |
| a. Citas por estado y mes de atención | Barras apiladas por estado |
| b. Tasa de ausentismo, c. Tasa de cancelación | Porcentaje |
| d. Anticipación promedio | Horas |
| Desglose por profesional, Desglose por servicio | Tablas con los cuatro indicadores |
| Filtros nativos | Clínica, Periodo de atención programada, Profesional, Servicio, Especialidad |

El filtro de clínica es una comodidad del tablero, no la autorización: para una cuenta de clínica sus opciones ya vienen restringidas por la RLS a su propia clínica ([seguridad](security.md)). El dashboard **Operación del pipeline** (corridas, conteos y estado, sobre `v_pipeline_operations`) es solo para administradores.

Después de cada publicación en `main`, la tarea `invalidate_superset_cache` actualiza los datasets expuestos; eso cambia su `changed_on`, que forma parte de la clave de caché de los gráficos, así que la consulta siguiente se recalcula con los datos nuevos. Mientras la compuerta está cerrada, los gráficos muestran el mensaje de la compuerta y el error no se cachea.

## 4. Limitaciones

- **Lote, no tiempo real.** Los indicadores reflejan la última publicación (como máximo una hora de retraso con el DAG activo); la tarjeta de última carga lo muestra.
- **Estado actual, no histórico.** El hecho es un snapshot acumulativo: una cita cancelada después de haber estado reservada cuenta solo como cancelada. El indicador a describe el estado de hoy de las citas del periodo, no cuántas estaban reservadas en una fecha pasada.
- **Periodo por fecha de atención.** Una cita reservada en octubre para diciembre cuenta en diciembre. Las citas futuras reservadas aparecen en meses que todavía no ocurrieron.
- **Ausentismo solo con desenlace registrado.** Una cita pasada sin desenlace registrado sigue como reservada y no entra en el denominador de b.
- **Especialidad histórica.** El desglose usa la especialidad que tenía el profesional al crearse la cita; si el scheduler recibió tarde un cambio de especialidad, la cita queda con la versión anterior.
- **`held` y `released` no son citas.** Una reserva temporal que expiró o se liberó nunca llega al hecho; la conciliación de cada corrida las cuenta aparte.
- **Superset no poda particiones.** El filtro de periodo del tablero filtra por `scheduled_date` y no por la columna de partición; añadirle el predicado del mes requeriría plantillas Jinja, que están desactivadas para que una cuenta de clínica no pueda inyectar SQL. Con el volumen de `main` no se nota; con volúmenes grandes cada gráfico leería todas las particiones.

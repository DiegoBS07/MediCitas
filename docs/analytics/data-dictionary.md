# Diccionario de datos

Columnas de cada tabla de la capa analítica. Las definiciones viven en `analytics-plane/sql/ddl/` (catálogo) y `analytics-plane/bootstrap/control/migrations/` (control), y se reflejan en los esquemas de `medicitas_analytics/domain/`; `tests/unit/test_staging_schemas.py` y `tests/unit/test_warehouse_model.py` verifican que ambas definiciones coincidan columna por columna.

Convenciones:
- Los nombres de base llevan el sufijo del espacio: `medicitas_dw` (`main`), `medicitas_dw_test`, `medicitas_dw_perf`; igual para `medicitas_stage` y `medicitas_meta`. El esquema de control es `control`, `control_test` o `control_perf`.
- `*_utc`: instante en UTC. `*_local` y `*_date_key`/`scheduled_month`: valores en la zona horaria de la clínica.
- `*_date_key`: `yyyymmdd`; `-1` = el hito no ocurrió; `-2` = fecha desconocida o fuera de `dim_date`.
- Claves sustitutas: `xxhash64` con prefijo de tipo ([modelo dimensional](dimensional-model.md#33-claves-sustitutas)); `-2` = miembro desconocido.
- Ninguna tabla contiene datos de pacientes ni notas clínicas.

## 1. Staging (`medicitas_stage`)

Tablas externas Parquet particionadas por `batch_id`; una partición por lote.

### `stg_appointments`

| Columna | Tipo | Descripción |
|---|---|---|
| `appointment_id` | STRING | UUID de la cita (clave de negocio con `tenant_id`) |
| `tenant_id` | STRING | UUID de la clínica |
| `professional_id` | STRING | UUID del profesional |
| `service_id` | STRING | UUID del servicio |
| `starts_at_utc`, `ends_at_utc` | TIMESTAMP | Inicio y fin programados |
| `status` | STRING | `booked`, `attended`, `no_show`, `cancelled` o `rescheduled` (las `held`/`released` no llegan a staging) |
| `rescheduled_from_id` | STRING | Cita de la que proviene esta (reprogramación) |
| `created_at_utc`, `updated_at_utc` | TIMESTAMP | Creación y última actualización en el OLTP |
| `cancelled_at_utc`, `outcome_recorded_at_utc` | TIMESTAMP | Hitos de cancelación y de desenlace |
| `version` | BIGINT | Versión de la cita en el OLTP |
| `change_xid` | BIGINT | Transacción que escribió la versión |
| `clinic_timezone` | STRING | Zona IANA de la clínica usada para las fechas locales |
| `scheduled_start_local` | TIMESTAMP | Inicio programado en hora local |
| `scheduled_date_key` | INT | Fecha local de atención programada |
| `scheduled_month` | STRING | Mes local de atención (`YYYY-MM`), futura partición del hecho |
| `created_date_key`, `cancelled_date_key`, `outcome_date_key` | INT | Fechas locales de los hitos (nulas si no ocurrieron) |
| `batch_id` | STRING | Lote (partición) |

### `stg_clinics`, `stg_professionals`, `stg_services`, `stg_specialties`

| Tabla | Columnas |
|---|---|
| `stg_clinics` | `tenant_id`, `slug`, `name`, `timezone`, `version` (BIGINT), `replicated_at_utc`, `batch_id` |
| `stg_professionals` | `professional_id`, `tenant_id`, `display_name`, `specialty_id`, `status`, `version`, `replicated_at_utc`, `batch_id` |
| `stg_services` | `service_id`, `tenant_id`, `specialty_id`, `name`, `duration_minutes` (INT), `status`, `version`, `replicated_at_utc`, `batch_id` |
| `stg_specialties` | `specialty_id`, `tenant_id`, `name`, `batch_id` |

Cada una tiene la versión máxima por clave de negocio del lote. `replicated_at_utc` es el instante en que el scheduler recibió la versión (vigencia del SCD2).

### `quarantine_records`

| Columna | Tipo | Descripción |
|---|---|---|
| `source` | STRING | Fuente del registro (`appointments`, `clinics`, …) |
| `record_key` | STRING | Clave de negocio, si se pudo leer |
| `rule_ids` | ARRAY<STRING> | Reglas incumplidas (R01–R11), en orden |
| `reason_codes` | ARRAY<STRING> | Código de cada regla (`MISSING_REQUIRED_FIELD`, …) |
| `reason_detail` | STRING | Explicación de cada motivo |
| `raw_record` | STRING | Línea corrupta tal cual (R01) o el registro con solo los campos del esquema de extracción |
| `quarantined_at_utc` | TIMESTAMP | Instante del rechazo |
| `batch_id` | STRING | Lote (partición) |

## 2. Warehouse (`medicitas_dw`)

### `dim_date`

| Columna | Tipo | Descripción |
|---|---|---|
| `date_key` | INT | `yyyymmdd`; `-1` "No aplica", `-2` "Desconocida" |
| `date` | DATE | Fecha |
| `year`, `quarter`, `month`, `day` | INT | Partes de la fecha |
| `month_name_es` | STRING | Mes en español |
| `year_month` | STRING | `YYYY-MM` |
| `day_of_week` | INT | Día ISO (1 = lunes) |
| `day_name_es` | STRING | Día en español |
| `is_weekend` | BOOLEAN | Sábado o domingo |

### `dim_clinic` (SCD1)

| Columna | Tipo | Descripción |
|---|---|---|
| `clinic_key` | BIGINT | `xxhash64('clinic', tenant_id)` |
| `tenant_id` | STRING | UUID de la clínica |
| `slug`, `clinic_name` | STRING | Identificador corto y nombre |
| `timezone` | STRING | Zona IANA |
| `is_inferred` | BOOLEAN | Miembro inferido (`"Pendiente"`) aún no completado |

### `dim_service` (SCD1)

| Columna | Tipo | Descripción |
|---|---|---|
| `service_key` | BIGINT | `xxhash64('service', tenant_id, service_id)` |
| `tenant_id`, `service_id` | STRING | Clave de negocio |
| `service_name` | STRING | Nombre |
| `duration_minutes` | INT | Duración configurada |
| `specialty_id`, `specialty_name` | STRING | Especialidad del servicio (nombre actual) |
| `status` | STRING | Estado en el catálogo |
| `is_inferred` | BOOLEAN | Miembro inferido |

### `dim_professional` (SCD2)

| Columna | Tipo | Descripción |
|---|---|---|
| `professional_key` | BIGINT | `xxhash64('professional', tenant_id, professional_id, valid_from_utc)`: una clave por versión |
| `tenant_id`, `professional_id` | STRING | Clave de negocio |
| `display_name` | STRING | Nombre visible (tipo 1: igual en todas las versiones) |
| `specialty_id`, `specialty_name` | STRING | Especialidad de esta versión (atributo histórico) |
| `status` | STRING | Estado (tipo 1) |
| `valid_from_utc`, `valid_to_utc` | TIMESTAMP | Vigencia `[desde, hasta)`; la primera empieza en `0001-01-01` y la vigente termina en `9999-12-31` |
| `is_current` | BOOLEAN | Versión vigente |
| `source_version` | BIGINT | Última versión de origen aplicada a esta fila |
| `attr_hash` | BIGINT | Hash de la especialidad: un cambio de hash abre una versión |
| `is_inferred` | BOOLEAN | Miembro inferido |

### `dim_appointment_status`

| `status_code` | `status_label_es` | `status_order` | `in_no_show_denominator` | `in_cancellation_denominator` |
|---|---|---|---|---|
| `booked` | Reservada | 1 | false | true |
| `attended` | Atendida | 2 | true | true |
| `no_show` | Ausente | 3 | true | true |
| `cancelled` | Cancelada | 4 | false | true |
| `rescheduled` | Reprogramada | 5 | false | false |

### `fact_appointment` (snapshot acumulativo, partición `scheduled_month`)

| Columna | Tipo | Descripción |
|---|---|---|
| `appointment_key` | BIGINT | `xxhash64('appointment', tenant_id, appointment_id)` |
| `tenant_id`, `appointment_id` | STRING | Clave de negocio (única) |
| `clinic_key`, `service_key`, `professional_key` | BIGINT | Claves foráneas; `professional_key` es la versión vigente al crearse la cita |
| `created_date_key`, `scheduled_date_key`, `cancelled_date_key`, `outcome_date_key` | INT | Roles de `dim_date` (fechas locales) |
| `status_code` | STRING | Estado actual de la cita |
| `created_at_utc` | TIMESTAMP | Creación (instante de negocio) |
| `scheduled_start_utc`, `scheduled_end_utc` | TIMESTAMP | Atención programada |
| `scheduled_start_local` | TIMESTAMP | Inicio programado en hora local |
| `cancelled_at_utc`, `outcome_recorded_at_utc` | TIMESTAMP | Hitos |
| `rescheduled_from_appointment_id`, `rescheduled_to_appointment_id` | STRING | Vínculo de reprogramación en ambos sentidos |
| `lead_time_hours` | DOUBLE | `(scheduled_start_utc − created_at_utc)` en horas |
| `duration_minutes` | INT | Duración programada |
| `is_booked`, `is_attended`, `is_no_show`, `is_cancelled`, `is_rescheduled` | INT | 1 si el estado actual es ese; los indicadores suman estas banderas |
| `applied_version` | BIGINT | Versión de origen aplicada (nunca decrece) |
| `source_batch_id` | STRING | Lote que aportó esa versión |
| `published_at_utc` | TIMESTAMP | Instante de la publicación que escribió la fila |
| `scheduled_month` | STRING | Partición: mes local de atención (`YYYY-MM`) |

### Vistas expuestas

Todas fallan con *"Capa analítica en publicación o recuperación; intente más tarde"* mientras la compuerta no está `OPEN` ([protocolo de publicación](publication-protocol.md#3-compuerta)). Son lo único que lee Superset.

| Vista | Contenido |
|---|---|
| `v_appointment_analytics` | Todas las columnas del hecho más etiquetas: `clinic_name`, `status_label_es`, `status_order`, `scheduled_date`, `scheduled_year`, `scheduled_month_name`, `scheduled_day_name`, `created_date`, `professional_id`, `professional_name`, `professional_specialty_id`, `professional_specialty` (histórica), `service_id`, `service_name`, `service_specialty_id`, `service_specialty`. Mantiene `tenant_id` para la RLS |
| `v_load_status` | `meta.load_status` (RLS por `tenant_id`) |
| `v_pipeline_operations` | `meta.pipeline_runs` (solo administradores) |

## 3. Meta (`medicitas_meta`)

| Tabla | Columnas | Descripción |
|---|---|---|
| `publication_gate` | `state` STRING | `OPEN` o `LOCKED`; la tabla apunta a `meta/gate/open` o `meta/gate/locked` |
| `publication_gate_open`, `publication_gate_locked` | `state` STRING | Las dos ubicaciones fijas de la compuerta (una fila cada una) |
| `load_status` | `tenant_id`, `clinic_name`, `publication_id`, `completed_at_utc` (TIMESTAMP), `batch_ids` (ARRAY<STRING>) | Última carga completada, una fila por clínica real |
| `pipeline_runs` | `run_id`, `publication_id`, `tenant_id` (nulo = corrida completa), `rows_read`, `rows_valid`, `rows_rejected`, `rows_applied` (BIGINT), `status`, `finished_at_utc` | Historial de corridas publicadas; `rows_applied` = insertadas + actualizadas |

## 4. Control (`analytics_control`, en `analytics-postgres`)

Esquema por espacio (`control`, `control_test`, `control_perf`), migrado con Flyway.

| Tabla | Columnas principales | Uso |
|---|---|---|
| `raw_batch` | `batch_id` PK, `mode` (`initial`, `incremental`, `fixture`, `perf`), `status` (`WRITING`, `COMPLETE`, `VALIDATED`, `ABANDONED`, `FAILED`), `snapshot`, `xmin_from`/`xmin_to` (xid8), `schema_version`, `record_counts` jsonb, `files` jsonb, `path`, `created_at`, `completed_at`, `validated_at`, `error` | Protocolo del lote crudo |
| `extraction_checkpoint` | `source` PK (5 fuentes), `last_batch_id` FK, `snapshot`, `snapshot_xmin` xid8, `advanced_at` | Punto de control; avanza con `VALIDATED` |
| `warehouse_apply` | `batch_id` PK/FK, `status` (`PENDING`, `STAGED`, `PUBLISHED`, `FAILED`), `publication_id`, `staged_at`, `published_at` | Estado propio de aplicación de cada lote |
| `publication` | `publication_id` PK, `dag_run_id`, `mode`, `batch_ids` text[], `status` (`PLANNED`, `STAGED`, `VALIDATED`, `LOCKED`, `SWAPPING`, `COMPLETED`, `ROLLED_BACK`, `FAILED`), `created_at`, `finished_at`, `error` | Diario de publicación (write-ahead) |
| `publication_partition` | PK (`publication_id`, `table_name`, `partition_spec`), `old_location` (nulo = partición nueva), `new_location`, `status` (`PENDING`, `SWAPPED`, `ROLLED_BACK`), `updated_at` | Una entrada por tabla o partición a intercambiar |
| `pipeline_lease` | `lease_name` PK, `owner`, `acquired_at`, `expires_at` | Exclusión de corridas por espacio |
| `run_metrics` | `run_id` PK, `dag_run_id`, `mode`, `batch_ids`, `publication_id`, `rows_read`, `rows_valid`, `rows_rejected`, `rows_deferred`, `rows_out_of_scope`, `rows_duplicate`, `rows_stale`, `rows_inserted`, `rows_updated`, `inferred_members`, `overlap_rows`, `partitions_affected`, `rejected_by_reason` jsonb, `task_durations` jsonb, `status`, `started_at`, `finished_at` | Métricas y estado de cada corrida. Conciliación: `rows_read = rows_valid + rows_rejected + rows_deferred + rows_out_of_scope + rows_duplicate` |

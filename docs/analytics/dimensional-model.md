# Transformación y modelo dimensional

Un lote crudo validado pasa por cuatro capas: **raw → staging → quarantine → warehouse**. Todo el trabajo lo hace PySpark con esquemas explícitos; no se usa pandas ni bucles de Python por fila (lo comprueba `tests/unit/test_no_pandas.py`). El diccionario columna por columna está en [data-dictionary.md](data-dictionary.md).

Código: `analytics-plane/etl/src/medicitas_analytics/` (`domain/` reglas y esquemas, `application/staging`, `application/dimensions`, `application/facts`, `jobs/`).

## 1. Staging: tipado, normalización y deduplicación

Por cada lote `VALIDATED` que aún no está publicado, en orden de extracción:

1. **Lectura con esquema explícito.** Las partes `part-*.jsonl.gz` se leen con un `StructType` en el que cada campo es texto, en modo `PERMISSIVE` con `_corrupt_record`: una línea ilegible no aborta el job, se rechaza con R01.
2. **Normalización.** Instantes ISO-8601 con offset → UTC (`*_utc`); un instante sin offset o una fecha imposible queda nulo y lo rechaza R04 (`timeParserPolicy=CORRECTED`). Enteros, UUID y la fecha y hora **local de la clínica** con `from_utc_timestamp` y su zona IANA: `scheduled_start_local`, `scheduled_date_key`, `scheduled_month` y las claves locales de creación, cancelación y desenlace. La zona sale primero de las clínicas del lote y después de `dim_clinic` publicada.
3. **Reglas de calidad** (sección 2), compuestas en **una** proyección: cada registro obtiene la lista completa de reglas que incumple.
4. **Alcance.** Solo son hechos las citas que llegaron a `booked`: `held` se cuenta como diferida (`deferred`) y `released` como fuera de alcance (`out_of_scope`). Ninguna de las dos es un rechazo.
5. **Deduplicación dentro del lote.** Entre los candidatos válidos y en alcance, `row_number()` por clave de negocio con `version DESC` (empates por `updated_at` y por el texto crudo, para que el mismo lote siempre deje el mismo registro). Los duplicados exactos y las versiones menores del mismo lote se cuentan como `duplicate`.
6. **Conciliación antes de escribir.** Las citas leídas deben coincidir con el manifiesto y cumplir `leídas = válidas + rechazadas + diferidas + fuera de alcance + duplicadas`; si no, el lote no se escribe. `read` se mide sobre los registros crudos, independiente de la clasificación, así que un registro perdido o multiplicado por un join se detecta.
7. **Escritura.** Una partición por tabla y lote, `staging/stg_<fuente>/batch_id=<id>/`, y los rechazados de todas las fuentes en `quarantine/batch_id=<id>/` (un archivo Parquet por partición). Repetir el lote reescribe exactamente esas particiones y no toca las de otros lotes.

Las dimensiones (`clinics`, `professionals`, `services`, `specialties`) pasan por las reglas genéricas (R01, R02, R03, R04, R07) y se reducen a la versión máxima por clave. La conciliación de `run_metrics` es la de las citas, que son el hecho.

## 2. Reglas de calidad y cuarentena

Patrón Estrategia: cada regla es un objeto `Rule(rule_id, reason_code, condición, detalle)` y un validador compone cualquier lista de reglas (`domain/rules.py`, `application/validator.py`).

| Regla | `reason_code` | Rechaza cuando |
|---|---|---|
| R01 | `CORRUPT_RECORD` | La línea no es JSON legible (si es corrupta no se evalúan las demás reglas) |
| R02 | `MISSING_REQUIRED_FIELD` | Falta `appointment_id`, `tenant_id`, `professional_id`, `service_id`, `starts_at`, `ends_at`, `status`, `created_at` o `version` (en dimensiones: clave de negocio, `version` y, en clínicas, `timezone`) |
| R03 | `INVALID_UUID` | Un identificador no tiene formato UUID |
| R04 | `INVALID_TIMESTAMP` | Un instante no es legible o no tiene offset |
| R05 | `INVALID_INTERVAL` | `ends_at <= starts_at` |
| R06 | `UNKNOWN_STATUS` | Estado fuera de `held, released, booked, attended, no_show, cancelled, rescheduled` |
| R07 | `INVALID_VERSION` | `version < 1` |
| R08 | `INCONSISTENT_CANCELLATION` | `cancelled` sin `cancelled_at`, o `cancelled_at` con otro estado |
| R09 | `INCONSISTENT_OUTCOME` | `attended`/`no_show` sin `outcome_recorded_at`, o al revés |
| R10 | `UNRESOLVABLE_CLINIC` | La clínica no está en el lote ni en el warehouse (sin zona horaria no hay fechas locales) |
| R11 | `STALE_VERSION` | La versión es menor que la ya aplicada en el hecho (no es inválida: se deja rastro y el hecho no retrocede) |

Cada rechazo queda en `medicitas_stage.quarantine_records` con `rule_ids`, `reason_codes`, `reason_detail` (la explicación de cada motivo), la clave del registro y el registro crudo, que es la línea corrupta tal cual (R01) o el registro serializado con **solo** los campos del esquema de extracción. Un profesional, servicio o especialidad ausente no es un rechazo: genera un miembro inferido (sección 4.4).

## 3. Modelo estrella

```
                 dim_date (roles: creación, atención, cancelación, desenlace)
                     │
dim_clinic ──── fact_appointment ──── dim_professional (SCD2)
                     │         │
            dim_service   dim_appointment_status
```

### 3.1 Granularidad del hecho

`fact_appointment` es un **snapshot acumulativo**: una fila por cita de una clínica (`tenant_id`, `appointment_id`), que se actualiza en su lugar a medida que la cita avanza (reservada → atendida, ausente, cancelada o reprogramada). Cada fila guarda los hitos (`created_at_utc`, `scheduled_start_utc`, `cancelled_at_utc`, `outcome_recorded_at_utc`), las banderas `is_*` (0/1) que suman los indicadores, `lead_time_hours = (scheduled_start_utc − created_at_utc) / 3600`, la duración, el vínculo de reprogramación en ambos sentidos y el linaje (`applied_version`, `source_batch_id`, `published_at_utc`).

### 3.2 Dimensiones

| Dimensión | Tipo | Clave | Contenido |
|---|---|---|---|
| `dim_date` | Estática, con roles | `date_key` = `yyyymmdd` | 2020-01-01 a 2035-12-31 (5844 días) más `-1` "No aplica" y `-2` "Desconocida"; año, trimestre, mes y día en español, día ISO de la semana, fin de semana |
| `dim_clinic` | SCD1 | `xxhash64('clinic', tenant_id)` | Slug, nombre y zona horaria |
| `dim_service` | SCD1 | `xxhash64('service', tenant_id, service_id)` | Nombre, duración, especialidad desnormalizada, estado |
| `dim_professional` | **SCD2** | `xxhash64('professional', tenant_id, professional_id, valid_from_utc)` | Una fila por versión de especialidad con vigencia `[valid_from_utc, valid_to_utc)` |
| `dim_appointment_status` | Estática | `status_code` | Etiqueta en español, orden y si el estado entra en los denominadores de los indicadores b y c |

### 3.3 Claves sustitutas

Hash determinista `xxhash64` (BIGINT) con prefijo de tipo, calculado en Spark. La misma clave de negocio produce siempre la misma clave sustituta, así que reconstruir desde las mismas entradas escribe las mismas filas y no hace falta una secuencia persistida. Una colisión de hash es posible en teoría: la validación (sección 6) verifica que dos claves de negocio distintas nunca compartan clave y, si ocurre, aborta la publicación.

## 4. Reglas del modelo

### 4.1 Versiones y aplicación al hecho

Spark compara la versión mayor de cada cita en la corrida con la `applied_version` del hecho publicado:

| Caso | Resultado |
|---|---|
| Sin hecho publicado | `INSERTED` |
| Versión mayor | `UPDATED`: la fila se reescribe en su partición (en la nueva y en la anterior si cambió de mes) |
| Misma versión | `ALREADY_APPLIED`: no se reconstruye nada (repetir un lote no cambia el hecho) |
| Versión menor | `STALE`: R11 a cuarentena; el hecho no retrocede |
| Otra versión de la misma cita en un lote posterior de la corrida | `SUPERSEDED` |

Conciliación: `staged = inserted + updated + already_applied + stale + superseded`; `overlap_rows` = ya aplicadas + superadas.

### 4.2 SCD tipo 2 de `dim_professional`

La especialidad es el atributo histórico. Por cada profesional observado en un lote, comparado con su versión vigente:

| Situación | Acción |
|---|---|
| Sin versiones | Abre la primera: `[0001-01-01, 9999-12-31)`, que también cubre las citas creadas antes de la primera observación |
| La vigente es inferida | La completa con los atributos reales, con la misma clave y vigencia |
| Versión de origen no más nueva | Se ignora: un registro viejo o repetido nunca cambia la dimensión |
| Cambia el hash de la especialidad | Cierra la vigente en `replicated_at` (el instante en que el scheduler conoció el cambio) y abre otra desde ese instante |
| Mismo hash | No hay versión nueva; se actualiza `source_version` |

`display_name` y `status` son tipo 1 sobre todas las versiones (híbrido documentado), y `specialty_name` es siempre el nombre actual de la especialidad de cada versión. Repetir el mismo cambio no crea una versión (mismo hash); volver a una especialidad anterior sí es una versión nueva. Si una corrida aplica varios lotes, cada lote es una observación, en orden de extracción.

### 4.3 Asociación de un hecho con su versión

El instante de negocio es `created_at` de la cita: `professional_key` es la versión con `valid_from_utc ≤ created_at_utc < valid_to_utc`. Como `created_at` no cambia y las claves de versión son estables, un cambio de estado posterior (atender, cancelar) no mueve la cita a la versión vigente: el desglose por especialidad muestra la especialidad que tenía el profesional cuando se reservó. Lo comprueban `tests/unit/test_fact_planner.py` y `tests/acceptance/test_scd2_control_set.py` con citas antes y después de un cambio.

### 4.4 Miembros inferidos y desconocidos

Si una cita referencia un profesional, servicio o clínica que todavía no está en la dimensión, se crea un **miembro inferido** con la clave definitiva (la misma que tendrá el registro real), nombre `"Pendiente"` e `is_inferred = true`; cuando llega el registro real se completa sin cambiar la clave. El miembro `-2` "Desconocido" existe en todas las dimensiones como último recurso, para que ningún hecho apunte a una clave inexistente. `run_metrics.inferred_members` cuenta los inferidos presentes en cada publicación.

### 4.5 Reprogramaciones

`rescheduled_to_appointment_id` de una cita es la cita más reciente cuyo `rescheduled_from_id` apunta a ella. Si la cita de origen ya estaba publicada y no viene en el lote, su fila se reescribe (con la misma `applied_version`) para enlazarla, y su partición entra entre las afectadas. La cita nueva calcula su anticipación con su propio `created_at`.

## 5. Particionamiento y ubicaciones Parquet

Todas las tablas son **Parquet externas** registradas en el Hive Metastore, con `LOCATION` explícita en el volumen `medicitas-lakehouse` (montado en `/opt/medicitas/lake` en todos los servicios que lo usan). Hay tres espacios de ejecución con bases y raíces separadas: `main` (OLTP real → dashboard), `test` (conjunto de control y pruebas) y `perf` (conjunto de rendimiento).

| Capa | Base del catálogo | Ruta en `lake/<espacio>/` | Partición |
|---|---|---|---|
| Crudo | — (no catalogado) | `raw/<fuente>/batch_id=<id>/` | lote |
| Staging | `medicitas_stage[_test|_perf]` | `staging/stg_<fuente>/batch_id=<id>/` | `batch_id` |
| Cuarentena | `medicitas_stage…` | `quarantine/batch_id=<id>/` | `batch_id` |
| Dimensiones | `medicitas_dw…` | `warehouse/<dimensión>/pub=<publication_id>/` | sin partición; la tabla apunta a una publicación |
| Hecho | `medicitas_dw…` | `warehouse/fact_appointment/scheduled_month=YYYY-MM/pub=<publication_id>/` | `scheduled_month`; cada partición apunta a su publicación |
| Meta | `medicitas_meta…` | `meta/<tabla>/pub=<publication_id>/`, `meta/gate/{open,locked}/` | sin partición |

**Partición del hecho: mes local de la atención programada** (`scheduled_month`, `YYYY-MM` en la zona de la clínica). Es la dimensión por la que filtran el dashboard y los indicadores, así que una consulta por periodo lee solo los meses del periodo ([informe de rendimiento](performance-report.md)). Con unos miles de citas por mes, partir también por clínica crearía archivos muy pequeños; partir por día, todavía más. Un cambio de estado reescribe solo el mes de la cita (y el anterior si se reprogramó a otro mes).

Cada publicación escribe **directorios nuevos e inmutables** `pub=<publication_id>` y la visibilidad cambia moviendo la `LOCATION` en el catálogo, nunca sobrescribiendo archivos publicados ([protocolo de publicación](publication-protocol.md)). Antes de la primera publicación, cada tabla no particionada apunta a un directorio vacío `pub=initial`, nunca a la raíz de la tabla, para que un `pub=<id>` aún no publicado nunca se lea como dato publicado. Cada mes del hecho se escribe en un único archivo.

### 5.1 Reconstrucción de particiones afectadas

Las particiones afectadas son la unión de los meses **anterior y nuevo** de cada cita que cambió. Cada una se reconstruye completa: `previo − citas que salen + versiones nuevas que entran`, y se escribe en su `pub=<id>`. Las particiones no afectadas conservan su ubicación. El reproceso (`mode=reprocess`) reconstruye meses completos desde todos los lotes de staging con la versión máxima global de cada cita ([DAG](dag.md)).

## 6. Validaciones de integridad

Antes de que algo sea visible, la publicación se valida **leyendo lo escrito** tal como quedará expuesto. Si una validación falla, la publicación queda `FAILED`, nada visible cambia y los lotes siguen `STAGED`.

| Ámbito | Validación |
|---|---|
| Dimensiones | Clave sustituta única; ninguna colisión de hash (dos claves de negocio con la misma clave); `tenant_id` presente; una sola versión vigente por profesional; vigencias contiguas, sin huecos ni solapes, que empiezan en `0001-01-01` y terminan en `9999-12-31`; ningún intervalo vacío |
| Filas del hecho | Obligatorios presentes; `(tenant_id, appointment_id)` único; cada clave foránea existe en la dimensión que expondrá la publicación; estado conocido |
| Hecho completo | Ninguna cita publicada desaparece; `applied_version` nunca decrece; por partición afectada, `nuevo = previo − salientes + entrantes`, y cada fila entrante viene de los lotes o de otra partición |
| Meta | Compuerta con exactamente una fila y estado conocido; `load_status` con una fila por clínica real |

## 7. Idempotencia y orden

- **Mismo lote dos veces:** staging reescribe sus particiones; en el hecho todas sus versiones son `ALREADY_APPLIED`: no hay publicación de cambios y los indicadores no varían (CA3).
- **Versión vieja después de una nueva:** `STALE` con R11; el hecho conserva la nueva (CA5).
- **Reintento de una tarea:** staging, dimensiones y hechos se reescriben en las mismas ubicaciones con el mismo resultado (`published_at_utc` es el instante de creación de la publicación, igual en cada reintento). `run_metrics` se actualiza por `run_id`, nunca se suma.
- **Orden de los lotes:** siempre por orden de extracción; el SCD2 aplica cada lote como una observación.

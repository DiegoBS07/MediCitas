# Extracción por lotes

El extractor copia del OLTP a la zona cruda del lago las citas que cambiaron desde el lote anterior y las dimensiones completas. Cada lote queda **completo o descartado**: se escribe en un directorio temporal, se mide, se promueve con `rename` y solo entonces se registra como listo. El punto de control avanza únicamente después de validar el lote leído desde disco.

Código: `analytics-plane/etl/src/medicitas_analytics/` (`application/extract_batch.py`, `application/validate_raw_batch.py`, `infrastructure/oltp/`, `infrastructure/raw/`, `infrastructure/control/repository.py`). El extractor es Python con psycopg 3 y **solo serializa**: no transforma valores (las transformaciones son de Spark).

## 1. Esquema de extracción

Todas las fuentes salen del OLTP con dos cuentas de solo lectura propias (sección 5). Los instantes se escriben en ISO-8601 **con offset**, tal como los devuelve PostgreSQL; los UUID como texto; `change_xid` (`xid8`) como texto. Un tipo no previsto es un error del extractor, nunca una conversión silenciosa.

### 1.1 Citas (`appointments`, base `medicitas_scheduler`, tabla `scheduling.appointments`)

| Campo | Tipo de origen | Uso analítico |
|---|---|---|
| `appointment_id` | uuid | Clave de negocio de la cita |
| `tenant_id` | uuid | Clínica: aislamiento y RLS |
| `professional_id` | uuid | Dimensión profesional |
| `service_id` | uuid | Dimensión servicio |
| `starts_at`, `ends_at` | timestamptz | Atención programada y duración |
| `status` | text | Estado de la cita |
| `rescheduled_from_id` | uuid, nulo | Vínculo de reprogramación |
| `created_at` | timestamptz | Anticipación e instante de negocio del SCD2 |
| `updated_at` | timestamptz | Informativo (no se usa para el corte) |
| `cancelled_at`, `outcome_recorded_at` | timestamptz, nulos | Hitos del snapshot acumulativo |
| `version` | integer | Orden monotónico de las versiones de una cita |
| `change_xid` | xid8 | Marca de cambio que usa el corte incremental |

### 1.2 Dimensiones

| Fuente | Origen | Campos |
|---|---|---|
| `clinics` | `scheduling.tenants` (réplica del scheduler) | `tenant_id, slug, name, timezone, version, replicated_at` |
| `professionals` | `scheduling.catalog_professionals` | `professional_id, tenant_id, display_name, specialty_id, status, version, replicated_at` |
| `services` | `scheduling.catalog_services` | `service_id, tenant_id, specialty_id, name, duration_minutes, status, version, replicated_at` |
| `specialties` | `catalog.specialties` (base `medicitas_catalog`) | `specialty_id, tenant_id, name` |

Clínicas, profesionales y servicios se leen en el **mismo snapshot** que las citas: las llaves foráneas del scheduler garantizan que todo lo que una cita referencia existe en el lote. El nombre de la especialidad solo existe en el catálogo y se lee en otra conexión; si una especialidad todavía no llegó, el profesional o servicio recibe el nombre `"Pendiente"` (miembro inferido, ver [modelo dimensional](dimensional-model.md)). Las dimensiones son pequeñas y se leen completas en cada lote; el modelo detecta los cambios por versión y por hash.

### 1.3 Datos excluidos

Nunca se extraen `patient_id`, `cancel_reason`, sujetos de Keycloak (`*_by_subject`, `keycloak_subject`), `user_id`, `saga_id`, `license_number`, notas clínicas, auditoría, outbox ni datos de `identity.patients`. La exclusión es **estructural**: las cuentas de extracción solo tienen `SELECT` sobre las columnas de la tabla anterior, así que un `SELECT patient_id` o `SELECT *` falla con error de privilegios (lo comprueba `tests/integration/test_oltp_extraction_contract.py`) y `tests/integration/test_raw_privacy.py` revisa que ningún registro ni manifiesto tenga otra clave.

## 2. Corte inicial e incremental

### 2.1 Marca de cambio

La tabla de citas tiene `change_xid xid8 NOT NULL DEFAULT pg_current_xact_id()` con un índice B-tree, y el trigger `appointments_track_change` (`BEFORE UPDATE`) fija en cada actualización `version := OLD.version + 1` y `change_xid := pg_current_xact_id()`. El trigger sobrescribe lo que escriba la sentencia, así que la versión es monotónica aunque un servicio olvide incrementarla, y una transición rechazada por la máquina de estados no consume versión (detalle en [cambios sobre el OLTP](changes-from-stage-1.md)).

### 2.2 Algoritmo del lote *k*

1. `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` en el scheduler; la primera sentencia es `SELECT pg_current_snapshot()`, que fija el snapshot `S_k` de toda la transacción. La sesión trabaja en UTC.
2. Citas: en la carga inicial, todas; en un incremental, `WHERE change_xid >= :xmin_prev`, donde `xmin_prev` es el `xmin` del snapshot del último lote validado. Clínicas, profesionales y servicios en la misma transacción; especialidades en una conexión de solo lectura al catálogo.
3. Se escribe el lote (sección 3) y se registra en control con el snapshot completo, `xmin_from = xmin_prev` y `xmin_to = pg_snapshot_xmin(S_k)`.
4. Solo cuando el lote se valida desde disco, el punto de control de las cinco fuentes pasa a `xmin_to`, en la **misma transacción** que marca el lote `VALIDATED`.

### 2.3 Por qué no hay huecos

`xmin(S)` es el identificador de la transacción activa más antigua cuando se toma el snapshot. Toda versión de fila que no era visible en `S_{k-1}` la escribió una transacción que en ese momento estaba en curso (su xid es ≥ `xmin(S_{k-1})`) o que obtuvo su xid después (xid ≥ `xmax(S_{k-1})` ≥ `xmin(S_{k-1})`). Por lo tanto, el predicado `change_xid >= xmin(S_{k-1})` captura todo lo confirmado después del corte anterior, sin depender de relojes ni de que los `updated_at` lleguen en orden:

- **Empates.** No hay orden por tiempo ni por id, así que dos filas con el mismo `updated_at` no se pierden.
- **Confirmaciones tardías.** Una transacción abierta durante el lote *k* no es visible en `S_k`; su xid queda ≥ `xmin(S_k)` y la lee el lote *k+1*.
- **Solape.** Lo confirmado antes de `S_{k-1}` con xid en `[xmin, xmax)` se vuelve a leer en el lote siguiente. Esa relectura no duplica: Spark se queda con la versión mayor por cita y la compara con la ya aplicada (`overlap_rows` en `run_metrics` mide cuántas fueron releídas).
- **Sin pausa.** El corte no bloquea escrituras: las reservas siguen operando durante la extracción.

`tests/integration/test_extraction_cut.py` lo demuestra con dos conexiones: una transacción abierta durante el lote *k* no aparece en *k*, el punto de control no pasa su xid y la fila aparece en *k+1* con su nueva versión; un cambio confirmado con `change_xid ≥ xmin` está en *k* y se relee en *k+1* con la misma versión; una cancelación real hecha por la API aparece en el lote siguiente.

### 2.4 Carga histórica y transición al incremental

`mode=initial` lee todo bajo el snapshot `S0` y se rechaza si ya existe un punto de control. Los incrementales empiezan en `xmin(S0)`. Las escrituras que ocurren mientras se lee `S0` quedan fuera de `S0` y entran en el primer incremental; las que ya estaban confirmadas con xid en `[xmin(S0), xmax(S0))` se releen y se resuelven por versión. No hace falta detener el OLTP para la carga inicial.

## 3. Protocolo del lote

### 3.1 Disposición en el lago

```
lake/<espacio>/raw/_incoming/<batch_id>/<fuente>/part-NNNNN.jsonl.gz   # escritura temporal
lake/<espacio>/raw/<fuente>/batch_id=<batch_id>/part-NNNNN.jsonl.gz   # lote promovido
lake/<espacio>/raw/<fuente>/batch_id=<batch_id>/_manifest.json
```

`batch_id` = `<modo>-<yyyymmddThhmmssZ>-<xmax del snapshot>` (por ejemplo `incremental-20261206T150000Z-48213`). Los lotes de prueba usan `fixture-<UTC>-<n>` y los del generador de rendimiento `perf-<UTC>-<n>`. Si el id ya existe (un reintento en el mismo segundo sin escrituras en el OLTP obtiene el mismo `xmax`), el extractor espera al segundo siguiente.

Formato: JSON Lines comprimido con gzip, una fila de origen por línea. Las partes rotan cada 100 000 filas; cada parte se escribe con `mtime=0` en la cabecera gzip y su SHA-256 se calcula sobre los bytes comprimidos. Una fuente sin filas igual tiene un `part-00000.jsonl.gz` vacío, para que todos los lotes tengan la misma forma para Spark.

### 3.2 Manifiesto (`_manifest.json`)

Cada fuente lleva una copia idéntica del manifiesto del lote completo:

```json
{
  "batch_id": "incremental-20261206T150000Z-48213",
  "mode": "incremental",
  "schema_version": 1,
  "created_at_utc": "2026-12-06T15:00:00Z",
  "completed_at_utc": "2026-12-06T15:00:02Z",
  "snapshot": "48190:48213:48201",
  "xmin_from": "48100",
  "xmin_to": "48190",
  "sources": {
    "appointments": {"files": [{"name": "part-00000.jsonl.gz", "records": 120, "sha256": "…"}], "records": 120},
    "clinics": {"files": [{"name": "part-00000.jsonl.gz", "records": 3, "sha256": "…"}], "records": 3}
  },
  "status": "COMPLETE"
}
```

### 3.3 Estados en control (`raw_batch`)

```
WRITING ──► COMPLETE ──► VALIDATED
   │            └──────► FAILED      (no coincide con lo medido; el punto de control no se mueve)
   └──► ABANDONED                    (el siguiente intento limpia sus restos)
```

| Paso | Qué hace |
|---|---|
| 1. Recuperación | Los lotes `WRITING` y los directorios huérfanos de `_incoming` pasan a `ABANDONED` (con la lista de lo borrado en `error`) y se eliminan sus restos, incluidas las fuentes que ya se hubieran promovido |
| 2. Registro | `WRITING` con el snapshot, `xmin_from` y `xmin_to` |
| 3. Escritura | Partes en `_incoming/<batch_id>/<fuente>/` con `fsync` de archivos y directorios, manifiesto en cada fuente |
| 4. Promoción | `rename` de cada fuente a `raw/<fuente>/batch_id=<id>/` y `fsync` del directorio padre |
| 5. Cierre | `COMPLETE` en control con conteos, archivos (nombre, filas, SHA-256) y ruta |
| 6. Validación | Por lote `COMPLETE`, en orden de extracción: manifiestos legibles e idénticos entre fuentes, coherentes con control (modo, snapshot, ventana, versión de esquema, conteos), y por archivo SHA-256 y número de líneas medidos **desde disco**. Todo coincide → `VALIDATED` + punto de control; si no, `FAILED` con el motivo |

Con cinco fuentes no existe un único `rename` atómico; la señal de lote listo es el estado `COMPLETE`/`VALIDATED` en control, nunca la existencia de archivos. Spark solo lee lotes `VALIDATED`.

### 3.4 Punto de control (`extraction_checkpoint`)

Una fila por fuente con `last_batch_id`, `snapshot`, `snapshot_xmin` y `advanced_at`. Solo avanza hacia adelante y solo en la transacción que marca el lote `VALIDATED`; si el lote falla, el siguiente incremental vuelve a leer desde el mismo `xmin` y no se pierde nada.

## 4. Fallas, repetición e idempotencia

| Situación | Resultado |
|---|---|
| Falla a mitad de escritura (`extract.after_n_rows:N`) o antes de promover (`extract.before_rename`) | El lote queda `WRITING`, nada promovido, sin punto de control. El reintento lo marca `ABANDONED`, borra sus restos y produce un lote nuevo `VALIDATED` con todas las filas |
| Proceso terminado con `SIGKILL` a mitad de escritura | Igual que el caso anterior: el extractor nunca limpia "en caliente", así que una caída real y una falla inyectada siguen el mismo camino |
| Archivo alterado en disco después de `COMPLETE` | La validación lo detecta (SHA-256 o conteo) → `FAILED`, el punto de control no se mueve |
| Revalidar un lote `VALIDATED` | No hace nada (reintento seguro) |
| Un lote se entrega dos veces (mismo contenido, otro id) | Spark descarta las versiones ya aplicadas: los hechos y los indicadores no cambian (CA3) |
| Dos extracciones simultáneas | Imposible: el DAG tiene `max_active_runs=1` y un lease por espacio que todo job que escribe verifica ([DAG](dag.md)) |

Los puntos de falla solo se aceptan en los espacios `test` y `perf`; en `main` el job termina con código 2 sin crear lotes. Pruebas: `tests/integration/test_extraction_recovery.py` (fallas inyectadas, `SIGKILL`, lote alterado) y `tests/unit/test_raw_zone.py`.

## 5. Cuentas de extracción

| Rol | Base | Privilegios | Sesión |
|---|---|---|---|
| `sch_etl_extractor` | `medicitas_scheduler` | `CONNECT`, `USAGE` sobre `scheduling`, `SELECT` por columna exactamente según la sección 1, política permisiva `etl_extraction FOR SELECT … USING (true)` en las cuatro tablas; `NOBYPASSRLS`, sin escritura | `default_transaction_read_only = on`, `search_path = scheduling, app`, `statement_timeout = 120s`, `idle_in_transaction_session_timeout = 60s` |
| `cat_etl_extractor` | `medicitas_catalog` | `CONNECT`, `USAGE` sobre `catalog`, `SELECT (id, tenant_id, name)` en `specialties` con su política `etl_extraction` | Igual, con `search_path = catalog, app` |

La política propia permite leer todas las clínicas sin `app.tenant_id` y sin `BYPASSRLS`; las políticas `tenant_isolation` existentes siguen aplicando a todos los demás roles. Las contraseñas llegan por entorno (`SCH_ETL_EXTRACTOR_PASSWORD`, `CAT_ETL_EXTRACTOR_PASSWORD`).

## 6. Comandos

Dentro de `airflow-scheduler` (o de `analytics-tests`); el DAG los ejecuta como tareas `extract_batch` y `validate_raw_batch`:

```
python -m medicitas_analytics.jobs.extract --mode initial|incremental [--env main|test|perf] [--fault-point extract.after_n_rows:100]
python -m medicitas_analytics.jobs.validate_raw [--mode …] [--env …] [--batch-id <id>]
```

Códigos de salida: 0 éxito; 1 falla transitoria (se reintenta); 2 configuración inválida; 3 error de datos o de estado (no se reintenta).

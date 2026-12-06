# DAG de Airflow: `medicitas_olap_pipeline`

Un único DAG parametrizado orquesta todo el pipeline: recuperación, extracción, validación, staging, dimensiones, hechos, validación de la publicación, publicación con compuerta, invalidación de la caché de Superset, limpieza y registro de la corrida. Cada fase es una tarea que corre un job real del proyecto en su propio proceso; el estado vive en la base de control y por XCom solo viajan identificadores.

Código: `analytics-plane/dags/medicitas_olap_pipeline.py` (el DAG) y `analytics-plane/etl/src/medicitas_analytics/jobs/orchestration.py` (parámetros, comandos y clasificación de fallas, probados sin Airflow). Airflow 3.3.2 con `LocalExecutor` y metadatos en PostgreSQL.

## 1. Programación

| Propiedad | Valor | Por qué |
|---|---|---|
| `schedule` | `0 * * * *` (cada hora) | Frecuencia de lote; el dashboard no es tiempo real y lo dice |
| `catchup` | `False` | Despausar no dispara las horas pasadas: cada incremental lee todo lo pendiente desde el punto de control |
| `is_paused_upon_creation` | `True` | La pila arranca sin cargar nada; el operador decide cuándo hacer la carga inicial |
| `max_active_runs` | 1 | Una corrida a la vez; además, un lease por espacio en la base de control |
| Reintentos | 2, con backoff exponencial desde 30 s (máximo 10 min) | Solo para fallas transitorias (sección 4) |
| `execution_timeout` | 1 h por tarea | Una tarea colgada no bloquea el DAG indefinidamente |

## 2. Tareas

```
recover_pending_publication → acquire_pipeline_lease (setup) → choose_input (rama por mode)
  ├─ incremental | initial : extract_batch → validate_raw_batch        (batch_id por XCom)
  ├─ fixture               : register_fixture_batches → validate_fixture_batches
  └─ reprocess             : select_reprocess_scope
→ spark_stage_batch → spark_build_dimensions → spark_build_facts → spark_validate_publication
→ lock_gate → spark_publish → refresh_thrift_metadata → unlock_gate
→ invalidate_superset_cache → gc_publications
→ record_run_metrics (teardown) → release_pipeline_lease (teardown)
```

| Tarea | Job | Qué hace |
|---|---|---|
| `recover_pending_publication` | `recover` | Termina o deshace una publicación interrumpida y abre la compuerta si quedó cerrada ([protocolo](publication-protocol.md#43-recuperar-primera-tarea-de-cada-corrida)) |
| `acquire_pipeline_lease` | — | Toma el lease del espacio (hasta 3 intentos si está ocupado) |
| `choose_input` | — | Elige la rama según `mode` |
| `extract_batch` | `extract` | Lote crudo con corte por snapshot ([extracción](extraction.md)); devuelve el `batch_id` |
| `validate_raw_batch` | `validate_raw` | Mide el lote desde disco, lo marca `VALIDATED` y avanza el punto de control |
| `register_fixture_batches`, `validate_fixture_batches` | `register_fixtures`, `validate_raw` | Registran lotes ya preparados (conjunto de control o de rendimiento) con el mismo protocolo; solo en `test`/`perf` |
| `select_reprocess_scope` | — | Valida el alcance del reproceso (periodo o lotes); no extrae |
| `spark_stage_batch` | `stage_batch` (Spark) | Staging, calidad, cuarentena y deduplicación ([transformación](dimensional-model.md#1-staging-tipado-normalización-y-deduplicación)); abre la fila de la corrida en `run_metrics` |
| `spark_build_dimensions` | `build_dimensions` (Spark) | Abre la publicación y escribe las dimensiones (SCD1 y SCD2) |
| `spark_build_facts` | `build_facts` (Spark) | Escribe los meses afectados del hecho |
| `spark_validate_publication` | `validate_publication` (Spark) | Tablas meta y validación completa (sin reintentos: una falla es de datos) |
| `lock_gate`, `spark_publish`, `refresh_thrift_metadata`, `unlock_gate` | `publish --step …` | Compuerta, swaps registrados en el diario, `REFRESH TABLE` y apertura |
| `invalidate_superset_cache` | `invalidate_superset_cache` | Solo en `main`: actualiza los datasets expuestos para que los gráficos se recalculen |
| `gc_publications` | `gc_publications` | Borra directorios de publicaciones que ya no se necesitan |
| `record_run_metrics` | `record_run_metrics` | Estado final `SUCCESS`/`FAILED` de la corrida, con las tareas que fallaron |
| `release_pipeline_lease` | — | Libera el lease |

Las tareas que corren jobs usan `PipelineJobOperator` (un `BashOperator`): los jobs de Spark se lanzan con `spark-submit --master local[${SPARK_LOCAL_CORES}] --driver-memory ${SPARK_DRIVER_MEMORY}` dentro de `airflow-scheduler`, y el resto con `python -m`. Así cada job es un proceso independiente con sus logs JSON, reejecutable solo, y su código de salida decide qué hace Airflow. Los valores que se interpolan en Bash pasan por el filtro `shell` (`shlex.quote`).

## 3. Parámetros

Definidos como JSON Schema (`PIPELINE_PARAMS`), así la UI y la API los validan; las reglas cruzadas se validan al empezar la corrida y una combinación inválida la falla sin reintentos.

| Parámetro | Valores | Regla |
|---|---|---|
| `mode` | `incremental` (por defecto), `initial`, `reprocess`, `fixture` | — |
| `env` | `main` (por defecto), `test`, `perf` | Espacio de ejecución: bases, raíz del lago y esquema de control propios |
| `period_from`, `period_to` | `YYYY-MM` | `reprocess` por periodo: ambos, en orden |
| `batch_ids` | lista de ids | `reprocess` por lotes ya aplicados (alternativa al periodo) |
| `fixture_path` | carpeta | `fixture`: obligatoria; solo en `test`/`perf` |
| `fault_point` | `extract.after_n_rows[:N]`, `extract.before_rename`, `stage.after_write`, `publish.after_k_swaps[:K]`, `publish.before_unlock` | Solo en `test`/`perf`; llega a sus jobs **solo en el primer intento** |

### Modos

- **`initial`**: carga histórica bajo un snapshot; se rechaza si ya hay punto de control.
- **`incremental`**: lo que cambió desde el punto de control. Es el modo de las corridas horarias. Sin cambios, el lote sale vacío, no se abre publicación y los datos publicados no cambian.
- **`reprocess`**: no extrae. Reconstruye meses completos desde todos los lotes de staging con la versión máxima global de cada cita (`spark_build_dimensions --batch-ids=all`, `spark_build_facts --rebuild-months=…` o `--rebuild-batches=…`), con el mismo diario, validación y compuerta. Corrige un periodo sin editar código.
- **`fixture`**: registra lotes ya preparados, con el mismo protocolo que una extracción; lo usan el conjunto de control (`test`) y el de rendimiento (`perf`).

## 4. Fallas y reintentos

Cada job termina con un código que clasifica la falla:

| Código | Significado | Qué hace Airflow |
|---|---|---|
| 0 | Éxito | Sigue |
| 1 (u otro, p. ej. 137 por `SIGKILL`) | Falla transitoria: conexión, proceso terminado, falla inyectada | `AirflowException` → se reintenta (2 veces, backoff exponencial) |
| 2 | Configuración inválida (parámetros, entorno, falla inyectada en `main`) | `AirflowFailException` → falla sin reintentos |
| 3 | Error de datos o de estado: lote inválido, staging que no concilia, publicación que no valida o en estado incorrecto, lease ajeno, fixture mal formado | `AirflowFailException` → falla sin reintentos (reintentar no lo arregla) |

Los reintentos son seguros porque cada tarea es idempotente: reescribe sus mismas ubicaciones, reutiliza la publicación abierta y actualiza `run_metrics` por `run_id`. Un `fault_point` se inyecta solo en el primer intento (`ti.try_number == 1` en la plantilla del comando), así que una falla inyectada demuestra un reintento exitoso en vez de repetirse.

Si una tarea falla definitivamente, las siguientes quedan `upstream_failed`, la corrida queda `failed` y los dos *teardowns* corren igual: `record_run_metrics` deja `FAILED` con la lista de tareas que fallaron y `release_pipeline_lease` libera el lease. La corrida siguiente empieza por `recover_pending_publication`.

## 5. Concurrencia

- `max_active_runs=1`: un segundo disparo espera en cola hasta que termina el primero.
- **Lease** en `pipeline_lease` por espacio, tomado bajo `pg_try_advisory_xact_lock` con expiración. Todo job que escribe verifica y renueva el lease de su corrida (`MEDICITAS_LEASE_OWNER` = `run_id`); sin él sale con código 3. Solo su dueño lo libera; un lease vencido (una corrida que murió) lo toma la siguiente, cuya primera tarea recupera.
- `recover_pending_publication` corre antes del lease, pero se niega si otra corrida viva lo tiene.

## 6. Métricas y logs

- **`run_metrics`** (base de control): una fila por corrida con modo, lotes, publicación, conteos de conciliación (`rows_read = rows_valid + rows_rejected + rows_deferred + rows_out_of_scope + rows_duplicate`), insertadas, actualizadas, atrasadas, solape, miembros inferidos, particiones afectadas, rechazos por motivo, duración por tarea y estado final.
- **`meta.pipeline_runs`**: el historial de corridas publicadas, visible en el dashboard "Operación del pipeline" (solo administradores).
- **Logs JSON**: cada job escribe una línea JSON por evento con solo los campos que pasa explícitamente (identificadores, conteos, rutas, estados; nunca registros ni secretos). Airflow los muestra por tarea e intento en la UI y en la API REST. Un ejemplo real con falla, reintento y recuperación está en `docs/analytics/evidence/logs/`.
- **Historial**: la UI (`http://127.0.0.1:8081`) y la API (`GET /api/v2/dags/medicitas_olap_pipeline/dagRuns`) muestran cada corrida con su `conf`, estado, duración e intentos por tarea.

## 7. Cómo dispararlo

Desde la línea de comandos del scheduler:

```bash
docker compose exec airflow-scheduler airflow dags unpause medicitas_olap_pipeline
docker compose exec airflow-scheduler airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"initial"}'
docker compose exec airflow-scheduler airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"reprocess","period_from":"2026-11","period_to":"2026-12"}'
```

En Windows PowerShell 5.1, las comillas dobles dentro del JSON se escriben `\"` (por ejemplo `--conf '{\"mode\":\"initial\"}'`); en Bash, Git Bash y PowerShell 7.3 o posterior se escriben tal cual.

Por la API REST: `POST /api/v2/dags/medicitas_olap_pipeline/dagRuns` con `{"dag_run_id": "…", "logical_date": null, "conf": {…}}` y un token de `POST /auth/token`. Desde la UI: botón *Trigger* con el formulario de parámetros.

Al despausar el DAG, Airflow crea además la corrida programada de la hora en curso. Si todavía no hay carga inicial, esa corrida `incremental` falla con código 3 ("no checkpoint yet (run --mode initial)") sin reintentos: es el comportamiento esperado. El procedimiento completo está en [operations.md](operations.md).

## 8. Pruebas

- `tests/unit/test_orchestration.py`: parámetros por defecto e inconsistentes, meses de un periodo, comandos, clasificación del código de salida y el DAG parseado por Airflow (cron, catch-up, pausa, concurrencia, reintentos, orden de fases, ramas, setup/teardowns, lease y fallas solo en el primer intento).
- `tests/integration/test_pipeline_dag.py`: corridas reales por la API REST en el espacio `test`: entrada inválida (falla sin reintento, teardowns que registran `FAILED` y liberan el lease), falla inyectada en staging y reintento exitoso, dos disparos simultáneos (el segundo espera), reproceso de todos los meses con las mismas citas visibles.

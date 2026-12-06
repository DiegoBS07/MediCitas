# Plano analítico (`analytics-plane/`)

Código de la capa OLAP de MediCitas: extracción incremental del OLTP, ETL con PySpark orquestado por Airflow, warehouse dimensional en Parquet catalogado en Hive Metastore, Spark SQL por Spark Thrift Server y dashboard en Apache Superset con aislamiento por clínica.

La documentación del diseño, la operación y la evidencia está en [`docs/analytics/`](../docs/analytics/README.md). Para levantar la pila, cargar el warehouse y ejecutar las pruebas, ver [operations.md](../docs/analytics/operations.md). Este archivo describe cómo está organizado el código.

El plano es Python/Spark y está **fuera** del monorepo Node: no figura en los `workspaces` de `package.json` ni en las referencias de `tsconfig*.json`, y Vitest no lo incluye. Sus imágenes se construyen con `analytics-plane/` como contexto y su propio `.dockerignore`; el `.dockerignore` raíz lo excluye del contexto de las imágenes OLTP.

## 1. Estructura

```
analytics-plane/
  docker/{spark,hive-metastore,airflow,superset}/Dockerfile   imágenes propias sobre las imágenes oficiales
  docker/conf/                                                spark-defaults.conf, hive-site (plantilla del HMS y de cliente), superset_config.py
  bootstrap/analytics-db/                                     roles y bases de analytics-postgres
  bootstrap/control/                                          Flyway de analytics_control (esquemas control, control_test, control_perf)
  bootstrap/warehouse/warehouse-ddl.sh                        raíces y permisos del lago + DDL del catálogo por espacio
  bootstrap/{airflow,superset}/                               inicialización one-shot de Airflow y Superset
  etl/                                                        paquete medicitas_analytics (pyproject.toml con dependencias fijadas)
  dags/medicitas_olap_pipeline.py                             el DAG
  sql/ddl/                                                    DDL del catálogo: bases, compuerta, staging, warehouse, meta, vistas
  sql/indicators/                                             consultas Spark SQL versionadas de los indicadores a–d
  superset/bundle/                                            exportación versionada de datasets, gráficos y dashboards
  superset/provision/                                         provisión de la conexión, roles, cuentas y RLS
  benchmarks/                                                 experimento de optimización
  tests/{unit,integration,acceptance,fixtures,expected}/      pruebas, conjunto de control y resultados esperados
  pytest.ini                                                  marcadores y opciones de pytest
```

## 2. Imágenes y configuración

| Imagen | Base | Qué agrega |
|---|---|---|
| `medicitas/spark:local` | `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` | `spark-defaults.conf` y `hive-site` de cliente; crea `/home/spark` (la imagen base deja al usuario sin home y beeline no podía guardar su historial). La usan `warehouse-ddl` y `spark-thrift-server` |
| `medicitas/hive-metastore:local` | `apache/hive:3.1.3` | Reemplaza el driver JDBC de PostgreSQL de la imagen (9.4.1208, no autentica con SCRAM-SHA-256) por el 42.7.15 con su SHA-256 verificado; `render-config.sh` genera `hive-site.xml` desde la plantilla al arrancar, con escape XML de la contraseña |
| `medicitas/airflow:local` | `apache/airflow:3.3.2-python3.11` | `openjdk-17-jre-headless` y el paquete `medicitas_analytics`. Airflow 3.3.2 está sobre Debian 12, que trae Java 17; la línea 3.4 está sobre Debian 13, que solo trae Java 21, no soportado oficialmente por Spark 3.5 |
| `medicitas/analytics-tests:local` | objetivo del mismo Dockerfile | El runtime de Airflow más el extra `test` (pytest): las herramientas de prueba no quedan en la imagen del pipeline |
| `medicitas/superset:local` | `apache/superset:5.0.0` | PyHive, `thrift`, `thrift-sasl`, `pure-sasl` y `psycopg2` instalados con `uv` en `/app/.venv` (la imagen no trae drivers ni `pip`) |

- **Configuración de Spark** (`docker/conf/spark-defaults.conf`): catálogo Hive en `thrift://hive-metastore:9083`, sesión en UTC y `umask 002` para que lo que escribe un servicio siga siendo escribible por los demás (grupo común 1500 del lago).
- **Thrift Server**: arranca con `spark.sql.hive.thriftServer.singleSession=true` y `spark.sql.metadataCacheTTLSeconds=10` (sección 9).
- **Superset** (`docker/conf/superset_config.py`): lo lee todo del entorno; caché `FileSystemCache` en el volumen `medicitas-superset-home`; plantillas Jinja desactivadas.
- **Airflow**: la URI del metadato la construye `docker/airflow/metadata-db-uri.py` desde el entorno y codifica la contraseña para URL. El script no imprime salto de línea final, porque Airflow usa la salida tal cual.
- **Copias de trabajo en OneDrive**: las carpetas pueden llegar de solo lectura al contexto de build. El Dockerfile de Airflow copia el paquete a `/tmp`, le da permiso de escritura e instala desde ahí.

Los servicios del compose, su cadena de arranque, volúmenes y redes están en [architecture.md](../docs/analytics/architecture.md#3-servicios).

## 3. Paquete `medicitas_analytics`

Arquitectura por capas: `domain` no depende de infraestructura; `application` contiene los casos de uso, que reciben sus dependencias por constructor a través de puertos (protocolos); `infrastructure` implementa los adaptadores; `jobs` es la raíz de composición de cada tarea. `tests/unit/test_package_layout.py` comprueba que las capas se importan.

| Área | Módulos | Responsabilidad |
|---|---|---|
| Configuración | `config/spaces.py`, `config/lake.py`, `config/settings.py` | `ExecutionSpace` (`main`, `test`, `perf`: esquema de control y bases del catálogo de cada uno), `LakePaths` (todas las rutas del lago) y `AnalyticsConfig` inmutable. Las conexiones salen de las variables `AIRFLOW_CONN_*` en JSON; `repr` nunca muestra contraseñas |
| Extracción | `domain/sources.py`, `domain/batches.py`, `domain/manifest.py`, `infrastructure/oltp/`, `infrastructure/raw/`, `application/extract_batch.py`, `application/validate_raw_batch.py` | Fuentes y columnas permitidas, `BatchId`, estados del lote y manifiesto. Lectura `REPEATABLE READ READ ONLY` con `pg_current_snapshot()` como primera sentencia y cursores de servidor; serializador JSON explícito; partes `jsonl.gz` con SHA-256, `fsync`, manifiesto y `rename`; validación que vuelve a medir el lote desde disco |
| Control | `infrastructure/control/repository.py`, `metrics.py`, `publications.py`, `lease.py` | Lotes y punto de control (`mark_validated_and_advance` marca `VALIDATED` y avanza el checkpoint en la misma transacción), `run_metrics` (upsert por `run_id`: un reintento reemplaza los contadores), diario de publicación y lease del pipeline |
| Staging y calidad | `domain/schemas.py`, `domain/normalization.py`, `domain/rules.py`, `domain/appointments.py`, `domain/reconciliation.py`, `application/validator.py`, `application/staging/`, `application/stage_batch.py`, `infrastructure/staging/` | Esquemas explícitos, normalización a UTC y fechas locales de la clínica, reglas R01–R10 (patrón Estrategia) compuestas en una proyección, alcance, deduplicación por versión con desempate determinista, conciliación y escritura de una partición por tabla y lote |
| Dimensiones | `domain/warehouse.py`, `domain/surrogate_keys.py`, `application/dimensions/` | Esquemas del warehouse y miembros especiales, claves `xxhash64` y hash de la especialidad; SCD1 de clínica y servicio, SCD2 de profesional (tabla de acciones en el docstring de `professional.py`), miembros inferidos, `dim_date`, `dim_appointment_status` y validaciones |
| Hechos | `domain/facts.py`, `application/facts/` | `FactPlanner`: versión por cita, filas del hecho, vínculos de reprogramación, particiones afectadas y reproceso; validación de obligatorios, unicidad y FK |
| Publicación | `domain/publications.py`, `application/publication/`, `infrastructure/catalog/`, `infrastructure/warehouse/` | Tablas meta y validación de la publicación; compuerta; roll-forward y roll-back a partir del diario; `publish`, `recover` y recolección (K = 3); fachada idempotente del metastore sobre un `SqlRunner` (`spark.sql` o el Thrift Server); directorios `pub=<id>` |
| Indicadores | `domain/indicators.py`, `jobs/run_indicator.py` | Validación estricta de los parámetros (UUID, fechas, desglose de una lista blanca) antes de ejecutar las consultas de `sql/indicators` en el Thrift Server |
| Orquestación | `jobs/orchestration.py`, `jobs/common.py`, `domain/errors.py`, `application/register_fixture_batches.py` | Reglas del DAG sin Airflow (parámetros, meses de un periodo, comando de cada job, clasificación del código de salida), guardas del lease, `DataError` y registro de lotes preparados (modo `fixture`) |
| Transversal | `infrastructure/faults.py`, `infrastructure/structured_logging.py`, `infrastructure/spark/session.py`, `infrastructure/superset/cache.py` | Inyección de fallas `punto[:N]` (rechazada en `main`), logs JSON con solo los campos explícitos, fábrica de `SparkSession` y la invalidación de caché de Superset |
| Generador | `generators/performance.py` | Conjunto de rendimiento con semilla, en PySpark: cada valor es función pura de la semilla y del número de fila |
| Herramientas | `tools/traceability.py` | Genera `docs/analytics/testing.md` desde los reportes JUnit (solo biblioteca estándar) |

Todo el procesamiento de datos es PySpark: `tests/unit/test_no_pandas.py` comprueba que ningún módulo importa pandas ni usa `toPandas` o UDF de pandas.

## 4. Jobs

Cada tarea del DAG ejecuta un job en su propio proceso: `spark-submit --master local[N]` para los que procesan datos y `python -m` para el resto. Todos aceptan `--env main|test|perf` y, los que escriben, `--run-id`/`--dag-run-id`.

| Job | Tipo | Qué hace |
|---|---|---|
| `extract` | Python | `--mode initial|incremental`: lote crudo bajo snapshot |
| `validate_raw` | Python | Valida los lotes `COMPLETE` en orden (o `--batch-id`) y avanza el checkpoint |
| `register_fixtures` | Python | Registra lotes preparados (`--fixture-path`), solo en `test` y `perf` |
| `stage_batch` | Spark | Staging, calidad y cuarentena de los lotes `VALIDATED` aún no publicados |
| `build_dimensions` | Spark | Abre o reutiliza la publicación y prepara las dimensiones (`--batch-ids=all` en reproceso) |
| `build_facts` | Spark | Prepara las particiones afectadas del hecho (`--rebuild-months` o `--rebuild-batches` en reproceso) |
| `validate_publication` | Spark | Tablas meta y validación completa de la publicación |
| `publish` | Python (Thrift) | `--step lock|swap|refresh|unlock|all`: compuerta, intercambios, `REFRESH TABLE` |
| `recover` | Python (Thrift) | Termina o deshace una publicación interrumpida y abre la compuerta |
| `gc_publications` | Python | Borra directorios `pub=<id>` que nada referencia (`--keep 3`, `--dry-run`) |
| `invalidate_superset_cache` | Python | Actualiza los datasets expuestos de Superset (solo `main`) |
| `record_run_metrics` | Python | Estado final de la corrida en `run_metrics` |
| `run_indicator` | Python (Thrift) | `--indicator a|b|c|d --tenant-id … --period-from … --period-to … --breakdown none|professional|service`: una línea JSON por fila |

Códigos de salida: 0 éxito; 1 falla transitoria (conexión, proceso terminado, falla inyectada), que el DAG reintenta; 2 configuración inválida y 3 error de datos o de estado, que fallan sin reintento. Detalle en [dag.md](../docs/analytics/dag.md#4-fallas-y-reintentos).

```bash
docker compose run --rm analytics-tests python -m medicitas_analytics.jobs.run_indicator --indicator b \
  --tenant-id 10000000-0000-4000-8000-000000000001 --period-from 2026-10-01 --period-to 2026-12-31 --breakdown professional
```

## 5. DAG

`dags/medicitas_olap_pipeline.py` declara las tareas, la rama por modo, los reintentos y el lease. `PipelineJobOperator` es un `BashOperator` que ejecuta un job y traduce su código de salida: 1 → `AirflowException` (se reintenta), 2 o 3 → `AirflowFailException` (falla sin reintentos). Los valores que se interpolan en Bash pasan por `shlex.quote`. `fault_point` llega a los jobs solo en el primer intento (`ti.try_number == 1`), para que una falla inyectada demuestre un reintento exitoso. Las tareas de control (lease, rama, alcance del reproceso, registro final) son `@task`. Diseño completo en [dag.md](../docs/analytics/dag.md).

## 6. Catálogo y consultas

| Archivo | Contenido |
|---|---|
| `sql/ddl/00_databases.sql` | Las bases `medicitas_stage`, `medicitas_dw` y `medicitas_meta` de cada espacio (sufijos `''`, `_test`, `_perf`) con `LOCATION` en su lago |
| `sql/ddl/01_gate.sql` | Compuerta: tablas `publication_gate_open`/`_locked` con ubicación fija y `publication_gate` apuntando a una de ellas |
| `sql/ddl/10_stage.sql` | Tablas de staging y `quarantine_records`, particionadas por `batch_id` |
| `sql/ddl/20_dw.sql`, `21_meta.sql` | Dimensiones, `fact_appointment` (`PARTITIONED BY (scheduled_month)`), `load_status` y `pipeline_runs`. Las tablas no particionadas nacen apuntando a un directorio vacío `pub=initial` |
| `sql/ddl/30_views.sql` | Vistas expuestas, protegidas por la compuerta con doble chequeo |
| `sql/indicators/*.sql` | Indicadores a–d con los marcadores `:warehouse`, `:tenant_id`, `:period_from`, `:period_to` y `:breakdown` |

`warehouse-ddl` concatena los archivos de `sql/ddl/` en orden y ejecuta una sola aplicación `spark-sql` por espacio con `--hivevar env_suffix` y `--hivevar lake_root`. Todo es `IF NOT EXISTS` o `CREATE OR REPLACE VIEW`: reejecutarlo en cada `up` no cambia nada, salvo volver a escribir las dos filas fijas de la compuerta ([limitations.md](../docs/analytics/limitations.md#2-publicación-y-consulta)). Las tablas, columnas y vistas están en [data-dictionary.md](../docs/analytics/data-dictionary.md).

## 7. Superset

- **`superset-init`** (`bootstrap/superset/superset-init.sh`): `superset db upgrade` → `superset init` → `provision.py --phase base` (administrador y conexión "MediCitas Warehouse" con `allow_dml=false` y `expose_in_sqllab=false`) → zip del bundle con la URI de la conexión inyectada → `superset import-dashboards` → `provision.py --phase access` (rol `clinic_viewer`, roles `clinic_<slug>` con su regla RLS, cuentas `admin.<slug>` de `superset/provision/clinics.json` y la cuenta del pipeline). Cada paso es idempotente y fija los permisos de cada rol exactamente, así que un permiso agregado a mano desaparece en el siguiente arranque.
- **Bundle** (`superset/bundle/medicitas/`): YAML de exportación de Superset con 3 datasets, 8 gráficos y 2 dashboards; la URI de la conexión es `${SUPERSET_WAREHOUSE_URI}`.
- **Cambiar los dashboards**: `superset/bundle/build_bundle.py` es una herramienta de desarrollo (no corre en `up`) que crea o actualiza los objetos por la API REST como administrador y vuelve a exportar el YAML. Después de cambiarlo, `docker compose run --rm superset-init` los reimporta. Los gráficos del layout deben llevar `uuid` y `sliceName`; sin ellos la importación deja tarjetas sin título.

Permisos, cuentas y RLS en [security.md](../docs/analytics/security.md); dashboard y filtros en [indicators.md](../docs/analytics/indicators.md).

## 8. Pruebas

| Carpeta | Qué contiene |
|---|---|
| `tests/unit/` | Lógica de dominio y casos de uso con dobles y una `SparkSession` local con catálogo en memoria (la misma fábrica de los jobs); DDL aplicado a un catálogo en memoria y comparado con los esquemas del código |
| `tests/integration/` | Jobs reales en el espacio `test` contra el OLTP, el metastore y el Thrift Server; contrato de extracción del OLTP; corridas reales del DAG por la API REST de Airflow; seguridad de Superset con sesiones como las de un navegador |
| `tests/acceptance/` | Criterios CA1–CA8 y SCD2 recorriendo la pila como un operador (DAG, Thrift Server, API gateway) |
| `tests/fixtures/control/` | Conjunto de control escrito a mano (`source/`) y sus lotes crudos (`batches/`), empaquetados por `build_control_batches.py` con SHA-256 reproducibles |
| `tests/expected/` | Derivación manual de cada resultado esperado del conjunto de control (`control-walkthrough.md`) y valores de los indicadores (`indicators.yaml`) |

- **Marcadores** (`pytest.ini`, con `--strict-markers`): `e2("E2-n")` y `ca("CAn")` asocian la prueba a un requisito del enunciado, `scd2` al módulo de historia y `slow` a las que necesitan la pila completa o corridas del DAG.
- **Matriz.** `tests/conftest.py` guarda en el reporte JUnit los marcadores y el docstring de cada prueba (`junit_family = xunit1`). `tools/traceability.py` genera [testing.md](../docs/analytics/testing.md) desde esos reportes: los docstrings son la descripción de cada prueba en la matriz.
- **Soporte compartido**: `tests/integration/space_support.py` vacía el espacio `test` y se niega a tocar otro; `warehouse_support.py` deja vacío su warehouse; `airflow_support.py` es el cliente REST de Airflow; `tests/acceptance/gateway_support.py` obtiene tokens de Keycloak y opera por el API gateway.
- Las fuentes se montan de solo lectura en `analytics-tests`, así que pytest corre sin caché ni `.pyc`.

Comandos en [operations.md](../docs/analytics/operations.md#6-pruebas-conjuntos-de-datos-y-experimento).

## 9. Experimento de optimización

`benchmarks/` mide la poda de particiones del hecho frente a una copia sin particionar: `partition_pruning.py` (orquestador y línea de comandos), `config.py` (variantes y consulta), `worker.py` (las corridas medidas, cada una en una `SparkSession` nueva), `dataset.py` (genera y carga el conjunto de rendimiento con el DAG si el espacio `perf` está vacío), `copy_table.py`, `spark_metrics.py` (métricas de la API REST de Spark), `analysis.py` (lectura de planes, checksum de resultados y estadísticos), `environment.py` (hardware y configuración) y `airflow_api.py` (cliente REST de Airflow). Procedimiento y resultados en [performance-report.md](../docs/analytics/performance-report.md).

## 10. Hallazgos técnicos verificados

Comportamientos de las herramientas comprobados en la pila, que explican decisiones del código:

| Hallazgo | Consecuencia en el código |
|---|---|
| Con la configuración por defecto del Thrift Server, un `SET LOCATION` de tabla hecho desde otra aplicación Spark **nunca** se ve en las sesiones ya abiertas, ni siquiera después de un `REFRESH TABLE` desde otra sesión; un pool de conexiones de Superset seguiría sirviendo datos con la compuerta cerrada. Con `singleSession=true`, el `REFRESH TABLE` de cualquier sesión lo hace visible para todas | El Thrift Server arranca con `singleSession=true` y un TTL de 10 s para la caché de metadatos; `publish`, `recover` y `gc` ejecutan los `ALTER TABLE` y `REFRESH TABLE` en esa misma sesión |
| Con `singleSession=true` todas las conexiones comparten la base actual (`USE`) | Todo el SQL usa nombres calificados y los datasets de Superset declaran su esquema |
| Con una tabla vacía en un `CROSS JOIN`, Spark elimina el join al optimizar y la vista devolvía 0 filas con la compuerta cerrada | Las vistas agregan una subconsulta escalar de la compuerta, que se evalúa siempre ([publication-protocol.md](../docs/analytics/publication-protocol.md)) |
| `POST /api/v1/cachekey/invalidate` de Superset 5.0.0 responde 201 pero no invalida: la tabla `cache_keys` queda vacía porque la petición de datos hace `session.add` sin `commit` | El pipeline actualiza cada dataset expuesto (`PUT /api/v1/dataset/{id}`); el cambio de `changed_on` cambia la clave de caché de sus gráficos. La descripción incluye el instante de la invalidación, porque un `PUT` idéntico no actualiza la fila |
| Spark responde a un `ALTER` con un esquema vacío que PyHive no puede leer | El ejecutor de SQL solo lee filas en `SELECT`/`SHOW`/`DESCRIBE`/`WITH` |
| Spark 3 se niega a escribir en Parquet fechas anteriores a 1582 con la configuración por defecto (la vigencia inicial del SCD2 es `0001-01-01`) | La fábrica de sesiones fija los modos de rebase de Parquet en `CORRECTED`, y los literales de vigencia se construyen desde texto UTC, no desde `datetime` de Python |
| Apuntar una tabla no particionada a la raíz de la tabla haría que Spark leyera también los directorios `pub=<id>` aún no publicados | Las tablas no particionadas nacen en un directorio vacío `pub=initial` |
| El extractor no consume xids: un reintento en el mismo segundo y sin escrituras en el OLTP obtiene el mismo `xmax` y el mismo `batch_id` que el intento abandonado | Si el id ya existe en control, el extractor espera al siguiente segundo |
| `docker compose up --wait` termina con 1 cuando un one-shot terminado no es dependencia `service_completed_successfully` de ningún servicio | La cadena de arranque es lineal y cada one-shot es dependencia del siguiente |
| `docker-compose.yml` fija los nombres de sus volúmenes: un `docker compose -p <otro>` reutiliza los mismos volúmenes y un `down -v` sobre él borraría los de la pila real | Las pruebas aíslan sus datos con espacios de ejecución (`test`, `perf`), no con otro proyecto de Compose |

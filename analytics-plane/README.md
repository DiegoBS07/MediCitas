# Plano analítico (`analytics-plane/`) — Etapa 2 de MediCitas

Capa OLAP por lotes de MediCitas: extracción incremental del OLTP → ETL con PySpark orquestado por Airflow → warehouse dimensional en Parquet catalogado en Hive Metastore → Spark SQL a través de Spark Thrift Server → dashboard en Apache Superset con aislamiento por clínica. Las decisiones están en la decisión de arquitectura aprobada (v1.0) y la documentación definitiva de la etapa vivirá en `docs/analytics/` (Etapa 12).

El plano es Python/Spark y está **fuera** del monorepo Node: no figura en los `workspaces` de `package.json` ni en las referencias de `tsconfig.json`/`tsconfig.tests.json`, y Vitest no lo incluye (verificado en la Etapa 0). Sus imágenes se construyen con `analytics-plane/` como contexto y su propio `.dockerignore`; el `.dockerignore` raíz lo excluye del contexto de las imágenes OLTP.

## Estructura

```
analytics-plane/
  docker/{airflow,spark,hive-metastore,superset}/Dockerfile   # imágenes propias sobre imágenes oficiales (D07.5)
  docker/conf/{hive-site.xml.template,hive-site.client.xml,spark-defaults.conf,superset_config.py}
  docker/airflow/metadata-db-uri.py                            # URI del metadato de Airflow desde el entorno (Etapa 2)
  bootstrap/analytics-db/{bootstrap.sh,roles.sql,databases.sql} # bases y roles de analytics-postgres (Etapa 1)
  bootstrap/control/{migrate.sh,callbacks/,migrations/}        # Flyway de analytics_control (Etapa 1, C5)
  bootstrap/warehouse/warehouse-ddl.sh                         # permisos del lago + DDL del catálogo (Etapa 1)
  bootstrap/{airflow/airflow-init.sh,superset/superset-init.sh} # inicialización one-shot de Airflow y Superset (Etapa 2)
  pytest.ini                                                   # configuración de pytest y marcadores C13 (Etapa 2)
  etl/pyproject.toml                                           # paquete medicitas_analytics, dependencias fijadas
  etl/src/medicitas_analytics/{config,domain,application,infrastructure,jobs,generators}/
  dags/                                                        # DAG medicitas_olap_pipeline (Etapa 8)
  sql/{ddl,indicators}/                                        # DDL del catálogo (Etapas 1, 5–7) e indicadores a–d (Etapa 9)
  superset/{bundle,provision}/                                 # exportación versionada (Etapa 9) + provision.py (Etapa 2; roles/RLS en la Etapa 9)
  benchmarks/                                                  # experimento de optimización (Etapa 11)
  tests/{unit,integration,acceptance,fixtures/control,expected}/
```

## Versiones fijadas

Elegidas en la Etapa 0 (paso 0.3) dentro de la línea aprobada en D07.6 (Spark 3.5.x + HMS 3.1.3 + Airflow 3.x + Superset 5.x). Esta tabla se copiará a `docs/analytics/operations.md` en la Etapa 12.

| Componente | Versión exacta | Dónde se fija | Justificación |
|---|---|---|---|
| Apache Spark (Thrift Server, `warehouse-ddl`) | **3.5.10** — `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` | `docker/spark/Dockerfile` | Último patch de la línea 3.5 (publicado el 2026-11-29). Java 17 (Temurin 17.0.21), Scala 2.12, cliente Hive 2.3.9 embebido. Spark 4.x quedó descartado en D07.6. |
| Hive Metastore (standalone) | **3.1.3** — `apache/hive:3.1.3` | `docker/hive-metastore/Dockerfile` | Versión aprobada en D07.6; compatible con el cliente Hive 2.3.9 de Spark 3.5 (verificado). Corre sobre Java 8 dentro de su propia imagen. |
| Driver JDBC de PostgreSQL (HMS) | **42.7.15** (SHA-256 verificado en el build) | `docker/hive-metastore/Dockerfile` | La imagen trae `postgresql-9.4.1208` (2016), que no autentica con SCRAM-SHA-256 de PostgreSQL 18; se reemplaza por el driver vigente. |
| PostgreSQL (`analytics-postgres`) | **18** — `postgres:18` | compose (Etapa 1) | Misma imagen que el OLTP (D07.2). |
| Apache Airflow | **3.3.2** — `apache/airflow:3.3.2-python3.11` | `docker/airflow/Dockerfile` | Último patch de la línea 3.3 (2026-09-17), sobre Debian 12, que ofrece el `openjdk-17-jre-headless` exigido por D07.5 (17.0.21, el mismo patch del JDK de la imagen de Spark). La línea 3.4 está basada en Debian 13, que solo trae Java 21, no soportado oficialmente por Spark 3.5. Decisión de los desarrolladores (Etapa 0). Python 3.11, como pide D07.5. |
| Proveedor FAB de Airflow | **3.9.0** (incluido en la imagen) | imagen base | Gestor de autenticación FAB: usuario admin por CLI y token para la API REST v2. |
| Apache Superset | **5.0.0** — `apache/superset:5.0.0` | `docker/superset/Dockerfile` | Única versión estable de la línea 5.x (Python 3.10). La imagen no trae drivers: se instalan con `uv` en `/app/.venv`. |
| `pyspark` | **3.5.10** | `etl/pyproject.toml` | Igual a la versión de Spark del Thrift Server (D07.5). |
| `py4j` | **0.10.9.7** | `etl/pyproject.toml` | La que distribuye Spark 3.5.10 (`python/lib/py4j-0.10.9.7-src.zip`). |
| `psycopg[binary]` | **3.3.9** | `etl/pyproject.toml` | psycopg 3 vigente (D02.3); cursor de servidor y snapshots `REPEATABLE READ`. |
| `PyHive` | **0.7.0** | `etl/pyproject.toml`, `docker/superset/Dockerfile` | Cliente HiveServer2 para Spark Thrift Server (Superset y pipeline). Última versión publicada. |
| `thrift` / `thrift-sasl` / `pure-sasl` | **0.25.0** / **0.4.3** / **0.6.2** | `etl/pyproject.toml`, `docker/superset/Dockerfile` | Transporte SASL PLAIN que usa PyHive con `hive.server2.authentication=NONE`; `pure-sasl` evita compilar `sasl` (C). |
| `psycopg2-binary` (Superset) | **2.9.13** | `docker/superset/Dockerfile` | Driver del metadato de Superset en `analytics-postgres`. |
| `requests` | **2.34.2** | `etl/pyproject.toml` | API REST de Superset (invalidación de caché). |
| `pytest` | **9.2.0** | `etl/pyproject.toml` (extra `test`) | Pruebas del plano analítico (D10.1). |
| `setuptools` (build) | **84.2.1** | `etl/pyproject.toml` | Backend de construcción del paquete. |

## Compatibilidad verificada

Prueba de humo de la Etapa 0 (pasos 0.4–0.6), ejecutada el 2026-12-05 en Docker Desktop 29.10.1 (Compose v5.8.1, WSL2, 16 GB asignados a la VM) con las imágenes construidas desde los Dockerfiles de este directorio. Se usó un compose temporal fuera del repositorio (PostgreSQL 18 + `hive-metastore-init` + `hive-metastore` + `spark-thrift-server` + una aplicación Spark separada + Superset). El arnés se borró al terminar; una copia quedó para los desarrolladores en la carpeta de notas de la sesión.

### 0.4 — Spark ↔ HMS ↔ Thrift Server ↔ PyHive ↔ Superset

| Comprobación | Resultado |
|---|---|
| HMS 3.1.3 con PostgreSQL 18: `schematool -info` falla en una base vacía → `-initSchema` crea el esquema 3.1.0; volver a ejecutar el init solo hace `-info` (idempotente) | ✅ |
| `hive-site.xml` generado al arrancar desde la plantilla, con una contraseña de prueba que contiene `& | < > ' "` (escape XML + `sed`) | ✅ |
| Thrift Server (`start-thriftserver.sh`, `local[2]`, driver 640 MB, `authentication=NONE`) conectado a `thrift://hive-metastore:9083` | ✅ |
| `spark-submit` local (aplicación distinta del Thrift Server) crea una tabla Parquet externa particionada (`USING PARQUET PARTITIONED BY … LOCATION`) en el volumen compartido, con particiones `ADD PARTITION … LOCATION …/pub=<id>` | ✅ |
| `ALTER TABLE … PARTITION … SET LOCATION`, `ADD PARTITION` y `ALTER TABLE … SET LOCATION` (tabla no particionada) desde la aplicación separada | ✅ |
| `REFRESH TABLE` desde una sesión del Thrift Server | ✅ (el efecto depende de la configuración: ver tabla siguiente) |
| Consulta desde una **sesión nueva** (beeline) tras `restart` de `hive-metastore` y `spark-thrift-server`: bases, particiones, vista y datos intactos | ✅ (base de CA1) |
| `raise_error` en la vista protegida por la compuerta (patrón de C8): con la compuerta en `LOCKED` la consulta falla y el mensaje en español llega al cliente PyHive | ✅ |
| Consulta desde PyHive 0.7.0 (`hive.connect`) y desde SQLAlchemy `hive://` (el mismo dialecto que usa Superset) | ✅ |

**Visibilidad de un cambio de `LOCATION` hecho por otra aplicación Spark.** Se midieron tres tipos de sesión: S1, una sesión larga como una conexión reutilizada del pool de Superset; E1, un pool de SQLAlchemy; y N, una sesión nueva en cada fase. Primero se intercambian una partición, la ubicación de una dimensión y la compuerta desde la aplicación separada. Después se emite `REFRESH TABLE` desde otra sesión ("pipeline"). Por último se cierra y abre la compuerta vía Thrift (`ALTER TABLE … SET LOCATION` + `REFRESH TABLE`, como en la Etapa 7).

| Configuración del Thrift Server | Swap de partición | `SET LOCATION` de tabla (dimensión/compuerta) en sesiones existentes | Cierre/apertura de compuerta vía Thrift |
|---|---|---|---|
| A. Por defecto (`singleSession=false`, sin TTL) | Visible de inmediato en todas | **Nunca visible** en S1/E1, ni siquiera tras `REFRESH TABLE` desde otra sesión; solo en sesiones nuevas | **No visible** en S1/E1: seguirían sirviendo datos con la compuerta cerrada |
| B. `spark.sql.hive.thriftServer.singleSession=true` | Visible de inmediato | Visible para **todas** las sesiones tras un `REFRESH TABLE` desde cualquier sesión | Visible de inmediato para todas |
| C. Solo `spark.sql.metadataCacheTTLSeconds=10` | Visible de inmediato | Visible tras expirar el TTL | Retraso de hasta el TTL: ventana con S1/E1 viendo `OPEN` y la sesión nueva viendo `LOCKED` |
| D. `singleSession=true` + `metadataCacheTTLSeconds=10` | Visible de inmediato | Visible tras `REFRESH TABLE`, o al expirar el TTL aunque falte el `REFRESH` | Visible de inmediato para todas |

**Conclusión (punto 5 de §4.4 de la trazabilidad):** `spark.sql.hive.thriftServer.singleSession=true` **es necesario**. Sin esa opción, las conexiones reutilizadas de Superset nunca ven la compuerta cerrada. La configuración validada para la Etapa 1 (paso 1.6) es la D: `--conf spark.sql.hive.thriftServer.singleSession=true --conf spark.sql.metadataCacheTTLSeconds=10`. Ese TTL acotado es la red de seguridad del riesgo 2 de la decisión; el mecanismo principal sigue siendo el `REFRESH TABLE` del DAG. Ambas opciones son estáticas y se pasan al arrancar el Thrift Server.

**Restricción derivada de `singleSession=true`:** todas las conexiones comparten una sola sesión, y con ella la base actual (`USE`). Se comprobó que, si otra conexión abre con `database=default`, la base actual de las demás cambia. Por eso todo el SQL del pipeline, del DDL y de los indicadores debe usar nombres **calificados** (`medicitas_dw.…`, `medicitas_meta.…`), y los datasets de Superset deben declarar su esquema. Las consultas calificadas siguen funcionando.

### 0.5 — Airflow 3 (3.3.2)

Servicios `airflow-init`, `airflow-api-server`, `airflow-scheduler` y `airflow-dag-processor` sobre la imagen de `docker/airflow/Dockerfile`, con el metadato en PostgreSQL 18 y un DAG temporal `e0_smoke` (borrado al terminar).

| Comprobación | Resultado |
|---|---|
| Imagen: Airflow 3.3.2 sin cambios tras instalar el paquete; Java 17.0.21 (`JAVA_HOME=/usr/lib/jvm/java-17`); `pyspark` 3.5.10, `py4j` 0.10.9.7, `psycopg` 3.3.9, PyHive 0.7.0, `thrift` 0.25.0; `pip check` sin conflictos | ✅ |
| `airflow db migrate` y `airflow users create --role Admin` (CLI del gestor FAB) en el one-shot `airflow-init` | ✅ |
| `AIRFLOW__CORE__EXECUTOR=LocalExecutor` y `AIRFLOW__CORE__AUTH_MANAGER=…FabAuthManager` efectivos (`airflow config get-value`) | ✅ |
| El DAG con `is_paused_upon_creation=True` aparece pausado | ✅ |
| CLI: `airflow dags unpause` y `airflow dags trigger --conf '{"mode":"initial"}'` | ✅ |
| API REST v2 con token: `POST /auth/token` (201), `POST /api/v2/dags/{id}/dagRuns` con `conf`, `GET …/dagRuns/{run_id}` (estado `success`) y listado de ejecuciones con su `conf`; sin token, 401 | ✅ |
| Las tareas se ejecutan con `LocalExecutor` (Task SDK, `EXECUTION_API_SERVER_URL` hacia el api-server): `@task` con `params` + `BashOperator` | ✅ |
| Desde una tarea de Airflow: `java -version` = 17.0.21; una `SparkSession` local con el `spark-defaults.conf` del plano (`SPARK_CONF_DIR`) lista las bases del Hive Metastore (`default`, `smoke`) | ✅ |
| Un `spark-submit --master local[2] --driver-memory 1g` dentro de `airflow-scheduler` escribe Parquet particionado en el volumen compartido | ✅ |

Nota de construcción: en una copia de trabajo de Windows/OneDrive las carpetas pueden llegar de solo lectura al contexto de build. El Dockerfile de Airflow copia el paquete a `/tmp`, le da permiso de escritura e instala desde ahí, porque setuptools construye dentro del árbol.

### 0.6 — Superset 5.0.0

| Comprobación | Resultado |
|---|---|
| PyHive, `thrift`, `thrift-sasl`, `pure-sasl` y `psycopg2` instalados en `/app/.venv` (la imagen no trae `pip`; se usa `uv pip install`) | ✅ |
| `superset db upgrade`, `superset fab create-admin` y `superset init` contra `analytics-postgres` (PostgreSQL 18) | ✅ |
| `POST /api/v1/database/test_connection/` con `hive://superset@spark-thrift-server:10000/<db>` | ✅ (`OK`) |
| Conexión creada con `allow_dml=false` y `expose_in_sqllab=false`; backend `hive` | ✅ |
| Dataset sobre la vista protegida (columnas reflejadas vía Thrift) y `POST /api/v1/chart/data` con resultados correctos | ✅ |
| Caché de datos `FileSystemCache`: la segunda consulta idéntica llega con `is_cached=true` | ✅ |
| `superset export-dashboards` → borrar el dashboard → `superset import-dashboards -p … -u admin` lo restaura | ✅ |
| API de RLS (`POST/GET /api/v1/rowlevelsecurity/`, regla *Regular* sobre un dataset y un rol) | ✅ |
| Rol creado en el contexto de la aplicación (`security_manager.add_role`), el enfoque de `provision.py` (D08.5); el modelo `RowLevelSecurityFilter` existe | ✅ |
| API REST de roles (`/api/v1/security/roles/`) | 404 con la configuración por defecto (`FAB_ADD_SECURITY_API` apagado). No hace falta porque la provisión corre en el contexto de la aplicación |
| Permiso `can_invalidate on CacheRestApi` creado por `superset init` | ✅ |
| `POST /api/v1/cachekey/invalidate` invalida resultados cacheados | ❌ **No en 5.0.0.** Responde `201`, pero la consulta siguiente sigue con `is_cached=true`. Superset solo borra claves registradas en la tabla `cache_keys`, y la 5.0.0 hace `session.add(CacheKey)` sin `commit` en la petición de datos de gráficos, así que la tabla queda vacía aunque `STORE_CACHE_KEYS_IN_METADATA_DB=True` |
| **Mecanismo adoptado** (decisión de los desarrolladores, Etapa 0): `PUT /api/v1/dataset/{id}` (p. ej. actualizar la descripción con la publicación vigente) cambia `changed_on`, que forma parte de la clave de caché de los gráficos. La consulta siguiente se recalcula (`cache_key` nueva) y después vuelve a cachearse; las entradas antiguas quedan inalcanzables y expiran por `CACHE_DEFAULT_TIMEOUT` | ✅ |

### 0.7 — Memoria frente al perfil de 8 GB

Pila completa levantada a la vez: OLTP de la Etapa 1 (`docker-compose.yml` con `.env.example`) y analítica con los límites de la tabla 6.7. Medido con `docker stats` (muestreo cada ~2 s): primero en reposo y después durante una carga representativa. La carga fue un `spark-submit --master local[2] --driver-memory 1g` dentro de `airflow-scheduler` (1 000 000 de filas → 12 particiones Parquet → agregación, el doble del conjunto de rendimiento por defecto de D10.4), mientras Superset consultaba vía Thrift. Postgres de metadatos único con las bases de HMS, Superset y Airflow, como `analytics-postgres`.

| Contenedor | Reposo | Pico | Límite perfil 8 GB |
|---|---|---|---|
| OLTP: `keycloak` | 507–666 MiB | 667 MiB | 768 MiB |
| OLTP: `postgres` | 74–182 MiB | 182 MiB | 512 MiB |
| OLTP: `rabbitmq` | 152–154 MiB | 240 MiB | 384 MiB |
| OLTP: 8 servicios TypeScript + `redis` | ≈ 320 MiB en total | ≈ 340 MiB | 192–256 MiB c/u |
| `airflow-scheduler` (incluye el driver Spark del job) | 352 MiB | **1 123 MiB** | 1.75 GiB |
| `airflow-api-server` | 315 MiB | 316 MiB | 512 MiB |
| `airflow-dag-processor` | 203 MiB | 203 MiB | 384 MiB |
| `spark-thrift-server` (driver 640 MB, `local[2]`) | 221–519 MiB | 524 MiB | 1 GiB |
| `hive-metastore` (heap 256 MB) | 250–273 MiB | 275 MiB | 512 MiB |
| `superset` (1 worker gunicorn) | 184–204 MiB | 223 MiB | 768 MiB |
| PostgreSQL de metadatos analíticos | 94–132 MiB | 133 MiB | 256 MiB |
| **Suma OLTP** | **1.03–1.37 GB** | | |
| **Suma de la pila completa** | **2.65 GB** | **3.42 GB** | |

**Extrapolación al perfil de 8 GB:** el pico medido de la pila completa es 3.42 GB. Sumando el peor reposo observado del OLTP (1.37 GB, en otra corrida) en lugar del de esa corrida (1.03 GB), el pico estimado queda en ≈ 3.8 GB, **por debajo del tope de 6 GB** de D07.8 y con ≈ 2.2 GB de holgura para el overhead de Docker Desktop/WSL2. Los límites por contenedor suman ≈ 9 GB, pero son topes, no consumo; cada JVM tiene su heap acotado explícitamente (driver de Spark 1 GB, driver del Thrift 640 MB, heap del HMS 256 MB, Keycloak al 50 % de su límite). Medición hecha en una VM de 16 GB; la Etapa 2 repite la medición en reposo y la Etapa 12 la documenta para 8 y 16 GB.

## Decisiones de los desarrolladores tomadas en la Etapa 0 (2026-12-05)

1. **Airflow 3.3.2** en lugar de 3.4.x: `apache/airflow:3.4.0` está basada en Debian 13, que no ofrece `openjdk-17-jre-headless` (solo 21), y Spark 3.5 soporta oficialmente Java 8/11/17. La 3.3.2 está basada en Debian 12 y conserva el paquete que exige D07.5.
2. **Invalidación de caché de Superset por `PUT /api/v1/dataset/{id}`** tras cada publicación, porque `POST /api/v1/cachekey/invalidate` no funciona en 5.0.0. En consecuencia, la cuenta de servicio del pipeline (`SUPERSET_PIPELINE_USERNAME`) necesitará `can_write on Dataset` en lugar del permiso único `can_invalidate on CacheRestApi`. Solo la tendrá esa cuenta de servicio, nunca los roles de clínica. Afecta los pasos 8.5 y 9.3 y la tabla de cuentas de servicio de 6.9.

## Consecuencias para las etapas siguientes

- **Etapa 1 (1.6):** arrancar el Thrift Server con `singleSession=true` y `metadataCacheTTLSeconds=10`. El healthcheck por `/dev/tcp` funciona: la imagen no trae `nc`.
- **Etapas 5–9:** todo el SQL debe usar nombres calificados (`medicitas_dw.`, `medicitas_stage.`, `medicitas_meta.`), y los datasets de Superset deben declarar su esquema, porque la sesión única comparte el `USE`.
- **Etapa 3 (criterio "proyecto de prueba aislado"):** `docker-compose.yml` fija los nombres de sus volúmenes y su red (`medicitas-postgres-data`, `medicitas-network`, …). Un `docker compose -p <otro>` **reutiliza esos mismos volúmenes**: no los aísla, y un `down -v` sobre él borraría los de la pila real.
- **Etapas 8 y 9:** invalidación por `PUT` del dataset (ver decisión 2); `STORE_CACHE_KEYS_IN_METADATA_DB=True` queda activado en `superset_config.py` para que `cachekey/invalidate` funcione si Superset corrige el defecto.

## Etapa 1 — Infraestructura de metadatos, catálogo y Spark

Sección "Analytics plane" de `docker-compose.yml` (D07.1). Todo arranca con el mismo `docker compose up --build -d --wait` del OLTP; los servicios analíticos solo están en la red `analytics-internal` (`medicitas-analytics-internal`) y ninguno publica puertos en el host (D09.4).

| Servicio | Tipo | Imagen | Función | Límite (perfil 8 GB) |
|---|---|---|---|---|
| `analytics-postgres` | largo | `postgres:18` | Metadatos de HMS, Airflow, Superset y `analytics_control` (volumen `medicitas-analytics-postgres-data`) | `ANALYTICS_POSTGRES_MEM_LIMIT` = 256 MB |
| `analytics-db-bootstrap` | one-shot | `postgres:18` | `bootstrap/analytics-db/`: roles y bases idempotentes, `REVOKE ALL … FROM PUBLIC` | — |
| `analytics-control-migrate` | one-shot | `flyway/flyway:13.11.1` | `bootstrap/control/`: `V1__control_schema.sql` (C5) en `control`, `control_test` y `control_perf` | — |
| `hive-metastore-init` | one-shot | `medicitas/hive-metastore:local` | `schematool -info`, y solo si falla, `-initSchema` | — |
| `hive-metastore` | largo | `medicitas/hive-metastore:local` | HMS standalone en `thrift://hive-metastore:9083`; heap `HIVE_METASTORE_HEAPSIZE` = 256 MB | `HIVE_METASTORE_MEM_LIMIT` = 512 MB |
| `warehouse-ddl` | one-shot | `medicitas/spark:local` | `bootstrap/warehouse/warehouse-ddl.sh`: raíces y permisos del lago, y `sql/ddl/NN_*.sql` por espacio | — |
| `spark-thrift-server` | largo | `medicitas/spark:local` | Spark SQL por HiveServer2 (puerto 10000), `local[2]`, driver `SPARK_THRIFT_DRIVER_MEMORY` = 640 MB | `SPARK_THRIFT_MEM_LIMIT` = 1 GB |

Cadena de arranque (D07.7): `analytics-postgres` → `analytics-db-bootstrap` → `analytics-control-migrate` → `hive-metastore-init` → `hive-metastore` → `warehouse-ddl` → `spark-thrift-server`. Las variables de C10 están en `.env.example` con el perfil de 8 GB activo y el de 16 GB comentado.

### Cuentas de `analytics-postgres`

| Rol | LOGIN | Uso |
|---|---|---|
| `analytics_superuser` | sí | Solo `analytics-db-bootstrap` y `analytics-control-migrate` (`ANALYTICS_POSTGRES_PASSWORD`) |
| `hive_metastore_owner` | sí | Dueño de `hive_metastore` (`HIVE_METASTORE_DB_PASSWORD`) |
| `airflow_owner` | sí | Dueño de `airflow` (`AIRFLOW_DB_PASSWORD`, Etapa 2) |
| `superset_owner` | sí | Dueño de `superset` (`SUPERSET_DB_PASSWORD`, Etapa 2; es el valor por defecto de `superset_config.py`) |
| `analytics_control_owner` | no | Dueño de `analytics_control`, de sus esquemas y de sus tablas. Flyway conecta como superusuario y el callback `callbacks/afterConnect.sql` hace `SET ROLE` a este rol en cada conexión |
| `analytics_control_app` | sí | Cuenta de ejecución del pipeline (`ANALYTICS_CONTROL_DB_PASSWORD`): `CONNECT`, `USAGE` y `SELECT/INSERT/UPDATE/DELETE`; sin `TRUNCATE` ni `CREATE` (matriz de 6.9) |

### Lago compartido (`medicitas-lakehouse`)

- Montado en `/opt/medicitas/lake` en `hive-metastore`, `warehouse-ddl` y `spark-thrift-server`; en la Etapa 2 se suman `airflow-*` y `analytics-tests`.
- Grupo común **GID 1500** (`x-lake-gid` en el compose): los servicios que escriben lo reciben con `group_add` (Spark 185, Hive 1000 y, desde la Etapa 2, Airflow 50000).
- `warehouse-ddl` arranca como root y crea `raw/_incoming`, `staging`, `quarantine`, `warehouse` y `meta/gate` en `main`, `test` y `perf` (C1/C2). Les asigna el grupo 1500 con `g+rwX` y directorios setgid. Luego baja a `spark` con `setpriv` para ejecutar el DDL. Así no hace falta un servicio extra (paso 1.5).
- Para que lo creado después siga siendo escribible por el grupo, `spark-defaults.conf` y `hive-site.xml` fijan `fs.permissions.umask-mode=002`.

### Catálogo

- `sql/ddl/00_databases.sql` crea las 9 bases de C6 con `LOCATION` en el lago del espacio.
- `sql/ddl/01_gate.sql` crea la compuerta de D05.3:
  - `publication_gate_open` y `publication_gate_locked` son tablas Parquet externas con `LOCATION` fija en `meta/gate/open` y `meta/gate/locked`. Cada una recibe su fila con `INSERT OVERWRITE`.
  - `publication_gate` se crea con `CREATE TABLE IF NOT EXISTS` apuntando a `meta/gate/open`.
- `warehouse-ddl` concatena los archivos en orden y lanza una sola aplicación `spark-sql` por espacio con `--hivevar env_suffix=<''|_test|_perf> --hivevar lake_root=<raíz>`. El valor vacío de `env_suffix` funciona: las bases de `main` quedan sin sufijo.

### Decisiones de los desarrolladores tomadas en la Etapa 1 (2026-12-05)

1. **Propiedad de `analytics_control`:** la base es propiedad de un rol NOLOGIN, `analytics_control_owner`. Flyway migra como superusuario con `SET ROLE` a ese rol, y `analytics_control_app` solo tiene `USAGE` y DML. Cumple la matriz de 6.9 sin agregar una variable fuera de C10. A diferencia del OLTP, aquí Flyway conecta como superusuario.
2. **`extraction_checkpoint.snapshot_xmin`** en lugar de `xmin`: PostgreSQL reserva `xmin` como columna de sistema y no admite una columna de usuario con ese nombre, ni siquiera entre comillas. Los desarrolladores autorizaron actualizar C5 en la trazabilidad.

### Detalles de implementación (sin cambio de arquitectura)

- `hive-metastore-init` depende de `analytics-control-migrate`, la cadena lineal de D07.7, donde el esquema de control forma parte del paso de bootstrap. Hay además una razón técnica: `up --wait` falla con código 1 cuando un one-shot terminado no es dependencia `service_completed_successfully` de ningún servicio, y eso se observó en la primera corrida.
- Flyway 13 marca `-initSql` como obsoleto, así que el `SET ROLE` se hace con el callback SQL `afterConnect`.
- La imagen `spark` crea `/home/spark`: la imagen base deja al usuario sin home (`/nonexistent`), y beeline, el acceso del evaluador, avisaba al no poder guardar su historial.
- Las dos imágenes propias usan la etiqueta `:local`, como las imágenes OLTP; `build` va en un ancla compartida por los dos servicios de cada imagen.

### Verificación (criterios de aceptación de la Etapa 1, 2026-12-05)

| Criterio | Resultado |
|---|---|
| `cp .env.example .env` + `docker compose up --build -d --wait` levanta OLTP + Etapa 1; los one-shot terminan con 0 | ✅ Con volúmenes vacíos (`docker compose down -v` previo, autorizado por los desarrolladores): `exit=0` en 49 s, todos los servicios `healthy` y todos los one-shot `Exited (0)`. La primera corrida de desarrollo había devuelto 1 por la dependencia de `--wait` descrita arriba, ya corregida |
| Reejecutar `up` no falla (idempotencia) | ✅ `exit=0` en tres reejecuciones. Flyway: "Schema … is up to date"; `schematool -info` no reinicializa; el DDL usa `IF NOT EXISTS` |
| `beeline … -e "SHOW DATABASES; SELECT * FROM medicitas_meta.publication_gate"` | ✅ Las 9 bases (más `default`) y `OPEN`, sin avisos |
| Tras `docker compose restart hive-metastore spark-thrift-server`, la misma consulta | ✅ Mismo resultado (base de CA1) |
| `docker compose ps` sin puertos de host para `analytics-postgres`, `hive-metastore` y `spark-thrift-server` | ✅ Solo puertos internos de la imagen (`5432/tcp`, `9083/tcp`…), ninguno publicado |
| Suite Vitest de la Etapa 1 con la pila completa arriba | ✅ `npm test` (unit: 15 archivos y 93 pruebas; integración: 11 archivos y 98 pruebas, incluidas las de resiliencia que detienen y arrancan contenedores) en `node:24` sobre una copia, con `--network host`. El host del agente no tiene Node. Los `docker compose stop`, `up --no-deps` y `ps` de `tests/acceptance/support/stack.ts` pasaron por un *shim* que actúa sobre los contenedores existentes sin recrearlos; las fechas de creación lo confirman. Los desarrolladores lo repiten con `npm test` en su host (protocolo §0.8) |

Comprobaciones adicionales:
- Propietarios y privilegios: `analytics_control_app` tiene `INSERT/UPDATE/DELETE/SELECT`, pero no `TRUNCATE` ni `CREATE`.
- Las 8 tablas de cada esquema de control pertenecen a `analytics_control_owner`, y la columna es `snapshot_xmin xid8`.
- Las tablas de la compuerta son `EXTERNAL` y `PARQUET`, con la `LOCATION` de C2.
- Los archivos de la compuerta quedan con permisos `rw-rw-r--` y grupo 1500.
- Los UID 50000 (Airflow), 1000 (Hive) y 185 (Spark) pueden escribir en directorios creados por otro de ellos.
- Memoria en reposo: `analytics-postgres` 158 MiB, `hive-metastore` 260 MiB y `spark-thrift-server` 385 MiB.

### Consecuencias para las etapas siguientes

- **Etapa 2:** `airflow-*` y `analytics-tests` deben llevar `group_add: [*lake-gid]` y montar `medicitas-lakehouse`. Lo que escriba Python fuera de Spark (el extractor) debe crear archivos con `umask 002`. `airflow-init` debe depender de `analytics-control-migrate` y de `spark-thrift-server`.
- **Etapa 7 (observación para los desarrolladores):** `warehouse-ddl` se reejecuta en cada `docker compose up`, y su `INSERT OVERWRITE` vuelve a escribir `meta/gate/open` y `meta/gate/locked` aunque la pila esté en uso. Durante ese segundo, una consulta podría ver la compuerta sin filas, y las vistas de C8 devolverían cero filas en lugar de un error. Es el comportamiento que fija el paso 1.7; cambiarlo, por ejemplo escribiendo solo si el directorio está vacío, requiere una decisión de los desarrolladores. La validación de la compuerta en cada corrida (D05.3) lo detecta.

## Etapa 2 — Airflow, Superset base y contenedor de pruebas

Servicios añadidos a la sección "Analytics plane" de `docker-compose.yml`. Arrancan con el mismo `docker compose up --build -d --wait`. Solo las dos UIs publican puerto, y en `127.0.0.1` (D09.4).

| Servicio | Tipo | Imagen | Redes | Puerto host | Límite (perfil 8 GB) |
|---|---|---|---|---|---|
| `airflow-init` | one-shot | `medicitas/airflow:local` | analytics-internal | — | — |
| `airflow-api-server` | largo | `medicitas/airflow:local` | analytics-internal | `127.0.0.1:${AIRFLOW_HOST_PORT}` (8081) | `AIRFLOW_API_MEM_LIMIT` = 512 MB |
| `airflow-scheduler` | largo | `medicitas/airflow:local` | analytics-internal + medicitas | — | `AIRFLOW_SCHEDULER_MEM_LIMIT` = 1.75 GB |
| `airflow-dag-processor` | largo | `medicitas/airflow:local` | analytics-internal | — | `AIRFLOW_DAG_PROCESSOR_MEM_LIMIT` = 384 MB |
| `superset-init` | one-shot | `medicitas/superset:local` | analytics-internal | — | — |
| `superset` | largo | `medicitas/superset:local` | analytics-internal | `127.0.0.1:${SUPERSET_HOST_PORT}` (8088) | `SUPERSET_MEM_LIMIT` = 768 MB |
| `analytics-tests` | herramienta (perfil `tools`) | `medicitas/analytics-tests:local` | analytics-internal + medicitas | — | — |

Cadena de arranque (D07.7): `spark-thrift-server` (healthy) y `analytics-control-migrate` → `airflow-init` → `airflow-api-server` (healthy) → `airflow-scheduler`, con `airflow-dag-processor` en paralelo. Por otro lado, `analytics-db-bootstrap` y `spark-thrift-server` → `superset-init` → `superset`. El scheduler espera además a `flyway`, porque las cuentas de extracción (Etapa 3) se crean en el OLTP.

### Airflow (pasos 2.1 y 2.2)

- **Imagen** (`docker/airflow/Dockerfile`, objetivo `airflow`): Airflow 3.3.2 + `openjdk-17-jre-headless` + el paquete `medicitas_analytics` con sus dependencias fijadas (`pyspark` 3.5.10, `psycopg` 3, PyHive, `requests`). En `SPARK_CONF_DIR=/opt/medicitas/spark-conf` están el `spark-defaults.conf` compartido y el `hive-site.xml` de cliente (`docker/conf/hive-site.client.xml`, solo la URI del metastore y `umask 002`, sin secretos). También define `JAVA_HOME` y `ANALYTICS_LAKE_ROOT=/opt/medicitas/lake`.
- **Configuración común** (`x-airflow-env`):
  - `LocalExecutor` con `parallelism=${AIRFLOW_PARALLELISM}`, gestor de autenticación FAB, `LOAD_EXAMPLES=false` y DAGs pausados al crearse.
  - Metadato en `analytics-postgres/airflow`. El usuario es `airflow_owner`.
  - El mismo secreto (`AIRFLOW_API_SECRET_KEY`) sirve para la sesión de la API y para los JWT de ejecución de tareas que intercambian el scheduler y el api-server. Airflow 3 exige que ese secreto sea igual en ambos.
- **URI del metadato:** `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD` ejecuta `docker/airflow/metadata-db-uri.py`, que construye la URI desde el entorno y codifica la contraseña para URL, igual que `superset_config.py`. Así cualquier carácter es válido en `AIRFLOW_DB_PASSWORD`. El script no imprime salto de línea final: Airflow usa la salida tal cual, y en la primera corrida el `\n` terminó dentro del nombre de la base (`database "airflow\n" does not exist`).
- **Conexiones del paso 2.2** (solo en `airflow-scheduler` y `analytics-tests`, ancla `x-analytics-pipeline-env`): `AIRFLOW_CONN_OLTP_SCHEDULER`, `AIRFLOW_CONN_OLTP_CATALOG`, `AIRFLOW_CONN_ANALYTICS_CONTROL`, `AIRFLOW_CONN_SPARK_THRIFT` y `AIRFLOW_CONN_SUPERSET_API`. Usan el formato JSON de Airflow, así que las contraseñas no necesitan codificación URL, pero no pueden contener comillas dobles ni barras invertidas.
- **`airflow-init`** (`bootstrap/airflow/airflow-init.sh`): `airflow db migrate` y el administrador `AIRFLOW_ADMIN_USERNAME` con rol Admin. Si el usuario ya existe, vuelve a aplicar la contraseña del `.env` con `airflow users reset-password`.
- **Healthchecks:**
  - api-server: `GET /api/v2/version`.
  - scheduler: servidor de salud en el puerto 8974 (`AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK`).
  - dag-processor: `airflow jobs check --job-type DagProcessorJob`. Con el chequeo en curso el contenedor llegó a 247 MiB de 384.
- **Logs de tareas:** el api-server los lee del servidor de logs del scheduler (puerto interno 8793). Por eso no hace falta un volumen adicional fuera de C11.
- Los DAGs se montan de solo lectura desde `analytics-plane/dags` en el scheduler y en el dag-processor. El lago y el grupo 1500 llegan a todos los `airflow-*`.

### Superset (pasos 2.3 y 2.4)

- **`superset_config.py`** (Etapa 0): lo lee todo del entorno. Usa `FileSystemCache` en `/app/superset_home/cache` (volumen `medicitas-superset-home`) con 3600 s y no habilita plantillas Jinja. `SUPERSET_WORKERS` se pasa como `SERVER_WORKER_AMOUNT`, la variable que el `run-server.sh` de la imagen usa para los workers de gunicorn.
- **`superset-init`** (`bootstrap/superset/superset-init.sh`): `superset db upgrade` → `superset init` → `superset/provision/provision.py`. Este último corre dentro del contexto de la aplicación y está organizado en pasos idempotentes (`ProvisionStep`):
  - `AdministratorStep`: crea el administrador con rol Admin o, si ya existe, vuelve a aplicar su contraseña y su rol.
  - `WarehouseConnectionStep`: crea o actualiza la conexión **"MediCitas Warehouse"** a `hive://superset@spark-thrift-server:10000/medicitas_dw`. Queda con `allow_dml=false`, `expose_in_sqllab=false` y sin CTAS/CVAS, subida de archivos, consultas asíncronas ni suplantación de usuario.

  El permiso `database_access` de la conexión lo registra Superset al insertarla (listener `after_insert` del modelo `Database`). La Etapa 9 añade a esta lista los pasos de roles, cuentas de clínica y RLS, y la importación del bundle.

### Contenedor de pruebas (paso 2.5)

- La imagen sale del objetivo `analytics-tests` del mismo Dockerfile: el runtime de Airflow más el extra `test` del paquete (`pytest` 9.2.0). Así las herramientas de prueba no quedan en la imagen productiva.
- El servicio monta `analytics-plane/` de solo lectura en `/opt/medicitas/analytics-plane` (directorio de trabajo) y el lago con el grupo 1500, y está en las dos redes. No tiene `depends_on`: se espera que la pila esté arriba. Las pruebas unitarias también corren con `--no-deps`.
- `pytest.ini` registra los marcadores de C13 (`e2`, `ca`, `scd2`, `slow`) con `--strict-markers`, y desactiva la caché de pytest y los `.pyc` porque las fuentes están montadas de solo lectura.
- `tests/unit/test_package_layout.py` comprueba que las capas de D03.7 se importan y que los marcadores de C13 están registrados. Es la base que leerá el generador de la matriz en la Etapa 10.

```
docker compose run --rm analytics-tests pytest --collect-only
docker compose run --rm analytics-tests pytest
```

### Verificación (criterios de aceptación de la Etapa 2, 2026-12-05)

Máquina distinta de la de las Etapas 0 y 1: Docker Desktop 29.9.3 (Compose v5.7.0, WSL2, 15.2 GiB asignados a la VM), sin imágenes ni volúmenes previos. Todo se construyó desde cero.

| Criterio | Resultado |
|---|---|
| `cp .env.example .env` + `docker compose up --build -d --wait` | ✅ `exit=0` en 191 s. Todos los servicios `healthy` y todos los one-shot `Exited (0)`. La primera corrida falló en `airflow-init` por el salto de línea de la URI (ya corregido). La reejecución de `superset-init` encontró el administrador y la conexión existentes y solo los actualizó (idempotencia) |
| UI de Airflow en `http://127.0.0.1:8081` con el admin del `.env` | ✅ `GET /` 200. `POST /auth/token` con `admin_evaluador` 201 (con contraseña errónea, 401). `GET /api/v2/dags` sin token 401 y con token 200 |
| UI de Superset en `http://127.0.0.1:8088` con el admin del `.env` | ✅ `GET /login/` 200 y `POST /api/v1/security/login` con `admin_evaluador` devuelve token |
| La conexión "MediCitas Warehouse" prueba correctamente | ✅ `POST /api/v1/database/test_connection/` → `{"message":"OK"}`. `GET /api/v1/database/1/schemas/` (conexión guardada, vía Thrift) lista las 9 bases más `default`. Banderas: `allow_dml`, `expose_in_sqllab`, `allow_ctas`, `allow_cvas`, `allow_file_upload` y `allow_run_async` en `false`, backend `hive` |
| `medicitas_smoke` termina en `success` y su log muestra las bases del HMS | ✅ `airflow dags unpause` + `airflow dags trigger --run-id smoke-etapa2` → `success`. El log, leído por la API REST (`…/taskInstances/spark_submit_smoke/logs/1`, servido desde el scheduler), muestra `java.version = 17.0.21.1`, `spark.version = 3.5.10`, `hms.databases = default,medicitas_dw,medicitas_dw_perf,medicitas_dw_test,medicitas_meta,medicitas_meta_perf,medicitas_meta_test,medicitas_stage,medicitas_stage_perf,medicitas_stage_test` y `lake.rows = 3`: escribió y leyó Parquet en `lake/test/staging` y después borró la sonda |
| `docker compose run --rm analytics-tests pytest --collect-only` | ✅ 8 pruebas recolectadas (`exit=0`); `pytest` → 8 passed |
| `docker stats` de la pila completa en reposo dentro del perfil de 8 GB | ✅ 3.00 GiB en total, por debajo del tope de 6 GB de D07.8 (tabla siguiente) |
| Reinicio de `superset` conserva la configuración | ✅ Tras `docker compose restart superset`: login del admin y la conexión guardada responden (lista de bases). La caché sigue en el volumen (`/app/superset_home/cache`) |
| Suite Vitest de la Etapa 1 | ✅ `npm test` en el host (Node 26.13.1) con la pila completa arriba: unit 15 archivos y 93 pruebas; integración 11 archivos y 98 pruebas (99.7 s), incluidas las de resiliencia que detienen y arrancan contenedores. Después, todos los servicios siguen `healthy` |
| Reejecutar `up` no falla (idempotencia) | ✅ `docker compose up --build -d --wait` tras cerrar la etapa: `exit=0` en 89 s. `airflow-init` vuelve a aplicar la contraseña del administrador existente (`airflow users reset-password`) y `superset-init` actualiza el administrador y la conexión sin duplicarlos |
| El DAG `medicitas_smoke` fue eliminado | ✅ Archivo borrado de `analytics-plane/dags/` y metadatos eliminados con `airflow dags delete medicitas_smoke -y` |

Aislamiento de red comprobado:
- `analytics-tests` alcanza `postgres`, `spark-thrift-server`, `hive-metastore` y `analytics-postgres`, y escribe en el lago como `airflow` con el grupo 1500.
- `api-gateway` (OLTP) no resuelve `spark-thrift-server`.
- `airflow-api-server` no alcanza el `postgres` del OLTP: solo el scheduler está en la red `medicitas`.

Memoria en reposo (`docker stats`, 6 muestras en ~45 s, pila completa con el OLTP):

| Contenedor | Reposo | Límite |
|---|---|---|
| `airflow-scheduler` | 379 MiB | 1792 MiB |
| `airflow-api-server` | 312 MiB | 512 MiB |
| `airflow-dag-processor` | 227–247 MiB | 384 MiB |
| `spark-thrift-server` | 338 MiB | 1024 MiB |
| `hive-metastore` | 252 MiB | 512 MiB |
| `superset` | 191 MiB | 768 MiB |
| `analytics-postgres` | 147 MiB | 256 MiB |
| **Suma analítica** | **1.81 GiB** | |
| **Suma OLTP** (keycloak 600, rabbitmq 162, postgres 142, 8 servicios + redis ≈ 320) | **1.19 GiB** | |
| **Total** | **3.00 GiB** | tope de 6 GB (D07.8) |

### Consecuencias para las etapas siguientes

- **Etapa 4:** `AnalyticsConfig` puede leer los DSN de las variables `AIRFLOW_CONN_*`, presentes en el scheduler y en `analytics-tests`, en formato JSON. Un `docker compose run` arranca bash con `umask 022`, así que el extractor debe fijar `umask 002` antes de escribir (consecuencia ya anotada en la Etapa 1).
- **Etapa 8:** las tareas Spark usan `spark-submit` del `pyspark` instalado, con `SPARK_DRIVER_MEMORY` y `SPARK_LOCAL_CORES` presentes en el entorno del scheduler.
- **Etapa 9:** `provision.py` se extiende con nuevos `ProvisionStep`, y `superset-init.sh` con la importación del bundle. Además, `.env.example` describe las cuentas de clínica como `clinica_<slug>`, pero el punto 4 de §4.4 de la trazabilidad fija `admin.<slug>`; los desarrolladores deben confirmar cuál usar antes de implementarla.

## Etapa 3 — Cambios en el OLTP

Cambios mínimos y aditivos en la base del OLTP para la extracción incremental (D01.1–D01.4, D09.1). No toca TypeScript ni la documentación OLTP (`docs/erd`, `docs/data`); la Etapa 12 los recoge en `docs/analytics/changes-from-stage-1.md`.

### Cuentas de extracción (pasos 3.1 y 3.2)

| Rol | Base | Atributos | Valores por defecto de la sesión |
|---|---|---|---|
| `sch_etl_extractor` | `medicitas_scheduler` (solo `CONNECT`) | `LOGIN`, `NOBYPASSRLS`, `INHERIT`, sin membresías | `search_path = scheduling, app`, `default_transaction_read_only = on`, `statement_timeout = 120s`, `idle_in_transaction_session_timeout = 60s` |
| `cat_etl_extractor` | `medicitas_catalog` (solo `CONNECT`) | igual | igual, con `search_path = catalog, app` |

- `database/roles/roles.sql` los crea con `pg_temp.ensure_role` y vuelve a aplicar sus contraseñas en cada corrida (`SCH_ETL_EXTRACTOR_PASSWORD` / `CAT_ETL_EXTRACTOR_PASSWORD`, exigidas por `database/bootstrap.sh` y pasadas por `db-bootstrap.environment`).
- `database/migrations/databases.sql` concede el `CONNECT` y fija los valores por defecto con `ALTER ROLE … IN DATABASE … SET`, a partir de una tabla temporal `extraction_logins` (rol → base), igual que el resto del archivo.

### Migraciones (pasos 3.3 y 3.4)

- **Scheduler `V7__analytics_extraction.sql`:**
  - `appointments.change_xid xid8 NOT NULL DEFAULT pg_current_xact_id()` y el índice B-tree `appointments_change_xid_idx`.
  - Trigger `appointments_track_change` (`BEFORE UPDATE`, se dispara después de `appointments_guard_update` por orden alfabético): `version := OLD.version + 1` y `change_xid := pg_current_xact_id()`. Sobrescribe lo que escriba la sentencia, así que el `version = version + 1` del servicio (`pg-scheduler-repository.ts`) y de la semilla V901 no se cuenta dos veces, y una transición rechazada por la máquina de estados no consume versión.
  - `USAGE` sobre `scheduling`, política permisiva `etl_extraction FOR SELECT TO sch_etl_extractor USING (true)` en `appointments`, `tenants`, `catalog_services` y `catalog_professionals`, y `GRANT SELECT` por columna exactamente según C4.
- **Catálogo `V4__analytics_extraction.sql`:** `USAGE` sobre `catalog`, política `etl_extraction` en `specialties` y `GRANT SELECT (id, tenant_id, name)`.
- Las políticas `tenant_isolation` existentes siguen aplicando a todos los demás roles: la nueva política solo amplía la lectura del extractor, que no tiene `BYPASSRLS` ni privilegios de escritura.
- En un volumen existente, Flyway las aplica fuera de orden (`outOfOrder=true`, las semillas V900+ ya están); en uno nuevo, en orden natural antes de las semillas. Las filas que ya existían reciben el `change_xid` de la transacción de la migración.

### Pruebas (paso 3.6)

`tests/integration/test_oltp_extraction_contract.py` (marcadores `e2("E2-1")`, `e2("E2-2")`, `e2("E2-10")`) y su `conftest.py`. Las conexiones del extractor salen de las mismas `AIRFLOW_CONN_OLTP_*` que usará el pipeline. Las escrituras pasan por la ruta real del servicio (`sch_app` → `set_config('role', 'sch_clinic_admin')` con `app.tenant_id`, como `withTransaction`) dentro de transacciones que siempre se revierten. Por eso `analytics-tests`, y solo ese contenedor de herramientas, recibe `SCH_DB_APP_PASSWORD`.

| Caso | Pruebas |
|---|---|
| (a)/(b) versión +1 y `change_xid` = transacción actual | 3 variantes de UPDATE: ruta del servicio (`version = version + 1`), sin `version`, y forzando `version = 1`. El rol del actor no tiene privilegio sobre `change_xid` |
| Transición rechazada | no se versiona (`CheckViolation` del guard) |
| (c) todas las clínicas sin `app.tenant_id` | ≥ 2 clínicas, y por clínica el mismo número de citas que ve la propia clínica por RLS. Las columnas de C4 se leen |
| (d) fuera del contrato | `information_schema` muestra exactamente las columnas de C4 y ningún privilegio de tabla. Se rechazan `patient_id`, `cancel_reason`, `*_by_subject`, `saga_id`, `SELECT *`, `keycloak_subject`, `user_id`, `clinical_notes`, `audit_log` y `outbox_messages` |
| (e) solo lectura | Valores por defecto de la sesión, sin superusuario ni `BYPASSRLS`. INSERT, UPDATE y DELETE fallan por la transacción de solo lectura y, en `READ WRITE` explícito, por falta de privilegios |
| (f) catálogo | `specialties(id, tenant_id, name)` de ≥ 2 clínicas y nada más (`created_at`, `SELECT *`, `services`, `professionals` y `tenants` rechazados). Solo lectura |

```
docker compose run --rm analytics-tests pytest tests/integration/test_oltp_extraction_contract.py -v
```

### Verificación (criterios de aceptación de la Etapa 3, 2026-12-05)

| Criterio | Resultado |
|---|---|
| Flyway en el volumen existente | ✅ `docker compose up --build -d --wait` → `exit=0` en 91 s. `catalog` → v4 y `scheduling` → v7 `[out of order]` (ranks 10 tras V900/V901). Los demás esquemas: "up to date". Roles, valores por defecto y las 4 + 1 políticas comprobados en el catálogo de PostgreSQL |
| Flyway en un volumen nuevo | ✅ Sin `down -v`: `postgres:18` desechable con volumen anónimo en una red temporal, más `bootstrap.sh` y `migrate-all.sh` con los mismos montajes. Los volúmenes `medicitas-*` no se tocaron. Se aplicaron las 7 bases (scheduler V2…V7 → V900/V901, catálogo V2…V4 → V900). La segunda corrida del bootstrap es idempotente. Las 9 citas reprogramadas por la semilla quedan en `version = 2`: el incremento no se cuenta dos veces |
| Pruebas de 3.6 | ✅ `docker compose run --rm analytics-tests pytest` → 40 passed (32 del contrato + 8 unitarias). Sin residuos: versiones y `change_xid` de `appointments` iguales antes y después. Las 40 vuelven a pasar después de Vitest |
| Suite Vitest de la Etapa 1 | ✅ `npm test` en el host (Node 26.13.1) con la pila arriba: unit 15 archivos y 93 pruebas; integración 11 archivos y 98 pruebas (99.4 s): reserva concurrente, autenticación, aislamiento y ciclo de vida de citas (CA8). Todos los servicios siguen `healthy` |

### Consecuencias para las etapas siguientes

- **Etapa 4:** el extractor lee con `sch_etl_extractor` / `cat_etl_extractor` y debe calificar las tablas o confiar en el `search_path` del rol. Las sesiones ya son de solo lectura, así que `BEGIN ISOLATION LEVEL REPEATABLE READ` basta (no hace falta `READ ONLY`). El corte usa `change_xid >= xmin` del snapshot anterior, y `change_xid` es `xid8`: las pruebas lo leen como `change_xid::text` y lo comparan en SQL. `statement_timeout = 120s` limita cada sentencia, no la transacción completa.
- **Etapa 12:** anotar en `changes-from-stage-1.md` los cambios de esta etapa (Message de la Etapa 3 en la trazabilidad).

## Etapa 4 — Extractor, protocolo de lotes y base de control

Extracción por lotes del OLTP a la zona cruda, con corte por snapshot (D02.1), protocolo de lote completo y recuperable (D02.5) y checkpoint transaccional en `analytics_control` (D02.6). El extractor solo serializa; no transforma valores (D02.3).

### Código (pasos 4.1–4.6)

| Capa | Módulo | Responsabilidad |
|---|---|---|
| `config/` | `spaces.py`, `lake.py`, `settings.py` | `ExecutionSpace` (C1: esquema de control y bases HMS por espacio), `LakePaths` (todas las rutas de C2), `AnalyticsConfig` inmutable. Los DSN salen de las mismas `AIRFLOW_CONN_*` en JSON que usa el pipeline; `repr` nunca muestra contraseñas |
| `domain/` | `sources.py`, `batches.py`, `manifest.py` | Las 5 fuentes con sus campos C4 (solo se renombran los `id`), columnas prohibidas, `BatchId` (`<modo>-<UTC>-<xmax>`), estados de `raw_batch`, `Snapshot` y el manifiesto C3 (`schema_version` 1) |
| `infrastructure/` | `control/repository.py` | `ControlRepository` (psycopg 3). Una transacción por operación; transiciones protegidas con `WHERE status = …`; `mark_validated_and_advance` marca `VALIDATED` y avanza el checkpoint de las 5 fuentes en la **misma** transacción, solo hacia adelante |
| | `oltp/reader.py`, `oltp/serialization.py` | `REPEATABLE READ READ ONLY` con `pg_current_snapshot()` como primera sentencia, cursores de servidor con `itersize` y sesión en UTC. Serializador JSON explícito: UUID → texto, `timestamptz` → ISO-8601 con offset; `xid8` llega como texto del driver; cualquier otro tipo es un error |
| | `raw/writer.py`, `raw/inspection.py` | Partes `part-NNNNN.jsonl.gz` (rotación por `extract_rows_per_file`, SHA-256 de los bytes comprimidos, `mtime=0`), `fsync` de archivos y directorios, manifiesto, rename atómico y `discard`. El inspector vuelve a medir conteos y checksums desde disco |
| | `faults.py` | `FaultInjector` (protocolo), `NoOpFaultInjector` por defecto, `ConfiguredFaultInjector` con sintaxis `punto[:N]`; se rechaza en `main` (`FaultInjectionNotAllowed`) |
| | `structured_logging.py` | Logs JSON por línea; solo se registran los campos pasados explícitamente (nunca registros ni secretos) |
| `application/` | `extract_batch.py`, `validate_raw_batch.py` | Casos de uso `ExtractBatch` y `ValidateRawBatch`, con dependencias inyectadas por constructor |
| `jobs/` | `extract.py`, `validate_raw.py`, `common.py` | Entrypoints delgados y raíz de composición (`build_*`, reutilizada por las pruebas). `umask 002`. Código de salida: 0 éxito, 1 fallo del trabajo (falla inyectada, lote inválido), 2 configuración inválida |

```
python -m medicitas_analytics.jobs.extract --mode initial|incremental [--env main|test|perf] [--fault-point extract.after_n_rows:100]
python -m medicitas_analytics.jobs.validate_raw [--mode initial|incremental] [--env …] [--batch-id <id>]
```

### Protocolo del lote

1. **Recuperación.** Los lotes `WRITING` y los directorios huérfanos de `_incoming` pasan a `ABANDONED` (con la lista de lo borrado en `error`) y se eliminan sus restos: `_incoming/<batch_id>` y los directorios finales que ya se hubieran renombrado.
2. **Punto de partida.** `initial` lee todo y se rechaza si ya existe un checkpoint. `incremental` lee las citas con `change_xid >= snapshot_xmin` del checkpoint de `appointments`. Las dimensiones se leen completas en cada lote (son pequeñas; el SCD2 de la Etapa 6 detecta los cambios).
3. **Snapshot.** Citas, clínicas, profesionales y servicios en un único snapshot del scheduler; especialidades desde el catálogo en otra conexión de solo lectura. Se registra `WRITING` con el snapshot, `xmin_from` y `xmin_to = xmin` del snapshot.
4. **Escritura.** `raw/_incoming/<batch_id>/<source>/part-*.jsonl.gz` con `fsync`, copia del manifiesto C3 completo en cada fuente, punto de falla `extract.before_rename`, rename de cada fuente a `raw/<source>/batch_id=<batch_id>/` con `fsync` del padre, y `COMPLETE` en control (conteos, archivos con SHA-256 y ruta).
5. **Validación.** Para cada lote `COMPLETE`, en orden de extracción (o solo `--batch-id`): manifiestos legibles e idénticos entre fuentes, coherentes con control (modo, snapshot, ventana, versión de esquema, conteos), y por archivo SHA-256 y número de líneas medidos desde disco. Si todo coincide → `VALIDATED` + checkpoint; si no → `FAILED` con el motivo y el checkpoint no se mueve. Revalidar un lote `VALIDATED` no hace nada (reintentos seguros).

Un lote solo está listo con `COMPLETE`/`VALIDATED` en control. Con 5 fuentes no hay un único rename atómico; el estado en control es la señal de lote completo y el reintento limpia cualquier promoción parcial.

### Decisiones de los desarrolladores tomadas en la Etapa 4 (2026-12-05)

1. Disposición del lote y limpieza de restos tal como se describe arriba (rename por fuente, manifiesto completo en cada fuente, listo solo con `COMPLETE`, el reintento borra los restos).
2. Las pruebas de CA4 hacen una cancelación real de una cita futura de la semilla (como `sch_clinic_admin`, con motivo sintético).
3. El número de los puntos de falla va como sufijo: `fault_point=extract.after_n_rows:100` (por defecto 1).
4. `validate_raw` valida todos los lotes `COMPLETE` en orden (o solo `--batch-id`) y el checkpoint solo avanza.

### Detalles de implementación (sin cambio de arquitectura)

- **Unicidad del `batch_id`.** El extractor no consume xids, así que un reintento inmediato, en el mismo segundo y sin escrituras en el OLTP entre medio, obtiene el mismo `xmax` y el mismo `batch_id` que el intento abandonado (lo detectó la primera corrida de las pruebas). Se mantiene el formato de C2: si el id ya existe en control, el extractor espera al siguiente segundo.
- Los tamaños de página del cursor (`extract_itersize`, 2000) y de parte (`extract_rows_per_file`, 100 000) son valores por defecto de `AnalyticsConfig`, no variables de entorno nuevas; las pruebas usan 100 y 1000 para cruzar fronteras de página y de parte.
- Una fuente sin registros (p. ej. un incremental sin citas nuevas) igual tiene un `part-00000.jsonl.gz` vacío, para que todas las fuentes de un lote tengan la misma forma para Spark.
- Ante cualquier excepción el extractor no limpia en caliente: deja el lote `WRITING` y el siguiente intento lo abandona. Es el mismo camino que una caída real (`SIGKILL`).

### Pruebas (paso 4.7)

| Archivo | Marcadores | Qué prueba |
|---|---|---|
| `tests/unit/test_record_serializer.py`, `test_batch_id.py`, `test_batch_manifest.py`, `test_fault_injector.py`, `test_config.py`, `test_raw_zone.py` | — | Serializador, `batch_id`, manifiesto C3, `FaultInjector` (incluido el rechazo en `main`), configuración por espacio y escritor/inspector sobre un lago temporal (rotación de partes, checksum, promoción y descarte de una promoción parcial) |
| `tests/integration/test_extraction_cut.py` | `e2("E2-2")`, `ca("CA4")` | (1) Una transacción abierta durante el lote k no aparece en k, el checkpoint (`xmin` de k) no pasa su xid y aparece en k+1 con la nueva versión. (2) La cancelación real de una cita aparece en k+1 (sin `cancel_reason` ni actor). (3) Solape: un cambio confirmado con `change_xid ≥ xmin` está en k y se relee en k+1 con la misma versión |
| `tests/integration/test_extraction_recovery.py` | `e2("E2-3")`, `ca("CA4")` | Fallas en `extract.after_n_rows:250` y `extract.before_rename`, y `SIGKILL` del proceso (`blocking_extraction.py`, doble de prueba de `FaultInjector` que se bloquea tras 1500 filas): el lote queda `WRITING`, nada promovido, sin checkpoint; el reintento lo abandona, borra sus restos y produce un lote `VALIDATED` con todas las filas de origen. También: lote alterado en disco → `FAILED` sin checkpoint, y las restricciones de modo |
| `tests/integration/test_raw_privacy.py` | `e2("E2-10")` | Cada registro de cada fuente tiene exactamente los campos de C4 y ninguna columna prohibida aparece como clave en partes ni manifiestos |

Las pruebas de integración corren en el espacio `test` (`control_test`, `lake/test`). El fixture `clean_test_space` vacía ese esquema y su zona cruda antes de cada prueba y se niega a tocar otro espacio. `tests/integration/oltp_support.py` reúne los helpers que comparten con las pruebas de la Etapa 3.

### Verificación (criterios de aceptación de la Etapa 4, 2026-12-05)

| Criterio | Resultado |
|---|---|
| `docker compose exec airflow-scheduler python -m medicitas_analytics.jobs.extract --mode initial --env main` y luego `validate_raw` | ✅ Ambos con `exit=0`. Lote `initial-20261206T045708Z-4638` `VALIDATED`: snapshot `4638:4638:`, `xmin_to` 4638, conteos appointments 2444 (igual a `count(*)` del OLTP), clinics 5, professionals 31, services 24, specialties 11. Las 5 copias del manifiesto son idénticas; checkpoint de las 5 fuentes en `xmin` 4638. Archivos `airflow:1500` con `rw-rw-r--` |
| Todas las pruebas de 4.7 | ✅ `docker compose run --rm analytics-tests pytest` → 102 passed (61 unitarias + 41 de integración, incluidas las 32 de la Etapa 3). La suite de integración se repitió dos veces más sin fallos |
| Inyección de fallas en `main` | ✅ `--fault-point extract.before_rename --env main` → código de salida 2, sin crear lotes |
| Suite Vitest de la Etapa 1 (no obligatoria: la etapa no toca el OLTP ni el compose; se corrió porque las pruebas cancelan citas reales) | ✅ `npm test`: unit 93/93, integración 98/98 |

### Consecuencias para las etapas siguientes

- **Etapa 5:** leer cada fuente desde `raw/<source>/batch_id=<id>/` (con `RawBatchInspector`/`LakePaths`), solo de lotes `VALIDATED` en control. `validate_raw` no crea la fila de `warehouse_apply`; la Etapa 5 debe tratar como pendientes los lotes `VALIDATED` sin aplicación registrada (o crearla al empezar).
- **Etapa 8:** el DAG pasa el `batch_id` por XCom a `validate_raw --batch-id`. Las fallas de datos (código 1 de `validate_raw`) no deben reintentarse; las de configuración salen con 2. Dos extracciones simultáneas sobre el mismo espacio se abandonarían mutuamente sus lotes `WRITING`: el lease de D06.4 debe envolver `extract`.

## Etapa 5 — Staging, calidad y cuarentena (PySpark)

Cada lote `VALIDATED` pasa de la zona cruda a `medicitas_stage[_env]`: registros tipados, validados con las reglas de C9, normalizados a UTC con fechas locales de la clínica (D03.5), filtrados por alcance (D03.6) y deduplicados dentro del lote (D03.3). Los rechazados quedan en `quarantine_records` con todos sus motivos (D03.4). Todo corre en Spark, sin pandas ni bucles de Python por fila.

### Código (pasos 5.1–5.7)

| Capa | Módulo | Responsabilidad |
|---|---|---|
| `domain/` | `schemas.py` | `StructType` explícitos: crudo (cada campo de C4 como `StringType` + `_corrupt_record`), staging tipado (instantes como `<campo>_utc`) y cuarentena (C6). `RECORD_FIELDS` declara el tipo de destino de cada campo de C4 |
| | `normalization.py` | Expresiones `Column`: instante ISO-8601 **con offset** → UTC (sin offset o fecha imposible → NULL), enteros, UUID, y fecha/hora local, `date_key` y mes con `from_utc_timestamp` y la zona IANA de la clínica |
| | `rules.py` | Patrón Estrategia: `Rule(rule_id, reason_code, condition, detail)` y el catálogo R01–R10 de C9. `RecordContract` por fuente (clave de negocio, obligatorios, UUID). Un registro corrupto (R01) no se evalúa con las demás reglas |
| | `appointments.py`, `reconciliation.py` | Estados de la cita, alcance (`held` diferido, `released` fuera de alcance), `RecordOutcome` y `StageCounts` (conciliación de C5) |
| `application/` | `validator.py` | `RecordValidator`: compone cualquier lista de reglas en **una** proyección; `rule_ids` y `reason_codes` como arreglos, `reason_detail` con la explicación de cada motivo |
| | `staging/records.py`, `staging/appointments.py` | `SourceStaging` (plantilla): normaliza → `_prepare` → reglas → resultado único por registro (rechazado → excluido por alcance → `row_number()` por clave de negocio con `version DESC`). `AppointmentStaging` agrega zona horaria y fechas locales, el alcance y los contadores |
| | `stage_batch.py` | Caso de uso `StageBatch` con dependencias inyectadas (lector, almacén de particiones, directorio de clínicas, control, métricas, `FaultInjector`) |
| `infrastructure/` | `spark/session.py` | Fábrica de `SparkSession`: `local[SPARK_LOCAL_CORES]`, catálogo Hive desde `SPARK_CONF_DIR`, sesión UTC y `timeParserPolicy=CORRECTED` |
| | `staging/reader.py`, `staging/store.py`, `staging/clinics.py` | Lectura de las partes `part-*.jsonl.gz` con esquema explícito y `PERMISSIVE`; escritura de **una** partición por tabla y lote (`overwrite` solo del directorio del lote) y registro con `ALTER TABLE … ADD IF NOT EXISTS PARTITION … LOCATION`; zonas horarias de `dim_clinic` publicada (vacío antes de la primera publicación) |
| | `control/repository.py`, `control/metrics.py` | `warehouse_apply` (`PENDING` → `STAGED`; nunca reabre un lote `PUBLISHED`) y `run_metrics` (upsert por `run_id`: un reintento reemplaza los contadores, no los suma) |
| `jobs/` | `stage_batch.py` | Entrypoint para `spark-submit` (o `python -m`) |
| `sql/ddl/` | `10_stage.sql` | DDL de las 6 tablas de `medicitas_stage[_env]` (externas, Parquet, `PARTITIONED BY (batch_id)`), aplicado por `warehouse-ddl` en los 3 espacios |

```
spark-submit --master "local[${SPARK_LOCAL_CORES}]" --driver-memory "${SPARK_DRIVER_MEMORY}" \
  <site-packages>/medicitas_analytics/jobs/stage_batch.py [--env main|test|perf] [--run-id <id>] \
  [--dag-run-id <id>] [--batch-id <id>] [--mode <modo>] [--fault-point stage.after_write[:N]]
```

### Flujo por lote

1. `warehouse_apply` → `PENDING` (la fila se crea aquí; `validate_raw` no la crea).
2. Dimensiones (`clinics`, `professionals`, `services`, `specialties`): tipado, reglas genéricas y la versión máxima por clave.
3. Citas: zona horaria de la clínica (primero las clínicas del lote, después `dim_clinic` publicada), fechas locales, R01–R10, alcance y deduplicación.
4. Antes de escribir: las citas leídas deben coincidir con el manifiesto y `leídos = válidos + rechazados + diferidos + fuera de alcance + duplicados`; si no, el lote no se escribe.
5. Una partición por tabla: `staging/stg_<fuente>/batch_id=<id>/` con los válidos y `quarantine/batch_id=<id>/` con los rechazados de todas las fuentes (un archivo Parquet por partición).
6. Punto de falla `stage.after_write`, luego `warehouse_apply` → `STAGED`. Al final de la corrida, los contadores de las citas en `run_metrics` (`status = 'STAGED'`, duración en `task_durations.stage_batch`).

Una falla deja el lote en `PENDING`. La corrida siguiente reescribe las mismas particiones en la misma ubicación sin tocar las de otros lotes.

### Decisiones de los desarrolladores tomadas en la Etapa 5 (2026-12-05)

1. El directorio de staging lleva el nombre de la tabla del catálogo: `staging/stg_appointments/batch_id=<id>/` (C2 `staging/<table>/`).
2. Las dimensiones también pasan por las reglas genéricas (R01, R02, R03, R04, R07) y sus rechazos van a `quarantine_records` con su `source`. `run_metrics` concilia solo las citas (el hecho); la conciliación por Thrift filtra `source = 'appointments'`.
3. Cada corrida procesa todos los lotes `VALIDATED` que aún no están `PUBLISHED`, incluso los ya `STAGED`, en orden de extracción (o solo `--batch-id`). Repetir la corrida da el mismo resultado.

### Detalles de implementación (sin cambio de arquitectura)

- **Orden de clasificación.** Sigue el paso 5.3: reglas → alcance → deduplicación. La ventana `row_number()` solo compite entre candidatos válidos y en alcance. Los empates de versión se desempatan por `updated_at`/`replicated_at` y luego por el texto crudo, así que el mismo lote siempre deja el mismo registro.
- **Obligatorios de las dimensiones (R02):** la clave de negocio y `version`; en `clinics` también `timezone`, porque sin ella no hay fechas locales (R10).
- **`raw_record`** es la línea corrupta tal cual (R01) o el registro leído serializado con sus campos de C4 (nulos incluidos, valores como texto). Nunca contiene campos fuera del contrato.
- **`read`** se mide sobre los registros crudos, de forma independiente de la clasificación. Así la conciliación detecta un registro perdido o multiplicado (por ejemplo, por un join), no solo una identidad aritmética.
- **Fechas locales en staging:** `scheduled_start_local`, `scheduled_date_key`, `scheduled_month` (partición del hecho, D04.4) y las claves locales de creación, cancelación y desenlace (NULL si no aplican; la Etapa 6 las traduce a `-1`).
- **`spark.sql.legacy.timeParserPolicy=CORRECTED`:** una fecha imposible es NULL y R04 la rechaza, en lugar de abortar el job.
- **`run_metrics.mode`:** `--mode` si se pasa; si no, el modo de los lotes (`initial`, `incremental`, o varios unidos por coma).

### Pruebas (paso 5.8)

| Archivo | Marcadores | Qué prueba |
|---|---|---|
| `tests/unit/test_quality_rules.py` | `e2("E2-5")`, `ca("CA5")` | Cada regla R02–R10 con casos inválidos y válidos sobre los mismos campos; R01 solo (sin ruido); registro con varios motivos (`["R03","R06","R07"]` y su detalle); catálogo R01–R10 sin R11; reglas genéricas de las dimensiones; fila de cuarentena con clave y registro crudo |
| `tests/unit/test_appointment_staging.py` | `e2("E2-5")`, `ca("CA5")` | Cita a las 19:00 en Costa Rica (01:00 UTC del día siguiente) en su día y mes locales; cambio de mes; mismo instante con offsets distintos en clínicas de UTC−6 y UTC−5; claves locales opcionales; zona del lote antes que la publicada; `held`/`released`; versión máxima y duplicados; desempate determinista; esquema de `stg_appointments`; conciliación con los 5 resultados |
| `tests/unit/test_dimension_staging.py`, `test_reconciliation.py` | `e2("E2-5")` | Versión máxima de dimensiones, esquemas tipados, cuarentena de dimensiones, `StageCounts` |
| `tests/unit/test_stage_batch_use_case.py` | `e2("E2-5")` | `StageBatch` con dobles: una partición por tabla, `PENDING` → `STAGED`, métricas; `stage.after_write` deja el lote `PENDING` sin métricas; conteo distinto del manifiesto no escribe nada; varios lotes suman |
| `tests/unit/test_staging_schemas.py` | `e2("E2-5")`, `e2("E2-10")` | Campos tipados = C4; esquema crudo todo texto; `10_stage.sql` aplicado a un catálogo en memoria coincide columna por columna con los esquemas de `domain/schemas.py` (partición y ubicación incluidas); ninguna columna prohibida |
| `tests/unit/test_no_pandas.py` | `e2("E2-5")` | Ningún módulo de `medicitas_analytics` importa pandas ni usa `toPandas`/`pandas_udf`/`applyInPandas`/`mapInPandas`, e importar el paquete completo en un intérprete nuevo no carga pandas |
| `tests/integration/test_stage_batch.py` | `e2("E2-5")`, `ca("CA5")` | Lote inicial real en el espacio `test` → `spark-submit` del job → `STAGED`, `run_metrics` concilia y coincide con `count(*)` por el Thrift Server; segunda corrida idéntica (mismos conteos, un archivo por partición, métricas no duplicadas); `stage.after_write` → código 1, `PENDING`, sin métricas, y el reintento lo deja `STAGED`; falla en `main` → código 2 |

Las pruebas unitarias usan una `SparkSession` local creada con la misma fábrica de los jobs (`hive=False`: catálogo en memoria, sin metastore). El fixture `clean_stage_space` borra además las particiones del espacio `test` (catálogo vía Thrift y directorios).

### Verificación (criterios de aceptación de la Etapa 5, 2026-12-05)

| Criterio | Resultado |
|---|---|
| El lote inicial de la Etapa 4 se procesa a staging | ✅ `docker compose run --rm warehouse-ddl` creó las tablas en los 3 espacios. `docker compose exec airflow-scheduler spark-submit --master local[2] … stage_batch.py --env main --run-id acceptance-etapa5` → `exit=0`. Lote `initial-20261206T045708Z-4638`: `warehouse_apply` `STAGED` |
| `count(*)` por el Thrift Server concilia con `run_metrics` | ✅ `run_metrics`: leídos 2444 = válidos 2440 + rechazados 0 + diferidos 0 + fuera de alcance 4 (`released`) + duplicados 0. Thrift: `stg_appointments` 2440 (attended 1338, booked 700, cancelled 244, no_show 141, rescheduled 17), `quarantine_records` 0; `stg_clinics` 5, `stg_professionals` 31, `stg_services` 24, `stg_specialties` 11 (iguales al manifiesto). Ejemplo de fecha local: 00:15 UTC del 23/10 → 18:15 del 22/10 en Costa Rica, `scheduled_date_key` 20261022. Un archivo Parquet por partición, `airflow:1500` `rw-rw-r--` |
| Pruebas de 5.8 | ✅ `docker compose run --rm analytics-tests pytest` → 232 passed (188 unitarias + 44 de integración, incluidas las de las Etapas 3 y 4) |
| Suite Vitest de la Etapa 1 | No aplica: la etapa no toca el OLTP ni el compose |

### Consecuencias para las etapas siguientes

- **Etapa 6:** leer `stg_*` de los lotes `STAGED` de la corrida (las particiones de `medicitas_stage[_env]`). Las citas ya vienen en alcance y deduplicadas, con `version`, instantes UTC y claves locales (NULL → `-1`). Para R11 `STALE_VERSION`, tener en cuenta que volver a preparar un lote reescribe toda su partición de `quarantine_records`. `rows_stale`, `rows_inserted`, `rows_updated` e `inferred_members` se agregan a la fila de `run_metrics` del mismo `run_id`.
- **Etapa 7:** al publicar, `warehouse_apply` → `PUBLISHED` con `publication_id`. Un lote `PUBLISHED` ya no se vuelve a preparar.
- **Etapa 8:** `spark_stage_batch` llama al job con `--run-id`/`--dag-run-id` del DAG run y `--mode` del parámetro. Una falla de staging deja los lotes `PENDING` y el reintento de la tarea es seguro.

## Etapa 6 — Dimensiones (SCD2) y hechos

Los lotes `STAGED` de la Etapa 5 se convierten en una **publicación preparada**: dimensiones y particiones afectadas del hecho escritas en directorios nuevos e inmutables (`…/pub=<publication_id>/`), validadas y registradas en el diario (`publication` → `STAGED`, una entrada `PENDING` por tabla y partición). Nada de esto es visible todavía: el swap, la compuerta y la recuperación son de la Etapa 7. Todo corre en Spark, sin pandas ni bucles de Python por fila.

### Código (pasos 6.1–6.5)

| Capa | Módulo | Responsabilidad |
|---|---|---|
| `sql/ddl/` | `20_dw.sql`, `21_meta.sql` | `medicitas_dw[_env]`: `dim_date`, `dim_clinic`, `dim_service`, `dim_professional`, `dim_appointment_status` y `fact_appointment` (`PARTITIONED BY (scheduled_month)`); `medicitas_meta[_env]`: `load_status` y `pipeline_runs`. Tablas externas Parquet. Las no particionadas nacen apuntando a un directorio vacío `pub=initial` (nunca a la raíz de la tabla, para que un `pub=<id>` sin publicar no se lea como dato publicado); `warehouse-ddl` crea esos directorios |
| `domain/` | `warehouse.py` | Esquemas explícitos (C7), miembros especiales `-1`/`-2`, etiquetas `"Pendiente"`/`"Desconocido"`, vigencias `0001-01-01`/`9999-12-31`, calendario en español y filas de `dim_appointment_status` |
| | `surrogate_keys.py` | Claves `xxhash64` con prefijo de tipo (D04.3) y `attr_hash` de la especialidad (D04.6) |
| | `publications.py`, `facts.py` | `PublicationId` (`pub-<UTC>-<8 hex>`), estados del diario, `SwapEntry`; `FactChange` y `FactCounts` (conciliación `staged = inserted + updated + already_applied + stale + superseded`) |
| `application/dimensions/` | `scd1.py` | `dim_clinic` y `dim_service`: el último registro de la corrida sobrescribe al publicado (SCD1), con miembros inferidos y el miembro desconocido |
| | `professional.py` | `dim_professional` SCD2 (tabla de acciones en el docstring): una observación por lote en orden de extracción; nueva versión solo si cambia el hash de la especialidad |
| | `specialties.py`, `members.py`, `static.py` | Nombre de especialidad (lote → publicado → `"Pendiente"`), miembros inferidos/desconocidos, `dim_date` y `dim_appointment_status` |
| | `validation.py` | Paso 6.3: unicidad de claves, colisiones de hash, `tenant_id`, una versión vigente por profesional e intervalos contiguos sin solape |
| | `build_dimensions.py` | Caso de uso `BuildDimensions`: abre (o reutiliza) la publicación, construye, escribe, valida lo escrito y registra el diario |
| `application/facts/` | `planner.py` | `FactPlanner`: versión por cita, filas del hecho, vínculos de reprogramación y particiones afectadas (D05.1) |
| | `validation.py`, `build_facts.py` | Obligatorios, unicidad de `(tenant_id, appointment_id)` y FK a las dimensiones que expondrá la publicación; caso de uso `BuildFacts` |
| `application/` | `frames.py`, `warehouse_ports.py` | Ayudas de DataFrame (orden de lotes, versión más reciente, literales UTC) y los puertos (protocolos) de los casos de uso |
| `infrastructure/` | `catalog/metastore.py` | Fachada del metastore (lectura de `LOCATION` de tablas y particiones; la Etapa 7 añade los swaps) |
| | `warehouse/{store,published,stale}.py` | Directorios `pub=<id>` del lago, el warehouse publicado por nombre y el archivo R11 de cuarentena |
| | `control/publications.py`, `control/metrics.py` | Diario (`publication`, `publication_partition`) y columnas de `run_metrics` de cada tarea |
| | `staging/staged.py`, `spark/session.py` | Lectura de `stg_*` por lote; modo de rebase Parquet `CORRECTED` |
| `jobs/` | `build_dimensions.py`, `build_facts.py` | Entrypoints para `spark-submit` (o `python -m`) |

```
spark-submit --master "local[${SPARK_LOCAL_CORES}]" --driver-memory "${SPARK_DRIVER_MEMORY}" \
  <site-packages>/medicitas_analytics/jobs/build_dimensions.py [--env main|test|perf] [--run-id <id>] \
  [--dag-run-id <id>] [--publication-id <pub-…>] [--mode <modo>]
spark-submit … <site-packages>/medicitas_analytics/jobs/build_facts.py [--env …] [--run-id <id>] \
  [--dag-run-id <id>] [--publication-id <pub-…>]
```

### Flujo

1. **Publicación.** `build_dimensions` toma los lotes `STAGED` en orden de extracción (ninguno → termina con 0 sin publicación). Crea la publicación `PLANNED` o reutiliza la abierta si está `PLANNED`/`STAGED` (reintento: vuelve a `PLANNED` sin entradas). Si hay una publicación `VALIDATED` o posterior, se niega: primero hay que recuperarla (Etapa 7).
2. **Dimensiones.** `dim_clinic`, `dim_service` y `dim_professional` se reconstruyen sobre las publicadas, con miembros inferidos para toda clave que referencian las citas de los lotes; `dim_date` y `dim_appointment_status` solo mientras no estén publicadas. Se escriben en `warehouse/<tabla>/pub=<id>/`, se validan **leyendo lo escrito** y se registra una entrada `PENDING` por tabla (`old_location` = lo que apunta hoy el catálogo).
3. **Hechos.** `build_facts` (misma publicación) planifica con el hecho publicado y la `dim_professional` de la publicación, escribe cada mes afectado completo en `warehouse/fact_appointment/scheduled_month=M/pub=<id>/` (un archivo por mes), valida obligatorios, unicidad y FK, reemplaza el archivo R11 de cada lote, registra una entrada por mes (`old_location` NULL si el mes es nuevo) y deja la publicación `STAGED`.
4. **Métricas.** Ambas tareas actualizan la fila de `run_metrics` del mismo `run_id` sin tocar los contadores de staging: `inferred_members`; `rows_inserted`, `rows_updated`, `rows_stale`, `overlap_rows` (ya aplicadas + superadas), `partitions_affected`; `publication_id` y duración por tarea.

### Reglas del hecho (D03.3, D04.7, D05.1)

| Caso | Resultado |
|---|---|
| Versión mayor que `applied_version` | `UPDATED`: la fila se reescribe en su partición (nueva y anterior si cambió de mes) |
| Sin hecho publicado | `INSERTED` |
| Misma versión | `ALREADY_APPLIED`: no se reconstruye nada (repetir un lote no cambia el hecho, CA3) |
| Versión menor | `STALE`: R11 `STALE_VERSION` a cuarentena; el hecho no retrocede (CA5) |
| Otra versión de la misma cita en un lote posterior de la corrida | `SUPERSEDED` |

- `professional_key` = versión con `valid_from_utc ≤ created_at_utc < valid_to_utc`. `created_at` no cambia y las claves de versión son estables, así que una cita ya publicada resuelve a la misma versión al actualizarse: un cambio de estado no la mueve.
- Reprogramación: `rescheduled_to_appointment_id` de una cita es la cita (más reciente) cuyo `rescheduled_from_id` apunta a ella, entre las publicadas y las cambiadas. Si el origen ya estaba publicado y no viene en el lote, su fila se reescribe con el mismo `applied_version` y su partición entra entre las afectadas.
- Claves de fecha locales; `-1` cuando el hito no ocurrió y `-2` si falta o queda fuera de `dim_date`.
- `published_at_utc` = instante de la publicación (`publication.created_at`), igual en cada reintento de la misma publicación: reconstruir desde el mismo estado escribe exactamente las mismas filas.

### Detalles de implementación (sin cambio de arquitectura)

- **`pub=initial`.** Las tablas no particionadas necesitan una `LOCATION` antes de la primera publicación. Apuntarlas a la raíz de la tabla haría que Spark leyera también los `pub=<id>` aún no publicados, así que nacen en un directorio vacío `pub=initial`, que `warehouse-ddl` crea con el resto de las raíces del lago. El hecho, particionado, sí usa su raíz: solo se leen las particiones registradas.
- **Fechas antiguas en Parquet.** `valid_from_utc = 0001-01-01` (D04.6) es anterior a 1582. Spark 3 se niega a escribirla con la configuración por defecto, así que la fábrica de sesiones fija los modos de rebase de Parquet en `CORRECTED` (calendario gregoriano proléptico, el nativo de Spark 3). Los literales de vigencia se construyen desde texto UTC y no desde `datetime` de Python, que cruzaría a la JVM como `java.sql.Timestamp` (calendario juliano híbrido).
- **R11 en cuarentena.** R11 se decide en `build_facts`, después de que el staging escribió la partición de cuarentena del lote. Las filas R11 van a un archivo de nombre fijo dentro de esa partición (`r11-stale-version.parquet`), reemplazado completo en cada construcción (escritura aparte en el mismo volumen + `rename`). Así un reintento no duplica filas, y volver a preparar el lote lo borra hasta la siguiente construcción.
- **Miembro desconocido `-2`** en `dim_clinic`, `dim_service` y `dim_professional` (además de `dim_date`), para que ningún hecho apunte a una clave que la dimensión no tenga.
- **`inferred_members`** cuenta los miembros inferidos presentes en las dimensiones preparadas (no solo los nuevos), como alerta de los que nunca se completan (D04.8).
- **Varias observaciones por corrida.** `dim_professional` aplica cada lote de la corrida como una observación en orden de extracción (con `localCheckpoint()` entre lotes para acotar el plan). Las SCD1 toman la versión más reciente de la corrida.

### Pruebas (paso 6.6)

| Archivo | Marcadores | Qué prueba |
|---|---|---|
| `tests/unit/test_professional_scd2.py` | `scd2`, `e2("E2-7")`, `e2("E2-8")` | Primera observación `[0001-01-01, 9999-12-31)`; cambio de especialidad cierra en `replicated_at` y abre otra versión con su clave; repetir el cambio no crea versión; nombre y estado tipo 1 sobre todas las versiones; versión vieja o igual ignorada; volver a la especialidad anterior es una versión nueva; dos lotes de una corrida = dos observaciones; reconstruir con las mismas entradas da las mismas filas; inferido completado conserva su clave; ida y vuelta por Parquet de las vigencias |
| `tests/unit/test_fact_planner.py` | `e2("E2-7")`, `e2("E2-8")`, `ca("CA3")`, `ca("CA5")`, `scd2` | Carga inicial (claves, fechas locales, banderas, medidas, linaje); cancelación actualiza en su lugar y conserva el resto de la partición; versión atrasada → R11 sin retroceso; mismo lote dos veces → nada cambia; planificar dos veces = mismas filas (checksum); cambio de mes reconstruye ambas particiones; reprogramación con vínculo en ambas direcciones (en el mismo lote y con el origen ya publicado); versiones de varios lotes; citas antes/después del cambio de especialidad asociadas a su versión y un cambio de estado no las mueve; `-2` como último recurso; unicidad y FK |
| `tests/unit/test_dimensions.py` | `e2("E2-7")`, `scd2` | Claves deterministas; `dim_date` (5844 días + especiales, día ISO, nombres en español); `dim_appointment_status`; SCD1 con claves estables, inferidos y desconocido; nombre de especialidad con respaldo; cada falla de validación (dos vigentes, solape, hueco, origen, cierre, intervalo vacío, clave repetida, colisión) |
| `tests/unit/test_build_warehouse_use_cases.py` | `e2("E2-8")` | `BuildDimensions`/`BuildFacts` con dobles: sin lotes no hay publicación; entradas `PENDING` por tabla y por mes (`old_location` NULL para meses nuevos); estáticas solo la primera vez; reintentos reutilizan la publicación; una publicación `VALIDATED` bloquea; hechos sin dimensiones se rechazan |
| `tests/unit/test_warehouse_model.py` | `e2("E2-7")`, `e2("E2-8")`, `e2("E2-10")` | `20_dw.sql`/`21_meta.sql` en un catálogo en memoria = esquemas de `domain/warehouse.py` (partición y ubicación incluidas); sin columnas prohibidas; `PublicationId`, rutas de C2, estados y `FactCounts` |
| `tests/integration/test_build_warehouse.py` | `e2("E2-5")`, `e2("E2-7")`, `e2("E2-8")`, `ca("CA3")`, `ca("CA5")` | Lote inicial real en el espacio `test` → `spark-submit` de staging, dimensiones y hechos → publicación `STAGED` con sus entradas; por el Thrift Server: una fila por cita válida, una versión vigente por profesional, sin `-2`, warehouse aún vacío; reintento de `build_facts` con particiones idénticas (checksum); reintento de `build_dimensions` reutiliza la publicación; publicación inexistente → código 1; archivo R11 reemplazado sin duplicados |

`tests/integration/warehouse_support.py` deja el espacio `test` vacío antes de cada prueba (particiones de staging y del hecho fuera del catálogo, tablas no particionadas de vuelta a `pub=initial`, directorios borrados) y ejecuta los jobs como lo hará el DAG.

### Verificación (criterios de aceptación de la Etapa 6, 2026-12-06)

| Criterio | Resultado |
|---|---|
| Con el lote inicial, el staging de publicación contiene dimensiones y particiones válidas (6.3, unicidad/FK) y el diario queda `STAGED` | ✅ Pila levantada desde volúmenes vacíos (`up --build -d --wait`, `exit=0`; `warehouse-ddl` creó `medicitas_dw`/`medicitas_meta` y los `pub=initial` en los 3 espacios). En `main`: `extract --mode initial` + `validate_raw` → lote `initial-20261206T082807Z-1002` (2316 citas, 3 clínicas, 9 profesionales, 18 servicios, 9 especialidades); `spark-submit` de `stage_batch`, `build_dimensions` y `build_facts` con `--run-id acceptance-etapa6` → `exit=0` los tres. Publicación `pub-20261206T082833Z-dda7214a` `STAGED` con 8 entradas `PENDING`: 5 dimensiones (`old_location` = `pub=initial`) y 3 meses 2026-10/11/12 (`old_location` NULL). `run_metrics`: leídos 2316 = válidos 2316 = insertados 2316, actualizados/atrasados/solape 0, `inferred_members` 0, `partitions_affected` 3. Por el Thrift Server sobre los directorios `pub=<id>`: 2316 filas = 2316 `(tenant_id, appointment_id)` distintos = 2316 `appointment_key` distintos (attended 1272, booked 657, cancelled 237, no_show 141, rescheduled 9); 0 FK huérfanas a profesional, clínica, servicio y fecha; 9 profesionales con una versión vigente cada uno `[0001-01-01, 9999-12-31)`; `dim_clinic` 4 y `dim_service` 19 (incluido el `-2`), `dim_date` 5846, `dim_appointment_status` 5; 9 vínculos de reprogramación; `medicitas_dw.fact_appointment` sigue con 0 filas visibles (se publica en la Etapa 7) |
| Pruebas de 6.6 | ✅ `docker compose run --rm analytics-tests pytest` → 319 passed (271 unitarias + 48 de integración, incluidas las de las Etapas 3–5) |
| Suite Vitest de la Etapa 1 | No aplica: la etapa no toca el OLTP ni el compose (solo `bootstrap/warehouse/warehouse-ddl.sh` del plano analítico) |

### Consecuencias para las etapas siguientes

- **Etapa 7:** validar (7.1) puede reutilizar `application/dimensions/validation.py` y `application/facts/validation.py` (`fact_violations` recibe las dimensiones que expondrá la publicación). El diario ya tiene, por entrada, `old_location`/`new_location` como rutas planas (sin `file:`); `old_location` NULL = partición nueva (`ADD PARTITION`). Las tablas no particionadas pasan de `pub=initial` a `pub=<id>` con `SET LOCATION`. Las tablas `meta.load_status`/`meta.pipeline_runs` siguen en `pub=initial`. Al publicar: `warehouse_apply` → `PUBLISHED` con `publication_id`; `gc` debe conservar `pub=initial` mientras alguna publicación no terminada lo tenga como `old_location`.
- **Etapa 8:** `spark_build_dimensions` y `spark_build_facts` se llaman con el mismo `--run-id`/`--dag-run-id`. `build_dimensions` registra el `publication_id` en el diario y en su última línea de log; `build_facts` toma la única publicación abierta si no se le pasa `--publication-id`. Ambos son reejecutables mientras la publicación esté `PLANNED`/`STAGED`; con una `VALIDATED` o posterior abierta terminan con código 1 hasta que `recover` la cierre. Sin lotes `STAGED`, ambos terminan con 0 sin hacer nada.

## Etapa 7 — Publicación, compuerta y recuperación

La publicación que la Etapa 6 dejó en `STAGED` se valida completa, se hace visible con swaps atómicos del metastore registrados en el diario y con la compuerta cerrada, y se recupera de forma determinista si algo se interrumpe. Las consultas analíticas nunca ven una publicación a medias: mientras la compuerta está `LOCKED`, todas las vistas fallan con *"Capa analítica en publicación o recuperación; intente más tarde"*.

### Código (pasos 7.1–7.8)

| Capa | Módulo | Responsabilidad |
|---|---|---|
| `sql/ddl/` | `30_views.sql` | `v_appointment_analytics` (hecho + etiquetas de C8, con `tenant_id`), `v_load_status` y `v_pipeline_operations`, todas protegidas por la compuerta |
| `application/publication/` | `validate_publication.py`, `checks.py`, `meta.py` | Paso 7.1: construye `meta.load_status` y `meta.pipeline_runs` en `meta/<tabla>/pub=<id>/` (con sus entradas `PENDING`) y valida la publicación tal como quedará expuesta → `VALIDATED` o `FAILED` |
| | `gate.py` | Compuerta: `lock()`/`unlock()` = un `SET LOCATION` atómico a `meta/gate/locked|open` + `REFRESH TABLE`; el estado se lee de la ubicación en el catálogo |
| | `protocol.py` | Roll-forward y roll-back de una publicación a partir del diario; puntos de falla `publish.after_k_swaps` y `publish.before_unlock` |
| | `publish.py`, `recover.py`, `gc.py` | Casos de uso `PublishPublication`, `RecoverPublications` y `CollectPublications` (K = 3) |
| `infrastructure/catalog/` | `metastore.py`, `sql.py` | Fachada del metastore (paso 7.2): ubicaciones, `set_table_location`, `add_partition`, `set_partition_location`, `drop_partition`, `refresh`; todas idempotentes. Recibe un `SqlRunner`: `spark.sql` en los jobs de Spark o el Thrift Server (PyHive) en los de publicación |
| `infrastructure/control/` | `publications.py`, `metrics.py` | Transiciones del diario (`advance`, `mark_entry`, `complete` = diario `COMPLETED` + `warehouse_apply = PUBLISHED` en una transacción), ubicaciones referenciadas por publicaciones abiertas, resumen de corridas para `pipeline_runs` |
| `jobs/` | `validate_publication.py` (Spark), `publish.py`, `recover.py`, `gc_publications.py` (sin Spark), `publication_wiring.py` | Entrypoints; los tres últimos abren una única sesión del Thrift Server |

```
spark-submit … <site-packages>/medicitas_analytics/jobs/validate_publication.py [--env …] [--publication-id <pub-…>]
python -m medicitas_analytics.jobs.publish [--env …] [--publication-id <pub-…>] [--fault-point publish.after_k_swaps[:K]|publish.before_unlock]
python -m medicitas_analytics.jobs.recover [--env …]
python -m medicitas_analytics.jobs.gc_publications [--env …] [--keep 3] [--dry-run]
```

### Protocolo

1. **Validar** (`STAGED` → `VALIDATED`/`FAILED`). Antes de validar se escriben las tablas meta, así cualquier roll-forward posterior tiene todos sus directorios completos. Controles: dimensiones (6.3) tal como quedarán expuestas; filas del hecho preparadas (obligatorios, FK, estado); hecho nuevo completo con `(tenant_id, appointment_id)` único, ninguna cita publicada desaparece, `applied_version` no decrece; por partición afectada `nuevo = previo − salientes + entrantes`, y cada entrante viene de los lotes o de otra partición; compuerta con exactamente una fila; `load_status` con una fila por clínica. Si algo falla, la publicación queda `FAILED` sin haber tocado nada visible y los lotes siguen `STAGED`.
2. **Publicar** (`VALIDATED` → `LOCKED` → `SWAPPING` → `COMPLETED`). Cierra la compuerta, aplica cada entrada `PENDING` (tabla: `SET LOCATION`; partición existente: `PARTITION … SET LOCATION`; partición nueva: `ADD PARTITION`) y la marca `SWAPPED` justo después; luego `REFRESH TABLE`, completa el diario y los lotes en una sola transacción y abre la compuerta. Repetirla sobre una publicación `COMPLETED` no hace nada.
3. **Recuperar** (primera tarea de cada corrida). Una publicación `VALIDATED`/`LOCKED`/`SWAPPING` se termina (roll-forward de las entradas `PENDING`); una `PLANNED`/`STAGED` se deshace: cada `SWAPPED` vuelve a su `old_location` o se borra la partición que se agregó, y todo queda `ROLLED_BACK`. Después hace `REFRESH` de todas las tablas y abre la compuerta si quedó cerrada (por ejemplo, una caída entre `COMPLETED` y la apertura). Es idempotente.
4. **GC** (D05.4). Por tabla y por partición conserva lo que el metastore referencia, lo que una publicación sin terminar puede necesitar (sus ubicaciones viejas y nuevas, o su id si aún está construyendo) y las últimas K = 3 publicaciones `COMPLETED`; borra el resto: publicaciones revertidas o fallidas y huérfanos de construcciones interrumpidas. `pub=initial` nunca se borra.

### Decisiones de los desarrolladores tomadas en la Etapa 7 (2026-12-06)

1. **Vistas C8 con doble chequeo de la compuerta.** Con la forma literal de C8 (`CROSS JOIN publication_gate g WHERE CASE … raise_error … END`), Spark elimina el join cuando alguna tabla está vacía y la vista devolvía 0 filas con la compuerta cerrada (verificado en el Thrift Server). Se conserva esa condición y se agrega `AND (SELECT CASE … raise_error … END FROM publication_gate)`, que se evalúa siempre.

### Detalles de implementación (sin cambio de arquitectura)

- **Publicación por el Thrift Server.** `publish`, `recover` y `gc` no arrancan Spark: ejecutan los `ALTER TABLE` y `REFRESH TABLE` en la sesión única del Thrift Server (la misma por la que consulta Superset), así su caché queda invalidada en el acto. `validate_publication` sí es Spark, porque lee datos.
- **Límite declarado de la compuerta.** Si el hecho todavía no tiene ninguna partición registrada, Spark sabe al planificar que está vacío y descarta la consulta entera, incluida la subconsulta. Mientras tanto `v_appointment_analytics` devuelve 0 filas en vez del error. Solo pasa antes de que la primera publicación registre su primera partición, y esas 0 filas son exactamente el estado anterior (nada publicado): nunca un resultado parcial. `v_load_status` y `v_pipeline_operations` sí fallan con la compuerta cerrada aunque estén vacías.
- **`meta.load_status`**: una fila por clínica real (sin inferidas ni `-2`); `completed_at_utc` es el instante en que la publicación quedó validada (su contenido ya es final). **`meta.pipeline_runs`**: historial anterior + una fila por corrida que construyó la publicación, con `tenant_id` NULL (corrida completa) y `rows_applied = insertadas + actualizadas`. Su estado es `COMPLETED`, porque solo se vuelve visible si la publicación se completa.
- **PyHive y DDL.** Spark responde a un `ALTER` con un esquema vacío que PyHive no puede leer, así que el ejecutor solo lee filas en `SELECT`/`SHOW`/`DESCRIBE`/`WITH`. La primera prueba en `main` falló justo ahí, con la compuerta ya cerrada y el diario en `VALIDATED`; tras el arreglo, `publish` terminó la publicación desde ese estado (roll-forward real).
- `CatalogPublishedWarehouse` y el almacén de publicaciones ahora enrutan las tablas meta a `medicitas_meta[_env]` y `meta/<tabla>/pub=<id>/`; `AnalyticsConfig.thrift` sale de `AIRFLOW_CONN_SPARK_THRIFT`.

### Pruebas (paso 7.9)

| Archivo | Marcadores | Qué prueba |
|---|---|---|
| `tests/unit/test_publication_protocol.py` | `e2("E2-8")`, `ca("CA4")` | Con dobles del metastore y del diario: la compuerta se cierra antes del primer swap y se abre después de `COMPLETED`; partición existente movida y nueva agregada; publicar dos veces no hace nada; no se publica sin `VALIDATED`; falla tras k swaps → compuerta cerrada, `SWAPPING`, y `recover` aplica solo las `PENDING`; falla antes de abrir → `recover` completa; roll-back exacto (ubicación vieja restaurada, partición nueva borrada); `STAGED` abandonada se revierte sin swaps; compuerta cerrada sin publicación pendiente se abre; ubicación desconocida de la compuerta se rechaza |
| `tests/unit/test_publication_gc.py` | `e2("E2-8")` | Conserva lo referenciado, lo de publicaciones sin terminar y las últimas K completadas; borra revertidas, antiguas y huérfanas; con K = 1 nunca borra lo referenciado; `--dry-run` |
| `tests/unit/test_publication_checks.py` | `e2("E2-8")`, `e2("E2-9")`, `ca("CA4")` | Publicación correcta con balance por partición (cambio de mes y cita nueva); cita perdida, duplicado, versión que retrocede, fila entrante sin origen y compuerta con 0/2/desconocida filas son detectados; `load_status` sin inferidas; `pipeline_runs` conserva historial y reemplaza la publicación |
| `tests/unit/test_warehouse_model.py` | `e2("E2-9")` (nueva prueba) | `30_views.sql` aplicado en un catálogo en memoria: columnas de C8, `tenant_id` en las tres vistas y doble chequeo de la compuerta |
| `tests/integration/test_publication.py` | `e2("E2-8")`, `e2("E2-9")`, `ca("CA1")`, `ca("CA4")` | Espacio `test`, jobs reales: (1) lote inicial publicado, consultado desde una sesión nueva, `load_status`/`pipeline_runs`; `publish` y `recover` repetidos sin efecto; `gc --keep 1` no borra nada referenciado. (2) Cancelación real + incremental con falla `publish.after_k_swaps:3` → las tres vistas fallan con el mensaje de la compuerta y el diario queda en `SWAPPING`; `recover` → `COMPLETED`, ninguna cita desaparece, solo cambia la cancelada. (3) Falla `publish.before_unlock` → vistas bloqueadas hasta `recover`. (4) Publicación `STAGED` interrumpida antes de validar → `ROLLED_BACK`, ubicaciones del catálogo idénticas, mismas filas, lote sigue `STAGED` |

### Verificación (criterios de aceptación de la Etapa 7, 2026-12-06)

| Criterio | Resultado |
|---|---|
| El lote inicial queda publicado y `count(*)` de `v_appointment_analytics` desde una sesión nueva coincide con los hechos en alcance del OLTP | ✅ `warehouse-ddl` creó las vistas en los 3 espacios. En `main`, `validate_publication` → `VALIDATED` (particiones 2026-10/11/12: 402/1140/774, todas entrantes) y `publish` → 10 swaps, publicación `pub-20261206T082833Z-dda7214a` `COMPLETED`, lote `PUBLISHED`, compuerta `OPEN`. `SELECT count(*) FROM medicitas_dw.v_appointment_analytics` = **2316** = `count(*)` de `scheduling.appointments` con estado en alcance (2316). `v_load_status`: 3 clínicas; `v_pipeline_operations`: 1 corrida. Un segundo `publish` y un `recover` no cambian nada |
| CA1: tras reiniciar `hive-metastore` y `spark-thrift-server`, una sesión nueva consulta las tablas | ✅ `docker compose restart hive-metastore spark-thrift-server` → ambos `healthy`; desde una sesión nueva de beeline: `v_appointment_analytics` 2316, `fact_appointment` 2316, `v_load_status` 3, compuerta `OPEN` |
| Pruebas de 7.9 | ✅ `docker compose run --rm analytics-tests pytest` → 359 passed (unitarias + integración de las Etapas 2–7) |
| Suite Vitest de la Etapa 1 | No aplica: la etapa no toca el OLTP ni el compose (las pruebas CA4 cancelan citas futuras reales de la semilla, como en la Etapa 4) |

### Consecuencias para las etapas siguientes

- **Etapa 8:** el DAG llama a `recover` primero; luego `spark_validate_publication` (Spark) y `spark_publish` → `python -m medicitas_analytics.jobs.publish`, que ya cierra la compuerta, hace los swaps, el `REFRESH` y abre la compuerta (las tareas `lock_gate`/`refresh_thrift_metadata`/`unlock_gate` del diseño del DAG pueden quedar como pasos de `publish` o envolver los mismos casos de uso). `gc_publications` al final. Código 1 de `validate_publication` es un fallo de datos (publicación `FAILED`, no reintentable); código 1 de `publish` deja la compuerta cerrada hasta que corra `recover`. El parámetro `fault_point` del DAG se pasa a `publish --fault-point`.
- **Etapa 9:** Superset debe leer solo `v_appointment_analytics`, `v_load_status` (RLS por `tenant_id`) y `v_pipeline_operations` (administradores). Mientras la compuerta esté cerrada las consultas fallan con el mensaje de la compuerta y Superset no cachea el error.

## Etapa 8 — DAG completo de Airflow

`dags/medicitas_olap_pipeline.py` orquesta todo el pipeline: un DAG parametrizado (D06.2), horario, pausado al crearse y sin catch-up (D06.7). Tiene una tarea por fase, el estado vive en la base de control y por XCom solo viajan identificadores (D06.3). La concurrencia se controla con `max_active_runs=1` más el lease (D06.4); los reintentos usan backoff exponencial sobre tareas idempotentes (D06.5), y cada corrida deja su `run_metrics` y logs estructurados (D06.6).

```
recover_pending_publication → acquire_pipeline_lease (setup) → choose_input (rama por mode)
  ├─ incremental | initial : extract_batch → validate_raw_batch (batch_id por XCom)
  ├─ fixture               : register_fixture_batches → validate_fixture_batches
  └─ reprocess             : select_reprocess_scope
→ spark_stage_batch → spark_build_dimensions → spark_build_facts → spark_validate_publication
→ lock_gate → spark_publish → refresh_thrift_metadata → unlock_gate
→ invalidate_superset_cache → gc_publications
→ record_run_metrics (teardown) → release_pipeline_lease (teardown)
```

### Parámetros (JSON Schema, validados por la UI y la API; reglas cruzadas en `jobs/orchestration.py`)

| Parámetro | Valores | Regla |
|---|---|---|
| `mode` | `incremental` (por defecto), `initial`, `reprocess`, `fixture` | — |
| `env` | `main` (por defecto), `test`, `perf` | Espacio de C1 |
| `period_from` / `period_to` | `YYYY-MM` | `reprocess`: ambos, en orden |
| `batch_ids` | lista | `reprocess`: alternativa al periodo (lotes ya aplicados) |
| `fixture_path` | carpeta | `fixture`: obligatorio y solo en `test`/`perf` |
| `fault_point` | puntos de C12 (`punto[:N]`) | Solo en `test`/`perf`; llega a sus jobs **solo en el primer intento** |

```
airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"incremental"}'
airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"reprocess","period_from":"2026-10","period_to":"2026-11"}'
POST /api/v2/dags/medicitas_olap_pipeline/dagRuns   {"dag_run_id": "...", "logical_date": null, "conf": {...}}
```

### Código (pasos 8.1–8.6)

| Capa | Módulo | Responsabilidad |
|---|---|---|
| `dags/` | `medicitas_olap_pipeline.py` | El DAG. `PipelineJobOperator` es un `BashOperator` que ejecuta un job en su propio proceso (`spark-submit` para los de Spark, `python -m` para el resto) y decide según el código de salida: 1 → `AirflowException`, que se reintenta; 2 o 3 → `AirflowFailException`, que falla sin reintentos. Las tareas de control (lease, rama, alcance del reproceso, registro final) son `@task`. Los valores que se interpolan en Bash pasan por el filtro `shell` (`shlex.quote`) |
| `jobs/` | `orchestration.py` | Reglas sin Airflow, probadas aparte: parámetros (`PIPELINE_PARAMS`, `PipelineParams.parse`), meses de un periodo, comando de cada job y clasificación del código de salida |
| | `common.py` | Código de salida 3 (`DataError`, no reintentable); `guard_lease`/`guard_recovery`: cada job que escribe verifica el lease de la corrida (`MEDICITAS_LEASE_OWNER`) |
| | `register_fixtures.py`, `invalidate_superset_cache.py`, `record_run_metrics.py` | Modo `fixture`, invalidación de caché (8.5) y estado final de la corrida |
| `domain/` | `errors.py` | `DataError`: base de los errores de datos o estado (validaciones, conciliación, publicación, lease) |
| `application/` | `register_fixture_batches.py` | Registro de lotes preparados con el protocolo normal (copia a `raw/` + `WRITING` → `COMPLETE`; luego `validate_raw`) |
| | `facts/planner.py` (`rebuild`), `facts/build_facts.py` (`RebuildScope`), `dimensions/build_dimensions.py` (`batch_ids`) | Reproceso (P1): reconstrucción completa de los meses del alcance desde todos los lotes de staging, con la versión máxima global de cada cita |
| | `publication/protocol.py`, `publication/publish.py` | El roll-forward en cuatro pasos (`lock`, `swap`, `refresh`, `unlock`), uno por tarea del DAG; `publish --step` |
| `infrastructure/` | `control/lease.py` | Lease: fila en `pipeline_lease` con expiración, tomada bajo `pg_try_advisory_xact_lock`; verificación con renovación, liberación solo por su dueño, toma de un lease vencido |
| | `superset/cache.py` | `PUT /api/v1/dataset/{id}` sobre los datasets expuestos (decisión de la Etapa 0) |

### Comportamiento

- **Errores de datos o estado** (lote inválido, staging que no concilia, publicación que no valida o en estado incorrecto, lease ajeno, fixture mal formado): el job sale con 3 y la tarea falla en su primer intento. **Fallas transitorias** (conexión, proceso terminado, falla inyectada): salen con 1 y se reintentan 2 veces con backoff exponencial desde 30 s.
- **Lease.** `acquire_pipeline_lease` lo toma como `setup`, reintentándolo hasta 3 veces si está ocupado. Todo job que escribe lo verifica y lo renueva, y `release_pipeline_lease` lo libera como `teardown`. `recover_pending_publication` corre antes del lease (D06.2): solo se niega si otra corrida viva lo tiene, porque recuperar una publicación en curso la corrompería. Un lease vencido (una corrida que murió) lo toma la siguiente, cuya primera tarea recupera.
- **`record_run_metrics`** y **`release_pipeline_lease`** son *teardowns*: corren aunque algo haya fallado y no ocultan la falla (el estado de la corrida lo deciden las tareas de trabajo). `record_run_metrics` lee los estados de las tareas (`get_task_states` del Task SDK) y deja `SUCCESS` o `FAILED` con `finished_at`.
- **Reproceso** (`mode=reprocess`, P1). No extrae. `spark_build_dimensions --batch-ids=all` usa todos los lotes aplicados y `spark_build_facts --rebuild-months=…` (o `--rebuild-batches=…`) reconstruye esos meses completos, más los meses donde estén publicadas hoy esas citas, con el mismo diario, validación y compuerta. Los lotes ya `PUBLISHED` conservan su primera publicación.
- **Fixture.** `register_fixture_batches` espera `<fixture_path>/<batch_id>/<fuente>/` con `part-*.jsonl.gz` y el manifiesto C3 en cada fuente (la misma forma que `raw/_incoming`), con id `fixture-<UTC>-<n>`, `snapshot` y `xmin_to`. Se rechaza en `main`.
- **Caché de Superset.** Solo en `main`. Antes de la Etapa 9 no existen la cuenta del pipeline ni los datasets: la tarea registra `account_not_provisioned` o `no_datasets` y termina con éxito.
- Sin lotes nuevos que publicar, `build_dimensions` no abre publicación y las tareas siguientes no hacen nada.

### Detalles de implementación (sin cambio de arquitectura)

- **Tareas que corren jobs.** Las de publicación (`lock_gate`…`unlock_gate`), `recover` y `gc` usan el mismo `PipelineJobOperator` que las de Spark (`python -m` en lugar de `spark-submit`). Así todas comparten la regla del código de salida y los logs JSON del job. Las tareas `@task` quedan para lo que no es un job (lease, rama, alcance, registro final).
- **`fault_point` solo en el primer intento** (`ti.try_number == 1` en la plantilla). Con eso, una falla inyectada demuestra un reintento exitoso, en lugar de repetirse en cada intento.
- `ExtractionError`, `StagingError`, `ValidationError` (crudo), `DimensionValidationError`, `FactBuildError`, `FactValidationError`, `PublicationValidationError`, `PublicationStateError`, `ControlStateError`, `LeaseError` y `FixtureError` heredan de `DataError`.
- `docker-compose.yml`: el servicio de pruebas `analytics-tests` recibe `AIRFLOW_API_URL` y las credenciales de admin de Airflow, para disparar y seguir corridas por la API REST (paso 8.7). Ningún otro servicio cambia.

### Pruebas (paso 8.7)

| Archivo | Marcadores | Qué prueba |
|---|---|---|
| `tests/unit/test_orchestration.py` | `e2("E2-6")` | Parámetros por defecto e inconsistentes (modo, espacio, falla en `main`, fixture sin ruta, alcance del reproceso, periodo invertido); meses de un periodo; falla solo para sus jobs; código de salida → reintento o falla; comandos con literales entre comillas y plantillas intactas; el DAG parseado por Airflow: cron horario, sin catch-up, pausado al crear, `max_active_runs=1`, reintentos con backoff, orden de fases, rama por modo, setup/teardowns, lease y falla solo en el primer intento |
| `tests/unit/test_publication_protocol.py` (nueva prueba) | `e2("E2-8")`, `ca("CA4")` | Los cuatro pasos del DAG publican igual que una corrida de `publish`; `swap` con la compuerta abierta y `unlock` con entradas pendientes se rechazan |
| `tests/unit/test_fact_planner.py` (nuevas pruebas) | `e2("E2-6")`, `e2("E2-8")` | Reproceso de un periodo (solo ese mes, con la última versión global; el contenido coincide con lo publicado salvo `published_at_utc`) y por lotes (los meses de sus citas) |
| `tests/unit/test_superset_cache.py` | `e2("E2-9")` | `PUT` solo sobre los datasets expuestos del esquema `main`; sin cuenta o sin datasets termina sin hacer nada; un 5xx se propaga para reintentar |
| `tests/integration/test_pipeline_dag.py` | `e2("E2-6")`, `e2("E2-4")`, `ca("CA2")`, `ca("CA3")`, `ca("CA4")` | Lease (exclusión, verificación, liberación, toma tras vencer, recuperación bloqueada por un lease ajeno); un job sin el lease de su corrida sale con 3; registro de fixtures (copia + `COMPLETE`, `validate_raw` → `VALIDATED`, idempotente, rechazo en `main`). **Corridas reales por la API REST en el espacio `test`:** (1) entrada inválida → `register_fixture_batches` falla en el primer intento, las dependientes `upstream_failed`, la corrida `failed`, los teardowns registran `FAILED` y liberan el lease; (2) disparo manual con parámetros (`initial`) y `fault_point=stage.after_write` → el staging falla una vez y el reintento lo completa, corrida `success`, `run_metrics` completo, la vista coincide con las válidas; (3) dos disparos simultáneos → el segundo espera y empieza cuando termina el primero, ambos `success`; después un reproceso de todos los meses publicados → publicación `reprocess` `COMPLETED`, mismas citas visibles |

### Verificación (criterios de aceptación de la Etapa 8, 2026-12-06)

| Criterio | Resultado |
|---|---|
| `airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"incremental"}'` termina en `success` tras crear/cancelar una cita vía API gateway, y el cambio aparece en `v_appointment_analytics` | ✅ Token de Keycloak de la recepcionista de la clínica 1 (cliente `medicitas-cli`). `POST /api/v1/appointments/af064701-…/cancel` por el gateway → **200**; en la vista estaba `booked`, versión 1. `airflow dags trigger … --run-id acceptance_etapa8 --conf '{"mode":"incremental"}'` → `success`; en `v_appointment_analytics` la cita queda `cancelled`, `applied_version` 2, `is_cancelled` 1, `cancelled_date_key` 20261206; `v_load_status` muestra la nueva publicación; `run_metrics`: `SUCCESS`, 2 leídas = 2 válidas = 2 actualizadas, 1 partición |
| Pruebas de 8.7 | ✅ `docker compose run --rm analytics-tests pytest` → 402 passed (Etapas 2–8, con las corridas reales del DAG) |
| Historial de ejecuciones visible en la UI | ✅ Corridas `manual__…`, `scheduled__…`, `acceptance_etapa8` y las `it_*` de las pruebas, con estado, duración e intentos por tarea en la UI y la API (`GET /api/v2/dags/medicitas_olap_pipeline/dagRuns`) |
| Suite Vitest de la Etapa 1 (la etapa toca `docker-compose.yml`, solo el entorno de `analytics-tests`) | ✅ Unitarias 93/93 e integración 98/98, en `node:24` con red de host sobre una copia y un *shim* de `docker compose`/`inspect` que actúa sobre los contenedores existentes sin recrearlos. Los desarrolladores lo repiten con `npm test` en su host (§0.8) |

El DAG queda **pausado**, como se crea (D06.7). Despausarlo activa las corridas horarias sobre `main`.

### Consecuencias para las etapas siguientes

- **Etapa 9:** al provisionar la cuenta `SUPERSET_PIPELINE_USERNAME` con `can_write on Dataset`, `invalidate_superset_cache` pasa sola de `account_not_provisioned` a `invalidated`. Conviene que un 401 deje de considerarse "aún sin cuenta" una vez provisionada (hoy se registra como advertencia).
- **Etapa 10:** el conjunto de control se carga con `mode=fixture` y `env=test`; cada lote va en `<fixture_path>/fixture-<UTC>-<n>/<fuente>/` con partes y manifiesto C3 (`snapshot`, `xmin_to`).
- **Etapa 11:** el conjunto de rendimiento puede registrarse igual (modo `perf` de los ids si el generador escribe en `raw/` directamente, o como fixtures en `env=perf`).

## Etapa 9 — Indicadores, dashboard, roles, RLS y caché

Los cuatro indicadores de la sección 6.8 quedan como consultas Spark SQL versionadas y como métricas de Superset, con una sola definición: cocientes de sumas con `NULLIF`, así un denominador nulo se muestra como "Sin datos". El dashboard **Indicadores de citas** se provisiona solo en cada arranque, con cuentas de clínica restringidas por RLS. El dashboard **Operación del pipeline** (P2) queda reservado a los administradores.

### Código y configuración (pasos 9.1–9.4)

| Parte | Archivo | Responsabilidad |
|---|---|---|
| Indicadores (9.1) | `sql/indicators/{a_citas_por_estado,b_tasa_ausentismo,c_tasa_cancelacion,d_anticipacion_promedio}.sql` | Fórmulas exactas de la sección 6.8 sobre `v_appointment_analytics`, con los marcadores `:warehouse`, `:tenant_id`, `:period_from`, `:period_to` y `:breakdown` |
| | `domain/indicators.py`, `jobs/run_indicator.py` | Validación estricta antes de ejecutar nada: UUID en minúsculas, fechas reales `YYYY-MM-DD` en orden y desglose de una lista blanca (`none`, `professional`, `service`), que se traduce a una columna fija. Los valores se insertan entre comillas y la base del warehouse sale del espacio de ejecución, nunca del usuario. Se ejecuta en el Thrift Server y devuelve una línea JSON por fila |
| Bundle (9.2) | `superset/bundle/medicitas/` | YAML de exportación de Superset versionado: 3 datasets (`v_appointment_analytics` con las métricas a–d y etiquetas en español; `v_load_status`; `v_pipeline_operations`), 8 gráficos y 2 dashboards. La URI de la conexión es `${SUPERSET_WAREHOUSE_URI}` y se inyecta al importar |
| | `superset/bundle/build_bundle.py` | Herramienta de desarrollo (no corre en `up`): crea o actualiza los objetos por la API REST como administrador y exporta el YAML. Úsenla solo para cambiar los dashboards |
| Provisión (9.3) | `superset/provision/provision.py` (fases `base` y `access`), `superset/provision/clinics.json` | Las 3 clínicas de la semilla. Rol `clinic_viewer`, roles `clinic_<slug>` con su regla RLS, cuentas `admin.<slug>` y la cuenta del pipeline. Los permisos de cada rol se fijan **exactamente** en cada arranque, así cualquier permiso agregado a mano desaparece |
| Inicialización (9.4) | `bootstrap/superset/superset-init.sh` | `db upgrade` → `init` → `provision --phase base` → zip del bundle con la URI inyectada → `superset import-dashboards` → `provision --phase access`. Idempotente: la importación sobrescribe por UUID |
| Evidencia (9.4) | `docs/analytics/evidence/superset-export/`, `docs/analytics/evidence/superset-security.json` | Exportación de los dashboards tal como quedaron provisionados (vía `GET /api/v1/dashboard/export/`) y volcado de roles, permisos, reglas RLS y cuentas |

```
python -m medicitas_analytics.jobs.run_indicator --indicator b --tenant-id 10000000-0000-4000-8000-000000000001 \
  --period-from 2026-10-01 --period-to 2026-12-31 --breakdown professional [--env main|test|perf]
```

### Dashboard "Indicadores de citas" (D08.3, P3)

- Tarjeta **Última carga completada** (`v_load_status`: clínica, instante y publicación) y una nota: no es tiempo real; "Sin datos" significa sin denominador; el periodo es la fecha de atención programada en hora local; la especialidad del profesional es la que tenía al reservarse.
- **a.** Citas por estado y mes de atención (barras apiladas; "Reprogramada" es un estado propio). **b.** Tasa de ausentismo y **c.** tasa de cancelación (%). **d.** Anticipación promedio (horas).
- **Desglose por profesional** y **por servicio** (tablas con los cuatro indicadores).
- Filtros nativos: **Clínica** (P3; para una cuenta de clínica sus valores ya están restringidos por la RLS), **Periodo de atención programada**, **Profesional**, **Servicio**, **Especialidad**.

### Cuentas y permisos (D09.2, D09.3)

| Cuenta | Roles | Puede | No puede |
|---|---|---|---|
| `SUPERSET_ADMIN_USERNAME` | `Admin` | Todo, sin RLS: todas las clínicas | — |
| `admin.<slug>` (3) | `clinic_viewer` + `clinic_<slug>` | Ver "Indicadores de citas" y sus gráficos (API de datos de gráficos), filtros nativos, solo los datasets `v_appointment_analytics` y `v_load_status`, siempre con `tenant_id = '<su clínica>'` | SQL Lab, editar datasets, gráficos o dashboards, exportar CSV o el dashboard, explore, `v_pipeline_operations`, el dashboard de operación, las tablas base, listar datasets |
| `SUPERSET_PIPELINE_USERNAME` | `pipeline_cache_invalidation` | `can_read`/`can_write on Dataset`, el token CSRF y acceso a los 3 datasets expuestos, de los que es co-dueña: los actualiza para invalidar la caché | Todo lo demás |

Permisos exactos de `clinic_viewer`: `can_read on Dashboard`, `can_read on Chart`, `can_dashboard on Superset`, `can_read`/`can_write on DashboardFilterStateRestApi` (estado de los filtros de la página), `can_time_range on Api`, `can_log on Superset`, `can_get on MenuApi`, `menu_access on Dashboards` y `datasource_access` sobre los dos datasets. La regla RLS de cada clínica es *Regular* y cubre los **tres** datasets expuestos.

### Detalles de implementación (sin cambio de arquitectura)

- **Cuentas `admin.<slug>`** (§4.4). El comentario de `.env.example` que decía `clinica_<slug>` se corrigió: era el pendiente señalado en la Etapa 2.
- **La cuenta del pipeline** queda con `can_read`/`can_write on Dataset` (decisión de la Etapa 0, en lugar de `can_invalidate on CacheRestApi`) y además:
  - `can_read on SecurityRestApi` para pedir el token CSRF del `PUT`; con la API de seguridad de FAB apagada, solo expone ese endpoint;
  - co-propiedad de los datasets expuestos, porque Superset solo deja actualizar un dataset a sus dueños.
- **Invalidación (corrección encontrada en esta etapa).** Un `PUT` con la misma descripción no actualizaba la fila, así que `changed_on` y la caché seguían igual. Pasaba al invalidar dos veces con la misma publicación. La descripción ahora incluye el instante de la invalidación.
- **Cuenta del pipeline rechazada.** Como `superset-init` crea la cuenta en cada arranque, un login rechazado del pipeline es un error que se reintenta, y ya no un "todavía sin cuenta" (`account_not_provisioned` se eliminó).
- **Layout del dashboard.** Los gráficos del layout llevan `uuid` y `sliceName`. Sin ellos, la exportación los trataba como huérfanos y la importación dejaba tarjetas sin título y una fila duplicada al final, problema detectado al revisar el dashboard en el navegador.
- **Gráficos sin `query_context`.** Los gráficos se crearon por la API sin `query_context`: el dashboard consulta con `POST /api/v1/chart/data` y no lo necesita, pero `GET /api/v1/chart/{id}/data` responde "save the chart again". Las pruebas consultan por `POST /api/v1/chart/data`, que es además el camino que un usuario podría manipular.
- **`docker-compose.yml`:**
  - `superset-init` monta `analytics-plane/superset` completo (provisión y bundle) y recibe `SUPERSET_CLINIC_USER_PASSWORD` y las credenciales del pipeline;
  - `analytics-tests` recibe `SUPERSET_URL` y las credenciales de admin y de clínica, solo para las pruebas.

### Pruebas (paso 9.5)

| Archivo | Marcadores | Qué prueba |
|---|---|---|
| `tests/unit/test_indicators_and_dashboards.py` | `e2("E2-9")`, `e2("E2-10")` | Cada consulta se renderiza sin marcadores, con valores validados y la base del espacio; fórmulas de la sección 6.8 (`NULLIF`, exclusión de reprogramadas). Se rechazan antes de consultar: UUID inyectado, fecha con SQL, fecha imposible, periodo invertido, desglose fuera de la lista. Bundle: métricas a–d como cocientes de sumas, conexión `${SUPERSET_WAREHOUSE_URI}` con `allow_dml`/`expose_in_sqllab` en falso, tarjetas, nota y los 5 filtros nativos, gráficos con `uuid`, dashboard de operación solo sobre `v_pipeline_operations`. Provisión: `clinic_viewer` sin SQL Lab, edición, exportación ni explore; permisos del pipeline; clínicas de la semilla; los permisos de un rol se fijan exactamente en cada corrida |
| `tests/unit/test_superset_cache.py` | `e2("E2-9")` | `PUT` solo a los datasets expuestos de `main`, con publicación e instante en la descripción; sin datasets no hace nada; una cuenta rechazada o un 5xx se propagan para reintentar |
| `tests/integration/test_superset_security.py` | `e2("E2-9")`, `e2("E2-10")`, `ca("CA6")`, `ca("CA7")` | Con sesiones como las de un navegador (formulario de login + token CSRF de la página): (1) cada dataset expuesto tiene una regla RLS *Regular* para cada rol de clínica; (2) cada cuenta de clínica solo recibe su clínica en los datasets de su dashboard, aun filtrando por el `tenant_id` de otra o con un `WHERE … OR 1 = 1`; (3) la misma consulta con dos cuentas da resultados distintos y correctos, y la repetida sale de la caché; (4) SQL Lab, editar dataset o gráfico, exportar CSV, el dataset del pipeline y la lista de datasets → 403, el dashboard de operación → 404; (5) con la compuerta de `main` cerrada, la consulta falla con el mensaje de la compuerta (dos veces: el error no se cachea) y al abrirla responde fresca; (6) las métricas del dashboard coinciden con `sql/indicators` (`run_indicator`); (7) la invalidación del pipeline hace recalcular un gráfico cacheado; (8, lenta) tras una corrida incremental real del DAG sobre `main`, la tarjeta de última carga muestra la publicación nueva sin venir de la caché |

### Verificación (criterios de aceptación de la Etapa 9, 2026-12-06)

| Criterio | Resultado |
|---|---|
| Desde cero y con una carga inicial, el dashboard muestra los cuatro indicadores y la última carga al administrador, y a una cuenta de clínica solo su clínica | ✅ **Datos:** la pila se levantó desde volúmenes vacíos al inicio de la Etapa 6 y la carga inicial de `main` está publicada (Etapas 6–8). **Superset desde cero:** `superset-init` contra una base de metadatos vacía y temporal (`SUPERSET_DB_NAME=superset_scratch`, borrada después) importó 2 dashboards, 8 gráficos y 3 datasets y creó 3 reglas RLS, con roles, permisos y cuentas iguales a los de la instancia en uso (salvo ids internos). **En el navegador:** como `admin_evaluador`, última carga de las 3 clínicas, b = 10,0 %, c = 10,5 %, d = 105,1 h, citas por estado y mes y desgloses; como `admin.clinica-del-istmo`, solo Clínica del Istmo (1 clínica y 3 profesionales en los filtros; b = 10,0 %, c = 10,4 %, d = 105,0 h) y solo el menú de dashboards |
| CA1: tras reiniciar `superset`, dashboards, roles y RLS persisten | ✅ `docker compose restart superset` → `healthy`; el volcado de roles, permisos, RLS y cuentas es idéntico antes y después (`docs/analytics/evidence/superset-security.json`), y las pruebas de seguridad pasan después del reinicio |
| Pruebas de 9.5 | ✅ `docker compose run --rm analytics-tests pytest` → 433 passed (Etapas 2–9). Las de seguridad se corrieron dos veces seguidas sin fallos |
| Suite Vitest de la Etapa 1 (la etapa toca `docker-compose.yml`) | ✅ Unitarias 93/93 e integración 98/98 (`node:24`, red de host, shim de `docker compose`) |

### Consecuencias para las etapas siguientes

- **Etapa 10:** los valores esperados del conjunto de control pueden compararse con `run_indicator` (por clínica, periodo y desglose) y con `POST /api/v1/chart/data` usando las métricas del dataset. Superset solo lee `main`, así que el conjunto de control (espacio `test`) se verifica con `run_indicator --env test`. Las pruebas de CA7 ya existen en `test_superset_security.py`.
- **Etapa 12:** documentar las cuentas de clínica (`admin.<slug>` / `SUPERSET_CLINIC_USER_PASSWORD`), el procedimiento de `build_bundle.py` para cambiar dashboards y la evidencia de `docs/analytics/evidence/`.

## Etapa 10 — Conjuntos de datos y pruebas CA1–CA8 + SCD2

El conjunto de control (3 clínicas, 3 lotes) está escrito a mano y sus valores esperados se derivaron fila por fila sin usar el ETL. Las pruebas de aceptación recorren la pila como un operador: corridas del DAG por la API REST de Airflow, consultas por el Thrift Server y operaciones por el API gateway. La matriz requisito–prueba–evidencia (`docs/analytics/testing.md`) se genera desde los reportes JUnit.

### Código (pasos 10.1–10.5)

| Parte | Archivo | Responsabilidad |
|---|---|---|
| Control (10.1) | `tests/fixtures/control/source/<batch_id>/<fuente>.jsonl` | Registros escritos a mano, legibles y revisables línea por línea: 3 clínicas (`America/Costa_Rica` ×2, `America/Panama`), 2 especialidades, 2 profesionales y 2 servicios por clínica, 24 citas de septiembre a diciembre de 2026 (noviembre vacío), todos los estados (incluye `held` y `released`), una cadena de reprogramación, un duplicado exacto, una versión atrasada, un inválido por regla R01–R10, un cambio de especialidad con citas antes y después, y una clínica sin desenlaces (denominador nulo) |
| | `tests/fixtures/control/build_control_batches.py`, `tests/fixtures/control/batches/` | Empaqueta los registros sin cambiarlos en lotes crudos (`part-00000.jsonl.gz` con `mtime=0`, así los SHA-256 son reproducibles) con su manifiesto C3; `--check` falla si `batches/` no coincide con `source/` |
| Esperado (10.2) | `tests/expected/control-walkthrough.md`, `tests/expected/indicators.yaml` | Derivación manual de cada valor: destino de cada registro por lote, estado final de cada hecho, cuarentena por motivo, a–d por clínica, mes y desglose, periodo vacío, versiones SCD2 y asociaciones. Revisión cruzada: Diego Bonilla Solano (I1) |
| Rendimiento (10.3) | `medicitas_analytics/generators/performance.py` | Generador PySpark con semilla: `--seed`, `--appointments` (500 000), `--clinics`, `--months`, `--batches`, `--start`. Cada valor es función pura de la semilla y del número de fila (`xxhash64`/`md5` en Spark SQL), sin pandas ni bucles por fila. Escribe lotes `perf-<UTC>-<n>` con manifiesto C3 en `lake/perf/generated/<instante>/`, listos para `{"mode": "fixture", "env": "perf", "fixture_path": …}` |
| Aceptación (10.4) | `tests/acceptance/` | `conftest.py` carga el control con 3 corridas del DAG (una por lote, en orden) y lo vuelve a cargar si otra prueba vació el espacio `test`; `control_reads.py` (lecturas por el Thrift Server); `gateway_support.py` (tokens de Keycloak, API gateway y la cita pasada, portado de `tests/acceptance/support/` de la Etapa 1); pruebas CA1, CA2, CA3, CA5, CA6 y SCD2 |
| Matriz (10.5) | `tests/conftest.py`, `medicitas_analytics/tools/traceability.py` | El hook guarda en el JUnit de cada prueba sus marcadores C13 y su docstring (`junit_family = xunit1`); la herramienta (solo biblioteca estándar, corre en el host) genera `docs/analytics/testing.md` y falla si una prueba de aceptación no declara E2/CA/SCD2, si un requisito no tiene prueba aprobada o si una prueba falló |

```
python tests/fixtures/control/build_control_batches.py [--check]
python -m medicitas_analytics.generators.performance --seed 20261206 --appointments 500000 --clinics 10 --months 12 --batches 4
docker compose run --rm -v ./docs/analytics/evidence:/evidence analytics-tests pytest --junitxml=/evidence/junit/pytest-all.xml
python analytics-plane/etl/src/medicitas_analytics/tools/traceability.py --junit docs/analytics/evidence/junit/pytest-all.xml \
  --vitest docs/analytics/evidence/junit/vitest-unit.xml docs/analytics/evidence/junit/vitest-integration.xml --output docs/analytics/testing.md
```

### Pruebas de aceptación (paso 10.4)

| Archivo | Marcadores | Qué prueba |
|---|---|---|
| `test_ca1_persistence.py` | `ca("CA1")`, `e2("E2-7")`, `e2("E2-11")`, `e2("E2-10")` | Desde una sesión nueva del Thrift Server: fact, dimensiones y vistas por nombre en el catálogo, compuerta `OPEN` y `v_load_status` con la última publicación `COMPLETED` del control. En Superset: los dos dashboards y una regla RLS *Regular* por rol de clínica sobre los tres datasets. Se corre antes y después de `docker compose restart hive-metastore spark-thrift-server superset` |
| `test_ca2_operational_changes.py` | `ca("CA2")`, `e2("E2-1")`, `e2("E2-8")`, `e2("E2-6")` | Espacio `test` cargado del OLTP con una corrida `initial`. Por el gateway, como la recepcionista de la semilla: reservar y cancelar, reservar y reprogramar, y registrar el desenlace de una cita ya iniciada (insertada en el pasado con el rol de la aplicación, como el "reloj" de la Etapa 1). Tras una corrida `incremental`: hechos cancelado y atendido con sus fechas, y la reprogramación enlazada en ambas direcciones |
| `test_ca3_idempotency.py` | `ca("CA3")`, `e2("E2-5")`, `e2("E2-8")`, `e2("E2-4")` | El lote 2 (con su duplicado exacto, sus inválidos y sus actualizaciones) se entrega otra vez con id nuevo por el DAG: checksums de los hechos y de los 36 resultados de indicadores idénticos; la corrida no inserta ni actualiza nada |
| `test_ca5_quarantine.py` | `ca("CA5")`, `e2("E2-5")`, `e2("E2-4")` | Cada inválido en `quarantine_records` con su regla y motivo (R01–R10 y R11), `a106` sigue cancelada con versión 2, estado final de los 24 hechos, cadena de reprogramación y conciliación de `run_metrics` de cada corrida igual a lo derivado a mano |
| `test_ca6_indicators.py` | `ca("CA6")`, `e2("E2-9")` | Los cuatro indicadores de `sql/indicators` vía `run_indicator` sobre el warehouse `test` = `indicators.yaml` para las 3 clínicas y los 3 desgloses (a por mes y estado; b, c y d con numerador y denominador), periodo vacío sin filas y `tasa_ausentismo` nula por la línea de comandos |
| `test_scd2_control_set.py` | `scd2`, `e2("E2-7")` | Dos versiones de la Dra. Ana Control con sus vigencias, sin tercera versión por la repetición del cambio, una versión para los otros cinco, y cada cita con la especialidad de la versión vigente al crearse |

CA4 agrupa, por su marcador, las pruebas de las Etapas 4, 7 y 8 (corte con transacción concurrente, extracción interrumpida, publicación interrumpida, fallas del DAG). CA7 son las pruebas de la Etapa 9 con las tres cuentas de clínica. La parte de Superset de CA6 la cubren `test_dashboard_metrics_equal_the_versioned_indicator_queries` y la prueba lenta de actualización tras un lote, porque Superset solo lee `main`. CA8 es la suite Vitest de la Etapa 1 (sus reportes JUnit entran en la matriz) más el experimento de la Etapa 11.

### Detalles de implementación (sin cambio de arquitectura)

- **Corrección de la Etapa 8.** La tarea `validate_fixture_batches` del DAG pasaba `--mode fixture`, pero `validate_raw` solo aceptaba `initial|incremental`, así que una corrida `mode=fixture` habría fallado con salida 2 (la prueba de la Etapa 8 validaba con `--batch-id`). Ahora `--mode` acepta todos los modos y se puede repetir; el DAG pasa `--mode fixture --mode perf`.
- **Lotes del generador.** `register_fixtures` acepta ids `perf-<UTC>-<n>` solo en el espacio `perf`. Es una de las dos opciones que dejó anotadas la Etapa 8, y el espacio `test` las rechaza. El modo del manifiesto debe coincidir con el del id.
- **`measure_file`.** El conteo de líneas y el SHA-256 de un archivo crudo se extrajeron de `RawBatchInspector` a una función, que comparten la validación y el generador.
- **Soporte de pruebas compartido.** El cliente REST de Airflow pasó a `tests/integration/airflow_support.py` y el vaciado del espacio `test` a `tests/integration/space_support.py`, para que los usen las pruebas de integración y las de aceptación.
- **`docker-compose.yml`:** `analytics-tests` recibe `GATEWAY_URL`, `KEYCLOAK_URL` y `MEDICITAS_DEMO_USER_PASSWORD`, solo para CA2. Keycloak escribe su emisor público en los tokens (`KC_HOSTNAME`), así que un token pedido por el nombre interno es aceptado por el gateway.

### Verificación (criterios de aceptación de la Etapa 10, 2026-12-06)

| Criterio | Resultado |
|---|---|
| Valores esperados derivados a mano | ✅ `control-walkthrough.md` → `indicators.yaml`. Antes de ejecutar el ETL se recalcularon con un script independiente de Python puro (último registro válido por versión, sin código del ETL): 24 hechos, 0 diferencias. Después, el warehouse coincidió en todo: 44 pruebas de CA5, CA6 y SCD2 en la primera corrida |
| Revisión cruzada del esperado por un integrante distinto del autor | ✅ Diego Bonilla Solano (I1), 2026-12-06: `control-walkthrough.md` e `indicators.yaml` sin cambios. Antes, el agente comparó las fuentes con la derivación: los destinos de los 47 registros de los 3 lotes, los 24 hechos con su profesional, servicio, mes, estado y anticipación, la cuarentena R01–R11, las fórmulas a–d (decisión §6.8) por clínica y desglose, el periodo vacío, el SCD2 de la Dra. Ana Control y la cadena de reprogramación. No encontró diferencias |
| Todas las pruebas pasan | ✅ `docker compose run --rm -v ./docs/analytics/evidence:/evidence analytics-tests pytest --junitxml=/evidence/junit/pytest-all.xml` → **496 passed** en 45 min (unitarias, integración y aceptación, incluidas las lentas). Vitest de la Etapa 1: unitarias 93/93 e integración 98/98 (`node:24`, red de host, shim de `docker compose`), con reportes JUnit. Al terminar, todos los servicios siguen `healthy` |
| Desde una pila limpia | ✅ Repetido el 2026-12-06 con la confirmación de los desarrolladores: `.env` copiado de `.env.example`, `docker compose down -v --remove-orphans` (borró los 7 volúmenes `medicitas-*`) y `up --build -d --wait` → `exit=0` en 141 s. Carga inicial de `main` con `airflow dags unpause` + `airflow dags trigger medicitas_olap_pipeline --run-id clean_stack_initial --conf '{"mode":"initial"}'` → `success`, y el DAG se volvió a pausar. Al despausar, Airflow también creó las corridas programadas de las 17:00 (falló por no haber checkpoint todavía, el caso esperado de `incremental` antes de `initial`) y de las 18:00 (`success`). `v_appointment_analytics` = 2316 = citas en alcance del OLTP, compuerta `OPEN`, 3 clínicas en `v_load_status`. Batería completa: pytest **496 passed** en 30 min; Vitest de la Etapa 1, unitarias 93/93 e integración 98/98 (`node:24`, red de host, shim de `docker compose` que arranca y detiene los contenedores existentes sin recrearlos); CA1 2/2 tras `restart hive-metastore spark-thrift-server superset`. `traceability.py` → 689 casos (498 pytest, 191 Vitest), 0 problemas. Las salidas reemplazan a las anteriores en `docs/analytics/evidence/` |
| CA1: reinicio de HMS, Thrift Server y Superset | ✅ `docker compose restart hive-metastore spark-thrift-server superset` → `healthy`; `test_ca1_persistence.py` 2/2 desde sesiones nuevas (`evidence/junit/pytest-ca1-after-restart.xml`, `evidence/test-output/ca1-after-restart.txt`) |
| La matriz se genera sin advertencias y cubre CA1–CA8, SCD2 y E2-1 a E2-12 | ✅ `traceability.py` → 689 casos (498 pytest, 191 Vitest), **0 problemas**; cada requisito con al menos una prueba aprobada (`docs/analytics/testing.md`) |
| Generador de rendimiento | ✅ Pruebas unitarias (diseño de lotes y manifiesto, reproducible por semilla, ningún registro rechazado por R01–R10, enlaces de reprogramación y cambios SCD2, `test` rechaza ids `perf`). Prueba de humo de la línea de comandos: 20 000 citas → 23 296 registros en 3 lotes, escritos en `/tmp` del contenedor sin tocar el espacio `perf` |

Evidencia en `docs/analytics/evidence/`: `junit/pytest-all.xml`, `junit/pytest-ca1-after-restart.xml`, `junit/vitest-{unit,integration}.xml` y `test-output/{pytest-all,vitest-etapa1,ca1-after-restart}.txt` (salida de consola; `.txt` porque el `.gitignore` raíz excluye `*.log`).

### Consecuencias para las etapas siguientes

- **Etapa 11:** generar el conjunto con `python -m medicitas_analytics.generators.performance --seed <s> --appointments <n>` (dentro de `analytics-tests`) y cargarlo con el DAG en `{"mode": "fixture", "env": "perf", "fixture_path": "<carpeta que imprime>"}`. El espacio `perf` está vacío: la prueba de humo escribió en `/tmp`. La reproducción del experimento completa CA8, y la matriz se regenera agregando su evidencia.
- **Etapa 12:** `testing.md` ya existe y se regenera con el comando de su sección 4. `operations.md` debe documentar los comandos de esta etapa (control, generador, pytest con JUnit, Vitest y matriz) y el procedimiento de CA1 con reinicios.

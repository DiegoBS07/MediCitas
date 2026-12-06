# Plano analítico (`analytics-plane/`) — Etapa 2 de MediCitas

Capa OLAP por lotes de MediCitas: extracción incremental del OLTP → ETL con PySpark orquestado por Airflow → warehouse dimensional en Parquet catalogado en Hive Metastore → Spark SQL a través de Spark Thrift Server → dashboard en Apache Superset con aislamiento por clínica. Las decisiones están en la decisión de arquitectura aprobada (v1.0) y la documentación definitiva de la etapa vivirá en `docs/analytics/` (Etapa 12).

El plano es Python/Spark y está **fuera** del monorepo Node: no figura en los `workspaces` de `package.json` ni en las referencias de `tsconfig.json`/`tsconfig.tests.json`, y Vitest no lo incluye (verificado en la Etapa 0). Sus imágenes se construyen con `analytics-plane/` como contexto y su propio `.dockerignore`; el `.dockerignore` raíz lo excluye del contexto de las imágenes OLTP.

## Estructura

```
analytics-plane/
  docker/{airflow,spark,hive-metastore,superset}/Dockerfile   # imágenes propias sobre imágenes oficiales (D07.5)
  docker/conf/{hive-site.xml.template,spark-defaults.conf,superset_config.py}
  bootstrap/analytics-db/{bootstrap.sh,roles.sql,databases.sql} # bases y roles de analytics-postgres (Etapa 1)
  bootstrap/control/{migrate.sh,callbacks/,migrations/}        # Flyway de analytics_control (Etapa 1, C5)
  bootstrap/warehouse/warehouse-ddl.sh                         # permisos del lago + DDL del catálogo (Etapa 1)
  etl/pyproject.toml                                           # paquete medicitas_analytics, dependencias fijadas
  etl/src/medicitas_analytics/{config,domain,application,infrastructure,jobs,generators}/
  dags/                                                        # DAG medicitas_olap_pipeline (Etapa 8)
  sql/{ddl,indicators}/                                        # DDL del catálogo (Etapas 1, 5–7) e indicadores a–d (Etapa 9)
  superset/{bundle,provision}/                                 # exportación versionada + roles/RLS (Etapa 9)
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

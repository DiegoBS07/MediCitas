# Operación: levantar, cargar, probar y evaluar

Procedimiento completo para levantar la pila desde cero, cargar el warehouse, operar el DAG, ejecutar las pruebas y el experimento, y revisar el sistema como evaluador. Todos los comandos se ejecutan desde la raíz del repositorio.

## 1. Requisitos

| Requisito | Detalle |
|---|---|
| Docker | Docker Desktop o Docker Engine con Compose v2 (`docker compose version`). Medido con Docker Desktop 29.10.1 y Compose v5.8.1 sobre WSL2 |
| Memoria | Máquina de 8 GB como mínimo. En Windows, la VM de WSL2 necesita al menos **6 GB** (sección 3) |
| Disco | ≈ 15 GB libres para imágenes, volúmenes y el conjunto de rendimiento |
| Node.js | Solo para la suite Vitest de la Etapa 1 (`npm ci` y `npm test`); la capa analítica no lo necesita |
| Puertos libres en el host | Los de la Etapa 1 más `127.0.0.1:8081` (Airflow) y `127.0.0.1:8088` (Superset), configurables con `AIRFLOW_HOST_PORT` y `SUPERSET_HOST_PORT` |

Los comandos se muestran en Bash. Funcionan igual en PowerShell, salvo dos detalles: en Windows PowerShell 5.1 las comillas dobles dentro de un JSON se escriben `\"` ([dag.md](dag.md#7-cómo-dispararlo)), y en Git Bash los comandos con rutas absolutas del contenedor (`/evidence`) necesitan `MSYS_NO_PATHCONV=1` delante.

## 2. Versiones

| Componente | Versión | Imagen o dónde se fija |
|---|---|---|
| Apache Spark (Thrift Server, DDL, jobs) | 3.5.10 (Scala 2.12, Java 17) | `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` |
| Hive Metastore (standalone) | 3.1.3, con el driver JDBC de PostgreSQL 42.7.15 | `apache/hive:3.1.3` |
| PostgreSQL (metadatos y control) | 18 | `postgres:18` |
| Apache Airflow | 3.3.2 (Python 3.11, `LocalExecutor`, proveedor FAB 3.9.0) | `apache/airflow:3.3.2-python3.11` |
| Apache Superset | 5.0.0 | `apache/superset:5.0.0` |
| Flyway (base de control) | 13.11.1 | `flyway/flyway:13.11.1` |
| `pyspark` / `py4j` | 3.5.10 / 0.10.9.7 | `analytics-plane/etl/pyproject.toml` |
| `psycopg[binary]` | 3.3.9 | ídem |
| `PyHive` / `thrift` / `thrift-sasl` / `pure-sasl` | 0.7.0 / 0.25.0 / 0.4.3 / 0.6.2 | ídem y `analytics-plane/docker/superset/Dockerfile` |
| `psycopg2-binary` (metadato de Superset) | 2.9.13 | `analytics-plane/docker/superset/Dockerfile` |
| `requests` | 2.34.2 | `analytics-plane/etl/pyproject.toml` |
| `pytest` | 9.2.0 | ídem (extra `test`, solo en la imagen de pruebas) |

Las imágenes propias (`medicitas/{spark,hive-metastore,airflow,analytics-tests,superset}:local`) se construyen desde `analytics-plane/docker/` con el mismo `docker compose up --build`.

## 3. Perfiles de memoria

`.env.example` trae activo el perfil de **8 GB** y comentado el de **16 GB**. Para cambiar de perfil se comenta un bloque y se descomenta el otro en `.env`, y se vuelve a ejecutar `docker compose up -d --wait`.

| Variable | 8 GB (por defecto) | 16 GB |
|---|---|---|
| `SPARK_DRIVER_MEMORY` / `SPARK_LOCAL_CORES` (jobs del pipeline) | 1g / 2 | 2g / 4 |
| `SPARK_THRIFT_DRIVER_MEMORY` | 640m | 1g |
| `HIVE_METASTORE_HEAPSIZE` | 256m | 512m |
| `SUPERSET_WORKERS` / `AIRFLOW_PARALLELISM` | 1 / 2 | 2 / 2 |
| Límite `analytics-postgres` | 256m | 384m |
| Límite `hive-metastore` | 512m | 768m |
| Límite `spark-thrift-server` | 1g | 1536m |
| Límite `airflow-scheduler` (incluye el driver Spark de cada job) | 1792m | 3g |
| Límite `airflow-api-server` / `airflow-dag-processor` | 512m / 384m | 768m / 512m |
| Límite `superset` | 768m | 1g |

Los límites son topes por contenedor, no consumo: su suma supera la memoria usada, porque cada JVM tiene el heap acotado y los servicios no llegan juntos a su tope.

**Windows (WSL2).** Docker Desktop usa por defecto la mitad de la RAM. En una máquina de 8 GB eso son 4 GB, menos que el pico de la pila. Hay que crear `%UserProfile%\.wslconfig` con:

```ini
[wsl2]
memory=6GB
```

y reiniciar WSL (`wsl --shutdown`) y Docker Desktop. En una máquina de 16 GB no hace falta.

### Recursos medidos

Medidos con `docker stats` el 2026-12-06 con el perfil de 8 GB y la pila completa (OLTP de la Etapa 1 + plano analítico). Docker Desktop 29.10.1 sobre WSL2, VM de 15,4 GiB y 16 CPU. Cuatro situaciones:

- **A. Recién levantada:** después de `docker compose down -v` y `up -d --build --wait`, sin datos analíticos (promedio de 6 muestras).
- **B. Carga inicial:** pico durante la carga inicial de `main` desde la semilla (2 316 citas, 86 s), muestras cada ~2 s.
- **C. Tras varias horas de uso:** reposo después de la batería completa de pruebas.
- **D. Corrida con reintento:** pico durante la corrida de la evidencia de logs (sección 7): carga inicial del espacio `test` y un reproceso de tres meses con una publicación interrumpida y recuperada (≈ 3 min), muestras cada ~5 s.

| Contenedor | A. Recién levantada | B. Pico, carga inicial | C. Tras horas de uso | D. Pico, corrida con reintento | Límite (8 GB) |
|---|---|---|---|---|---|
| `airflow-scheduler` (con el driver Spark del job) | 251 MiB | **1 545 MiB** | 370 MiB | **1 511 MiB** | 1 792 MiB |
| `spark-thrift-server` | 324 MiB | 398 MiB | 990 MiB | 993 MiB | 1 024 MiB |
| `airflow-api-server` | 260 MiB | 310 MiB | 339 MiB | 342 MiB | 512 MiB |
| `airflow-dag-processor` | 233 MiB | 350 MiB | 198 MiB | 315 MiB | 384 MiB |
| `hive-metastore` | 280 MiB | 296 MiB | 282 MiB | 285 MiB | 512 MiB |
| `superset` | 176 MiB | 194 MiB | 272 MiB | 274 MiB | 768 MiB |
| `analytics-postgres` | 147 MiB | 158 MiB | 194 MiB | 201 MiB | 256 MiB |
| **Plano analítico** | **1,63 GiB** | **2,98 GiB** | **2,58 GiB** | **3,75 GiB** | |
| OLTP (11 contenedores; `keycloak` ≈ 650–690 MiB de 768) | 1,22 GiB | 1,24 GiB | 1,37 GiB | 1,42 GiB | |
| **Pila completa** | **2,85 GiB** | **4,22 GiB** | **3,96 GiB** | **5,17 GiB** | tope de 6 GB |

Los picos de cada contenedor no coinciden en el tiempo; las sumas de B y D son las de la muestra con mayor total. En todas las situaciones la pila queda por debajo de los 6 GB de la VM. El pico lo pone el driver Spark de cada job, que corre dentro de `airflow-scheduler`. El Thrift Server se acerca a su límite después de horas de consultas porque la JVM conserva la memoria que ya reservó; en esas horas nunca fue terminado por falta de memoria.

## 4. Levantar la pila

```bash
cp .env.example .env               # contraseñas de desarrollo, puertos y perfil de memoria
docker compose up -d --build --wait
```

El mismo comando levanta el OLTP de la Etapa 1 y el plano analítico, y termina cuando todos los servicios están `healthy` y todos los one-shot terminaron con 0. La primera construcción de las imágenes tarda varios minutos. Con las imágenes ya construidas y volúmenes vacíos, la pila quedó lista en 156 s. Volver a ejecutarlo es idempotente: las migraciones, el esquema del metastore, el DDL, los administradores y la provisión de Superset se reaplican sin duplicar nada.

```bash
docker compose ps                  # estado de cada servicio
```

Los servicios del plano analítico, su cadena de arranque y sus volúmenes están en [architecture.md](architecture.md#3-servicios).

## 5. Operar el pipeline

El DAG `medicitas_olap_pipeline` se crea **pausado**. Mientras está pausado no corre nada, ni siquiera lo disparado a mano.

### 5.1 Carga inicial

```bash
docker compose exec airflow-scheduler airflow dags unpause medicitas_olap_pipeline
docker compose exec airflow-scheduler airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"initial"}'
docker compose exec airflow-scheduler airflow dags list-runs medicitas_olap_pipeline
```

Al despausarlo, Airflow crea también la corrida programada de la hora en curso (`incremental`). Si corre antes que la carga inicial, falla con código 3 ("no checkpoint yet (run --mode initial)") y sin reintentos: es el comportamiento esperado. Las corridas siguientes funcionan normalmente. La carga inicial de la semilla tardó 86 s (2 316 citas).

Despausado, el DAG corre cada hora un incremental sobre `main`. Para dejarlo quieto:

```bash
docker compose exec airflow-scheduler airflow dags pause medicitas_olap_pipeline
```

### 5.2 Incremental y reproceso

```bash
docker compose exec airflow-scheduler airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"incremental"}'
docker compose exec airflow-scheduler airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"reprocess","period_from":"2026-11","period_to":"2026-12"}'
```

Para ver un cambio del OLTP en el dashboard: crear, cancelar o reprogramar una cita por el API gateway (por ejemplo con `npm run demo -- --pause` de la Etapa 1), disparar un incremental y recargar el dashboard. Los parámetros, los modos, la falla inyectable (`fault_point`, solo en `test` y `perf`) y los códigos de salida están en [dag.md](dag.md). El reproceso no extrae: reconstruye los meses pedidos desde los lotes ya aplicados.

### 5.3 Espacios de ejecución

`main` es el espacio que ve Superset. `test` lo usan las pruebas de integración y de aceptación, que lo vacían y lo vuelven a cargar. `perf` guarda el conjunto de rendimiento. Cada espacio tiene su esquema de control, sus bases en el catálogo y su carpeta en el lago, así que las pruebas no tocan los datos de `main`. Las excepciones son las de Superset y CA1, que leen `main`, cierran su compuerta un instante o disparan un incremental.

## 6. Pruebas, conjuntos de datos y experimento

Las pruebas corren en el contenedor `analytics-tests` (perfil `tools`, no arranca con `up`), con la pila levantada.

| Qué | Comando |
|---|---|
| Solo pruebas unitarias (sin la pila) | `docker compose run --rm --no-deps analytics-tests pytest tests/unit` |
| Todo menos las pruebas lentas | `docker compose run --rm analytics-tests pytest -m "not slow"` |
| Batería completa (≈ 35 min), con reporte JUnit | `docker compose run --rm -v ./docs/analytics/evidence:/evidence analytics-tests pytest --junitxml=/evidence/junit/pytest-all.xml` |
| Un criterio de aceptación | `docker compose run --rm analytics-tests pytest -m ca tests/acceptance/test_ca6_indicators.py` |
| El conjunto de control coincide con sus fuentes | `docker compose run --rm --no-deps analytics-tests python tests/fixtures/control/build_control_batches.py --check` |
| Generar un conjunto de rendimiento | `docker compose run --rm analytics-tests python -m medicitas_analytics.generators.performance --seed 20261206 --appointments 500000 --clinics 10 --months 12 --batches 4` |
| Experimento de optimización | `docker compose run --rm analytics-tests python -m benchmarks.partition_pruning --seed 20261206 --appointments 500000` |
| Suite Vitest de la Etapa 1 (en el host) | `npm ci` y después `npm test` |

- **Pruebas lentas.** Las marcadas `slow` disparan corridas reales del DAG por la API REST de Airflow. Las pruebas despausan el DAG solo mientras corren y después restauran su estado anterior.
- **Conjunto de control.** Las pruebas de aceptación lo cargan solas en `test` con tres corridas `fixture` (una por lote). Sus valores esperados están en `analytics-plane/tests/expected/`.
- **Conjunto de rendimiento.** El generador imprime la carpeta de los lotes; se cargan con `{"mode":"fixture","env":"perf","fixture_path":"<carpeta>"}`. El experimento lo genera y lo carga solo si el espacio `perf` está vacío. Procedimiento y resultados: [performance-report.md](performance-report.md).
- **CA1 con reinicios.** Se ejecuta la prueba de persistencia, se reinician los servicios y se vuelve a ejecutar desde sesiones nuevas:

  ```bash
  docker compose run --rm analytics-tests pytest tests/acceptance/test_ca1_persistence.py
  docker compose restart hive-metastore spark-thrift-server superset
  docker compose up -d --wait
  docker compose run --rm -v ./docs/analytics/evidence:/evidence analytics-tests pytest tests/acceptance/test_ca1_persistence.py --junitxml=/evidence/junit/pytest-ca1-after-restart.xml
  ```

- **Matriz requisito–prueba–evidencia.** `docs/analytics/testing.md` se regenera desde los reportes JUnit con el comando de su [sección 4](testing.md#4-cómo-se-regenera). Falla si un requisito no tiene una prueba aprobada.

## 7. Acceso del evaluador

| Herramienta | Acceso | Cuenta |
|---|---|---|
| Superset | `http://127.0.0.1:8088` | Administrador `SUPERSET_ADMIN_USERNAME` / `SUPERSET_ADMIN_PASSWORD` (todas las clínicas, dashboards "Indicadores de citas" y "Operación del pipeline") |
| Superset como clínica | ídem | `admin.clinica-san-jose`, `admin.centro-medico-heredia` y `admin.clinica-del-istmo`, con `SUPERSET_CLINIC_USER_PASSWORD`: solo el dashboard de indicadores y solo su clínica |
| Airflow | `http://127.0.0.1:8081` | `AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD`: historial de corridas, parámetros, logs por tarea e intento, botón *Trigger* |
| Spark SQL (beeline) | `docker compose exec spark-thrift-server /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000` | Sin cuenta: el Thrift Server no publica puerto en el host y solo se alcanza desde la red interna |
| Base de control | `docker compose exec analytics-postgres psql -U analytics_superuser -d analytics_control` | Superusuario de metadatos (`ANALYTICS_POSTGRES_PASSWORD`, la pide si se conecta por red) |

Los valores de las cuentas están en `.env` (copiado de `.env.example`). Las tres clínicas son las de la semilla de la Etapa 1.

Consultas útiles en beeline (todo el SQL usa nombres calificados):

```sql
SELECT state FROM medicitas_meta.publication_gate;                        -- OPEN fuera de una publicación
SELECT * FROM medicitas_dw.v_load_status;                                 -- última carga por clínica
SELECT tenant_id, count(*) FROM medicitas_dw.v_appointment_analytics GROUP BY tenant_id;
SHOW PARTITIONS medicitas_dw.fact_appointment;
```

```sql
-- psql, base analytics_control
SELECT run_id, mode, status, rows_read, rows_valid, rows_rejected, partitions_affected
FROM control.run_metrics ORDER BY started_at DESC LIMIT 5;
SELECT publication_id, mode, status, created_at FROM control.publication ORDER BY created_at DESC LIMIT 5;
```

Las vistas, tablas y columnas están en [data-dictionary.md](data-dictionary.md); los indicadores en SQL, en [indicators.md](indicators.md#2-consultas-versionadas).

**Evidencia de una corrida real con falla.** `docs/analytics/evidence/logs/publish-interrupted-recovered.jsonl` tiene los logs de cada tarea e intento de una corrida `reprocess` en `test` con `fault_point=publish.after_k_swaps:1`: el primer intento de `spark_publish` intercambia una tabla y termina con código 1, Airflow lo reintenta tras el backoff y el segundo intento retoma la publicación desde el diario y la completa. `publish-interrupted-recovered-control.jsonl` tiene las filas de `run_metrics`, `publication` y `publication_partition` de esa corrida.

## 8. Detener y limpiar

```bash
docker compose stop                # detiene todo y conserva los datos
docker compose down                # elimina contenedores y red; conserva los volúmenes
docker compose down -v             # elimina también TODOS los volúmenes (OLTP y analítica)
```

`down -v` borra la base del OLTP, el lago, el metastore, el historial de Airflow y la configuración de Superset. Después, `docker compose up -d --build --wait` reconstruye todo desde cero y hay que repetir la carga inicial (sección 5.1). Las imágenes se borran aparte (`docker image rm medicitas/...:local`).

## 9. Problemas frecuentes

| Síntoma | Causa y solución |
|---|---|
| Un contenedor analítico termina con código 137 o `up --wait` no termina | Falta memoria en la VM. En Windows, configurar `.wslconfig` (sección 3) o cerrar otras aplicaciones |
| `Bind for 127.0.0.1:8081 failed: port is already allocated` | Otro proceso usa el puerto. Cambiar `AIRFLOW_HOST_PORT` o `SUPERSET_HOST_PORT` en `.env` |
| Una corrida `incremental` falla con código 3 "no checkpoint yet" | Todavía no hay carga inicial: ejecutar la sección 5.1 |
| Una carga `initial` falla con código 3 "an extraction checkpoint already exists" | El espacio ya tiene una carga; usar `incremental` o `reprocess` |
| Los gráficos muestran "Capa analítica en publicación o recuperación; intente más tarde" | Hay una publicación en curso y la compuerta está cerrada; vuelve a responder al terminar (segundos). Si queda cerrada porque una corrida murió, la siguiente corrida la recupera en su primera tarea |
| Lo disparado no avanza | El DAG está pausado: `airflow dags unpause medicitas_olap_pipeline` |

# Arquitectura de la capa analítica

MediCitas agrega a su OLTP multi-tenant (8 microservicios TypeScript, API gateway, RabbitMQ, Keycloak, Redis y PostgreSQL con una base por servicio y RLS por clínica) una **capa analítica por lotes**: extracción incremental confiable → transformaciones PySpark orquestadas por Airflow → warehouse dimensional en Parquet catalogado en Hive Metastore → consultas Spark SQL por Spark Thrift Server → dashboard en Apache Superset con aislamiento por clínica. Todo corre en el mismo `docker compose` que el OLTP.

## 1. Diagrama

![Arquitectura de la capa analítica](etapa2-arquitectura.png)

Fuente editable: [`etapa2-arquitectura.excalidraw`](etapa2-arquitectura.excalidraw) (se abre en [excalidraw.com](https://excalidraw.com) o con la extensión de Excalidraw de VS Code).

## 2. Recorrido de un registro

1. **OLTP.** Una recepcionista reserva o cancela una cita por el API gateway. El scheduler la guarda; un trigger sube su `version` y fija `change_xid` con la transacción que la escribió.
2. **Extracción** (`extract_batch`, Python). Bajo un snapshot `REPEATABLE READ`, lee las citas con `change_xid ≥ xmin` del lote anterior y las dimensiones completas, y escribe un **lote crudo inmutable** (JSON Lines gzip + manifiesto con conteos y SHA-256) con escritura temporal y `rename` ([extracción](extraction.md)).
3. **Validación del lote** (`validate_raw_batch`). Vuelve a medir el lote desde disco; solo entonces avanza el punto de control.
4. **Staging** (`spark_stage_batch`, PySpark). Tipado con esquema explícito, fechas locales de la clínica, reglas de calidad con cuarentena, alcance y deduplicación por versión ([transformación](dimensional-model.md)).
5. **Modelo** (`spark_build_dimensions`, `spark_build_facts`). Dimensiones SCD1 y SCD2 e integración con el hecho: solo una versión mayor que la aplicada cambia una fila; se reconstruyen completos los meses afectados en directorios nuevos `pub=<id>`.
6. **Publicación** (`spark_validate_publication` … `unlock_gate`). Validación completa, compuerta cerrada, swaps de `LOCATION` en el metastore registrados en un diario, `REFRESH TABLE`, compuerta abierta ([protocolo](publication-protocol.md)).
7. **Consulta.** Superset pregunta al Spark Thrift Server por las vistas expuestas, con la regla RLS de la clínica de la cuenta; la caché se invalida tras cada publicación ([indicadores](indicators.md), [seguridad](security.md)).

En cada paso queda evidencia consultable: el lote y su manifiesto en el lago, su estado y el punto de control en `analytics_control`, los rechazos en `quarantine_records`, la publicación y sus entradas en el diario, y la corrida en `run_metrics` y en el historial de Airflow.

## 3. Servicios

Servicios del plano analítico (los del OLTP no cambian). Límites del perfil de 8 GB; el de 16 GB está comentado en `.env.example` ([operations.md](operations.md#3-perfiles-de-memoria)).

| Servicio | Tipo | Imagen | Función | Límite |
|---|---|---|---|---|
| `analytics-postgres` | largo | `postgres:18` | Metadatos de Hive Metastore, Airflow y Superset, y la base de control `analytics_control` | 256 MB |
| `analytics-db-bootstrap` | one-shot | `postgres:18` | Roles y bases idempotentes, `REVOKE ALL … FROM PUBLIC` | — |
| `analytics-control-migrate` | one-shot | `flyway/flyway:13.11.1` | Esquemas de control (`control`, `control_test`, `control_perf`) | — |
| `hive-metastore-init` | one-shot | `medicitas/hive-metastore:local` (Hive 3.1.3) | `schematool -info` y, solo si falla, `-initSchema` | — |
| `hive-metastore` | largo | ídem | Hive Metastore standalone en `thrift://hive-metastore:9083` (catálogo en PostgreSQL) | 512 MB |
| `warehouse-ddl` | one-shot | `medicitas/spark:local` (Spark 3.5.10) | Raíces y permisos del lago y DDL del catálogo por espacio (`sql/ddl/*.sql` con `spark-sql`) | — |
| `spark-thrift-server` | largo | ídem | Spark SQL por HiveServer2 (puerto 10000), `local[2]`, sesión única | 1 GB |
| `airflow-init` | one-shot | `medicitas/airflow:local` (Airflow 3.3.2 + Java 17 + PySpark) | Migración del metadato y administrador | — |
| `airflow-api-server` | largo | ídem | UI y API REST en `127.0.0.1:8081` | 512 MB |
| `airflow-scheduler` | largo | ídem | `LocalExecutor`: ejecuta las tareas, incluidos los `spark-submit` locales (driver de 1 GB) | 1,75 GB |
| `airflow-dag-processor` | largo | ídem | Parseo de los DAGs | 384 MB |
| `superset-init` | one-shot | `medicitas/superset:local` (Superset 5.0.0 + PyHive) | Migración, conexión, importación del dashboard, roles, cuentas y RLS | — |
| `superset` | largo | ídem | UI en `127.0.0.1:8088` | 768 MB |
| `analytics-tests` | herramienta (perfil `tools`) | `medicitas/analytics-tests:local` | pytest con el mismo paquete que el pipeline | — |

**Arranque** (contenedores one-shot idempotentes, encadenados con `depends_on`): `analytics-postgres` → `analytics-db-bootstrap` → `analytics-control-migrate` → `hive-metastore-init` → `hive-metastore` → `warehouse-ddl` → `spark-thrift-server` → (`airflow-init` → `airflow-api-server` → `airflow-scheduler`, con `airflow-dag-processor`) y (`superset-init` → `superset`). `airflow-scheduler` espera además a Flyway del OLTP, que crea las cuentas de extracción. Reejecutar `docker compose up` no repite inicializaciones: cada one-shot comprueba lo que ya existe.

**Volúmenes:** `medicitas-analytics-postgres-data` (metadatos y control), `medicitas-lakehouse` (lago montado en la misma ruta `/opt/medicitas/lake` en todos los servicios que lo usan, para que las `LOCATION` del catálogo resuelvan igual en todos) y `medicitas-superset-home` (caché y estado de Superset). Junto con los volúmenes del OLTP, persisten el OLTP, los lotes, los Parquet, el catálogo y los metadatos de Superset.

**Redes:** `analytics-internal` para todo el plano analítico; solo `airflow-scheduler` y `analytics-tests` están también en `medicitas` para leer el OLTP.

## 4. Código

```
analytics-plane/
  dags/medicitas_olap_pipeline.py            DAG
  etl/src/medicitas_analytics/
    config/          espacios de ejecución, rutas del lago, configuración desde el entorno
    domain/          esquemas, reglas de calidad, claves, estados, errores (sin infraestructura)
    application/     casos de uso: extracción, staging, dimensiones, hechos, publicación
    infrastructure/  adaptadores: PostgreSQL (OLTP y control), lago, Spark, metastore, Superset
    jobs/            puntos de entrada de cada tarea (composición de dependencias)
    generators/      generador del conjunto de rendimiento
    tools/           generador de la matriz requisito–prueba–evidencia
  sql/ddl/           catálogo (bases, compuerta, staging, warehouse, meta, vistas)
  sql/indicators/    consultas de los indicadores a–d
  superset/          exportación versionada del dashboard y provisión de roles, cuentas y RLS
  bootstrap/         inicialización de analytics-postgres, control, lago, Airflow y Superset
  docker/            Dockerfiles y configuración de Spark, Hive, Airflow y Superset
  benchmarks/        experimento de optimización
  tests/             unit, integration, acceptance, conjunto de control y valores esperados
```

Capas con dependencias hacia adentro: `domain` no conoce Spark ni bases de datos; `application` recibe sus puertos por constructor (protocolos); `infrastructure` los implementa; `jobs` compone. Patrones donde resuelven un problema concreto: **Estrategia** para las reglas de calidad, **Repositorio** para la base de control, **Fachada** para el metastore, **Método plantilla** para el staging por fuente, **inyección de dependencias** en los casos de uso (las pruebas unitarias usan dobles en memoria).

## 5. Decisiones y alternativas descartadas

| Tema | Elegida | Descartadas | Por qué |
|---|---|---|---|
| Marca de cambio en el OLTP | Columna `change_xid xid8` con índice + trigger que garantiza la versión | `updated_at`; columna de sistema `xmin`; tabla de log por trigger | `updated_at` tiene empates y confirmaciones tardías; `xmin` es de 32 bits (da la vuelta) y no se puede indexar; un log duplica escrituras |
| Corte incremental | Snapshot de transacciones: `change_xid ≥ xmin` del snapshot anterior | Bloqueo breve + marca de tiempo; marca de tiempo con ventana de relectura; CDC lógico | Único método sin huecos demostrable y sin pausar las reservas; la ventana es heurística, el bloqueo degrada el OLTP y CDC/Kafka quedan fuera de alcance |
| Cuentas de extracción | Roles propios con política `SELECT` y grants por columna | Reusar las cuentas `*_readonly`; rol `BYPASSRLS`; función `SECURITY DEFINER` | Mínimo privilegio y exclusión de datos de pacientes garantizada por la base |
| Extractor | Paquete Python (psycopg 3, cursor de servidor) | Spark JDBC; `psql COPY`; servicio TypeScript | Control exacto del snapshot y de la transacción; solo serializa |
| Formato crudo | JSON Lines gzip + manifiesto | CSV; Parquet; Avro | Fiel al origen y legible; un registro corrupto se aísla por línea |
| Lote completo | Directorio temporal → manifiesto con conteos y SHA-256 → `rename` → estado en control | Solo `_SUCCESS`; solo estado en BD; archivo único renombrado | Detecta lotes truncados o alterados y permite limpiar restos de forma determinista |
| Punto de control | Base de control transaccional (`analytics_control`) | Archivo JSON; Variables de Airflow; tabla Hive | Avanza en la misma transacción que valida el lote |
| Capas de datos | raw → staging → quarantine → warehouse | raw → warehouse directo; solo Spark SQL; recomputo total | Cada capa deja evidencia y los rechazos tienen motivo |
| Deduplicación | Versión máxima por lote + comparación con la versión aplicada del hecho | Libro de versiones aparte; último por `updated_at`; hash de contenido | La versión es monotónica por construcción; repetir un lote no cambia nada |
| Calidad | Motor de reglas propio en PySpark (Estrategia) + cuarentena catalogada | Great Expectations; PyDeequ; filtrar y contar | Todos los motivos por registro, sin dependencias pesadas, probado regla por regla |
| Fechas | UTC + fecha local por la zona de la clínica | Solo local; solo UTC; convertir en Superset | Los indicadores son por día local de la clínica |
| Granularidad | Snapshot acumulativo por cita | Transaccional por versión; snapshot periódico; hecho agregado | Una fila por cita responde los cuatro indicadores sin duplicar citas |
| Dimensiones | Estrella: fecha con roles, clínica, profesional (SCD2), servicio, estado | Copo de nieve; tabla ancha; dimensión basura | Simple de consultar desde Superset |
| Claves sustitutas | `xxhash64` determinista con verificación de unicidad | Secuencias persistidas; UUID de negocio; `monotonically_increasing_id` | Reconstruir produce las mismas claves sin estado compartido |
| Partición | Mes local de atención programada | Clínica + mes; día; mes de creación | Coincide con el filtro de periodo de los indicadores sin crear archivos diminutos |
| Formato de tabla | Parquet externo en Hive Metastore | Delta Lake; Iceberg; Hive ACID | Lo que pide el enunciado; la atomicidad la aporta el protocolo de publicación |
| SCD2 | Especialidad como atributo histórico; cambio detectado por hash; vigencia desde `replicated_at` | Fila por versión de origen; vigencia = hora del lote; historial desde el outbox | Solo un cambio real crea versión y la vigencia refleja cuándo lo supo el sistema |
| Dimensión no disponible | Miembro inferido con clave estable + miembro desconocido | Retener el hecho en cuarentena; fallar el lote; FK nula | No se pierden citas y la clave no cambia al completarse |
| Reconstrucción | Particiones afectadas (anterior ∪ nueva) = previo − cambiadas + versiones nuevas | `INSERT OVERWRITE` dinámico; append + compactación; reescritura total | Trabajo proporcional al cambio y verificable por balance |
| Atomicidad | Directorios inmutables por publicación + diario + `SET LOCATION` | Renombrar directorios; tablas azul/verde + vista; sobrescribir con respaldo | Cada swap es atómico en el metastore y el diario permite terminar o deshacer |
| Consultas durante la publicación | Compuerta catalogada + vistas con `raise_error` | Detener el Thrift Server; bloquear solo en Superset; sin bloqueo | Nadie lee una publicación a medias, por ningún camino |
| Retención | Últimas 3 publicaciones + recolección segura | Borrar al publicar; conservar todo; limpieza manual | Deja margen para la recuperación sin crecer sin límite |
| Orquestación | Airflow 3 + `LocalExecutor` + PostgreSQL; un DAG parametrizado con recuperación previa | Airflow 2; Celery; DAGs encadenados; un DAG por modo | Un solo flujo con modos, reintentos y estado en la base de control |
| Concurrencia | `max_active_runs=1` + lease con lock consultivo | Solo `max_active_runs`; pool; lock de archivo | Cada job que escribe verifica el lease: una tarea rezagada de una corrida vencida no puede escribir sobre la siguiente |
| Ejecución de Spark | `spark-submit --master local` en el contenedor de Airflow | DockerOperator; clúster standalone; Spark Connect | Cabe en 8 GB y no requiere un clúster |
| Pila | Extender el `docker-compose.yml` existente; PostgreSQL de metadatos propio; volumen nombrado; imágenes oficiales con Dockerfiles propios | Proyecto separado; reusar el PostgreSQL del OLTP; MinIO; imágenes todo-en-uno | Un solo `up` levanta todo sin acoplar el OLTP a la analítica |
| Capa semántica | Vistas Spark SQL + métricas de cociente de sumas + consultas versionadas | KPI preagregados; fórmulas solo en Superset; datasets virtuales | Una definición por indicador, verificable por dos caminos |
| Aislamiento en Superset | Rol por clínica + RLS en todos los datasets + rol mínimo sin SQL Lab ni edición | RLS dinámica con Jinja; un dashboard por clínica; roles Gamma/Alpha | La autorización vive en la consulta, no en un filtro del tablero |
| Acceso a Thrift, metastore y lago | Red interna sin puertos al host | Puerto en `127.0.0.1`; autenticación LDAP/Kerberos | El Thrift Server no autentica; nadie fuera de la red interna lo alcanza |
| Pruebas | pytest en un contenedor + Vitest existente para la regresión; matriz generada desde los marcadores | Todo en Vitest; venv en el host; matriz manual | La matriz no se desactualiza y las pruebas corren con las mismas dependencias que el pipeline |
| Optimización | Particionado + poda en la consulta de indicadores, medida con plan y métricas de Spark | Broadcast frente a sort-merge; compactación; `cache()` | Es el uso principal del warehouse ([informe](performance-report.md)) |

Las versiones exactas y los recursos medidos están en [operations.md](operations.md); los límites aceptados, en [limitations.md](limitations.md).

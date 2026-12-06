# Cambios respecto de la Etapa 1

## Versión de la Etapa 1

La Etapa 1 se identifica por el commit de `main` desde el que parte la rama `OLAP`:

**`60ca257601c6a7272a25a4ebde809a470ac94a1b`** — *Separa el README en distintos archivos y los ubica en la carpeta `docs/` del proyecto.*

```bash
git merge-base main OLAP     # 60ca257601c6a7272a25a4ebde809a470ac94a1b
git diff 60ca257..OLAP --stat
```

No se creó un tag: la defensa de la Etapa 1 ya se realizó y el enunciado acepta identificar la versión por commit. El incremento de esta etapa es `git diff 60ca257..OLAP`.

## Resumen

La capa analítica vive en `analytics-plane/` (código, DAG, DDL, consultas, Superset, pruebas) y en `docs/analytics/` (esta documentación). Sobre lo existente de la Etapa 1 solo hay cambios **aditivos y mínimos** para permitir la extracción incremental y levantar la nueva pila con el mismo `docker compose up`. No cambió ningún servicio TypeScript, ni sus pruebas, ni la documentación de la Etapa 1.

| Archivo | Cambio |
|---|---|
| `application-plane/scheduler-management/migrations/V7__analytics_extraction.sql` | Nueva migración Flyway del scheduler (sección 1) |
| `application-plane/catalog-service-management/migrations/V4__analytics_extraction.sql` | Nueva migración Flyway del catálogo (sección 1) |
| `database/roles/roles.sql` | Roles `sch_etl_extractor` y `cat_etl_extractor` (`LOGIN`, `NOBYPASSRLS`, `INHERIT`, sin membresías); sus contraseñas se vuelven a aplicar en cada corrida |
| `database/migrations/databases.sql` | `CONNECT` de cada rol a su base y valores por defecto de sesión: solo lectura, `search_path`, `statement_timeout = 120s`, `idle_in_transaction_session_timeout = 60s` |
| `database/bootstrap.sh` | Exige `SCH_ETL_EXTRACTOR_PASSWORD` y `CAT_ETL_EXTRACTOR_PASSWORD` y las pasa a `roles.sql` |
| `docker-compose.yml` | Sección nueva del plano analítico (servicios, volúmenes y la red `analytics-internal`); en lo existente, solo las dos contraseñas nuevas en el entorno de `db-bootstrap` |
| `.env.example` | Bloque nuevo del plano analítico: secretos de desarrollo, puertos de las UIs y perfiles de memoria de 8 y 16 GB |
| `.gitignore` | Artefactos locales de Python y Spark (`__pycache__`, `.venv`, `spark-warehouse`, `metastore_db`…) y carpetas locales de trabajo que no forman parte del entregable; vuelve a incluir `docs/analytics/evidence/logs/`, que la regla `logs/` existente excluía |
| `.dockerignore` | Excluye `analytics-plane/` del contexto de las imágenes OLTP (las imágenes analíticas usan su propio contexto) |
| `metrics/results/olap-partition-pruning*.json` | Resultados crudos del experimento de optimización (archivos nuevos junto a los de la Etapa 1) |

## 1. Esquema del OLTP

Estos cambios no se reflejan en `docs/erd/` ni en `docs/data/`, que se conservan tal como se entregaron en la Etapa 1. Este documento es la referencia del esquema actualizado.

### Scheduler (`V7__analytics_extraction.sql`)

| Objeto | Definición | Para qué |
|---|---|---|
| `scheduling.appointments.change_xid` | `xid8 NOT NULL DEFAULT pg_current_xact_id()` | Marca de cambio del corte incremental por snapshot ([extracción](extraction.md#2-corte-inicial-e-incremental)). Las filas existentes reciben el xid de la transacción de la migración |
| `appointments_change_xid_idx` | Índice B-tree sobre `change_xid` | El incremental filtra `change_xid >= xmin` sin recorrer la tabla |
| Trigger `appointments_track_change` | `BEFORE UPDATE`: `version := OLD.version + 1` y `change_xid := pg_current_xact_id()` | Versión monotónica garantizada por la base. Sobrescribe lo que escriba la sentencia, así que el `version = version + 1` del servicio no se cuenta dos veces; se dispara después de `appointments_guard_update` (orden alfabético), así que una transición rechazada no consume versión |
| `USAGE` sobre `scheduling` para `sch_etl_extractor` | — | Acceso al esquema |
| Política `etl_extraction` | `FOR SELECT TO sch_etl_extractor USING (true)` en `appointments`, `tenants`, `catalog_services`, `catalog_professionals` | Leer todas las clínicas sin `app.tenant_id` y sin `BYPASSRLS`. Las políticas `tenant_isolation` siguen aplicando a todos los demás roles |
| `GRANT SELECT (columnas)` | Exactamente las del esquema de extracción | Ninguna columna con datos de pacientes es legible |

### Catálogo (`V4__analytics_extraction.sql`)

`USAGE` sobre `catalog`, política `etl_extraction` en `specialties` y `GRANT SELECT (id, tenant_id, name)` para `cat_etl_extractor`.

### Aplicación de las migraciones

En una base nueva, Flyway las aplica en orden natural antes de las semillas. En un volumen existente de la Etapa 1, las aplica fuera de orden (`outOfOrder=true`, porque las semillas `V900+` ya estaban aplicadas). En ambos casos la semilla queda con las mismas versiones: las 9 citas reprogramadas por la semilla quedan en `version = 2`.

## 2. Pila de contenedores

`docker-compose.yml` conserva todos los servicios OLTP sin cambios de imagen, puertos ni redes, y añade el plano analítico (detalle en [arquitectura](architecture.md#3-servicios)):

- **Servicios largos:** `analytics-postgres`, `hive-metastore`, `spark-thrift-server`, `airflow-api-server`, `airflow-scheduler`, `airflow-dag-processor`, `superset`.
- **One-shot idempotentes:** `analytics-db-bootstrap`, `analytics-control-migrate`, `hive-metastore-init`, `warehouse-ddl`, `airflow-init`, `superset-init`.
- **Herramienta:** `analytics-tests` (perfil `tools`, no arranca con `up`).
- **Volúmenes:** `medicitas-analytics-postgres-data`, `medicitas-lakehouse`, `medicitas-superset-home`.
- **Red:** `analytics-internal`. Solo `airflow-scheduler` y `analytics-tests` se unen además a `medicitas` para leer el OLTP; ningún servicio OLTP se une a `analytics-internal`.
- **Dependencia con el OLTP:** `airflow-scheduler` espera a que Flyway termine, porque las cuentas de extracción se crean en el bootstrap del OLTP.

## 3. Regresión de la Etapa 1

La suite Vitest de la Etapa 1 (`npm test`: 93 pruebas unitarias y 98 de integración, incluidas reserva concurrente, autenticación con Keycloak, aislamiento entre clínicas, caché y resiliencia) se ejecutó con la pila completa levantada después de cada cambio al OLTP o al compose, y siguió pasando. Sus reportes JUnit forman parte de la evidencia de CA8 en [testing.md](testing.md).

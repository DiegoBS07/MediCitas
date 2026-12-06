# Aislamiento, privacidad y seguridad

La capa analítica usa solo datos sintéticos, nunca recibe datos de pacientes y expone a cada clínica únicamente sus propios resultados. Las cuentas de servicio tienen el mínimo necesario y los secretos llegan solo por variables de entorno.

## 1. Privacidad: exclusión en el origen

Los datos de pacientes no se filtran después: **nunca se extraen**. Las cuentas de extracción solo tienen `SELECT` sobre las columnas del esquema de extracción ([extracción](extraction.md#1-esquema-de-extracción)), así que `patient_id`, `cancel_reason`, sujetos de Keycloak, `saga_id`, notas clínicas, auditoría y `identity.patients` no pueden llegar a los lotes crudos, al warehouse ni a los logs.

| Garantía | Comprobación |
|---|---|
| Las cuentas de extracción no pueden leer columnas prohibidas | `tests/integration/test_oltp_extraction_contract.py`: `SELECT patient_id`, `SELECT *`, `cancel_reason`, `clinical_notes`, `audit_log`, `outbox_messages`… fallan con error de privilegios |
| Los lotes crudos solo tienen los campos del contrato | `tests/integration/test_raw_privacy.py` revisa cada registro y cada manifiesto |
| Staging, cuarentena y warehouse no tienen columnas prohibidas | `tests/unit/test_staging_schemas.py`, `tests/unit/test_warehouse_model.py` |
| Los logs no copian registros | Los jobs registran solo los campos que pasan explícitamente (identificadores de cita y de lote, conteos, rutas, estados) |

Los nombres de profesionales sí están en el warehouse: son necesarios para el desglose por profesional que exige el enunciado y son datos del personal de la clínica, no de pacientes.

## 2. Aislamiento entre clínicas en Superset

| Capa | Mecanismo |
|---|---|
| Datos | Cada vista expuesta conserva `tenant_id` |
| Rol por clínica | `clinic_<slug>` con una regla RLS *Regular* `tenant_id = '<uuid de la clínica>'` sobre **los tres** datasets expuestos (`v_appointment_analytics`, `v_load_status`, `v_pipeline_operations`) |
| Rol mínimo | `clinic_viewer` (sección 3), común a todas las cuentas de clínica |
| Cuenta | `admin.<slug>` = `clinic_viewer` + `clinic_<slug>` |
| Conexión | "MediCitas Warehouse" con `allow_dml=false`, `expose_in_sqllab=false`, sin CTAS/CVAS, subida de archivos, consultas asíncronas ni suplantación |
| Plantillas | `ENABLE_TEMPLATE_PROCESSING = False`: ningún parámetro del usuario se convierte en SQL |

La RLS se aplica en la consulta que Superset envía al Thrift Server, así que vale para los gráficos, para la API de datos (`POST /api/v1/chart/data`) y para el contenido cacheado: la clave de caché incluye el filtro RLS, por lo que una clínica nunca recibe la respuesta cacheada de otra. Un filtro del dashboard no es la autorización: el filtro de clínica solo ofrece las opciones que la RLS ya permite.

`tests/integration/test_superset_security.py` lo comprueba con sesiones como las de un navegador (formulario de login y token CSRF): cada cuenta de clínica recibe solo su clínica aunque filtre por el `tenant_id` de otra o añada `OR 1 = 1`; la misma consulta con dos cuentas da dos resultados distintos y correctos; la segunda consulta idéntica sale de la caché sin cruzar clínicas.

## 3. Permisos de las cuentas de Superset

| Cuenta | Roles | Puede | No puede |
|---|---|---|---|
| Administrador (`SUPERSET_ADMIN_USERNAME`, reservada al evaluador) | `Admin` | Todo, sin RLS | — |
| `admin.<slug>` (una por clínica: `clinica-san-jose`, `centro-medico-heredia`, `clinica-del-istmo`) | `clinic_viewer` + `clinic_<slug>` | Ver el dashboard "Indicadores de citas" y sus gráficos, usar los filtros nativos, solo los datasets `v_appointment_analytics` y `v_load_status`, siempre con su `tenant_id` | SQL Lab, editar datasets, gráficos, dashboards, reglas RLS o conexiones, explore, exportar CSV o el dashboard, listar datasets, `v_pipeline_operations`, el dashboard de operación, las tablas base |
| `SUPERSET_PIPELINE_USERNAME` | `pipeline_cache_invalidation` | `can_read`/`can_write` sobre `Dataset` y co-propiedad de los tres datasets expuestos (para actualizarlos e invalidar la caché), `can_read on SecurityRestApi` (token CSRF) | Todo lo demás |

Permisos exactos de `clinic_viewer`: `can_read on Dashboard`, `can_read on Chart`, `can_dashboard on Superset`, `can_read`/`can_write on DashboardFilterStateRestApi` (estado de los filtros de la página), `can_time_range on Api`, `can_log on Superset`, `can_get on MenuApi`, `menu_access on Dashboards` y `datasource_access` sobre los dos datasets. `superset-init` fija los permisos de cada rol **exactamente** en cada arranque, así que un permiso agregado a mano desaparece al reiniciar. Las pruebas negativas verifican cada prohibición: SQL Lab, edición, exportación, el dataset del pipeline y la lista de datasets responden 403; el dashboard de operación, 404.

## 4. Red y acceso a los servicios

| Elemento | Configuración |
|---|---|
| Red `analytics-internal` | Solo los servicios analíticos y el contenedor de pruebas. Los servicios OLTP no están en ella: el API gateway no resuelve `spark-thrift-server` |
| Red `medicitas` (OLTP) | De los servicios analíticos, solo `airflow-scheduler` (para extraer) y `analytics-tests` |
| Puertos publicados | Solo las dos UIs, en `127.0.0.1`: Airflow `127.0.0.1:8081` y Superset `127.0.0.1:8088`. `analytics-postgres`, Hive Metastore y el Thrift Server no publican puertos |
| Volumen del lago | Montado solo en los servicios de confianza (`hive-metastore`, `spark-thrift-server`, `warehouse-ddl`, `airflow-*`, `analytics-tests`), con un grupo común (GID 1500) |
| Thrift Server | Sin autenticación (`hive.server2.authentication=NONE`): por eso no se publica ningún puerto, solo lo alcanzan servicios de la red interna, y Superset lo usa con una conexión sin DML ni SQL Lab para clínicas |

Los usuarios finales no tienen acceso directo al warehouse ni al metastore. Las consolas administrativas son herramientas del evaluador: las UIs con la cuenta de administrador y beeline por `docker compose exec` ([operations.md](operations.md#7-acceso-del-evaluador)).

## 5. Cuentas de servicio

| Cuenta | Dónde | Permisos | Secreto |
|---|---|---|---|
| `sch_etl_extractor` | PostgreSQL OLTP, `medicitas_scheduler` | `CONNECT`; `USAGE` en `scheduling`; `SELECT` por columna en `appointments`, `tenants`, `catalog_services` y `catalog_professionals`; política `etl_extraction` de solo lectura; `NOBYPASSRLS`; sesión de solo lectura | `SCH_ETL_EXTRACTOR_PASSWORD` |
| `cat_etl_extractor` | PostgreSQL OLTP, `medicitas_catalog` | `SELECT (id, tenant_id, name)` en `catalog.specialties`; igual que la anterior | `CAT_ETL_EXTRACTOR_PASSWORD` |
| `analytics_superuser` | `analytics-postgres` | Superusuario, solo para los one-shot `analytics-db-bootstrap` y `analytics-control-migrate` | `ANALYTICS_POSTGRES_PASSWORD` |
| `analytics_control_owner` | `analytics-postgres/analytics_control` | `NOLOGIN`; dueño de los esquemas y tablas de control (Flyway hace `SET ROLE` a él) | — |
| `analytics_control_app` | `analytics-postgres/analytics_control` | `CONNECT`, `USAGE` y `SELECT/INSERT/UPDATE/DELETE` en las tablas de control; sin `TRUNCATE` ni `CREATE`. La usa el pipeline | `ANALYTICS_CONTROL_DB_PASSWORD` |
| `hive_metastore_owner` | `analytics-postgres/hive_metastore` | Dueño del esquema del metastore | `HIVE_METASTORE_DB_PASSWORD` |
| `airflow_owner` | `analytics-postgres/airflow` | Dueño del metadato de Airflow | `AIRFLOW_DB_PASSWORD` |
| `superset_owner` | `analytics-postgres/superset` | Dueño del metadato de Superset | `SUPERSET_DB_PASSWORD` |
| Cuenta del pipeline | Superset | Sección 3: solo actualizar los datasets expuestos | `SUPERSET_PIPELINE_USERNAME`, `SUPERSET_PIPELINE_PASSWORD` |
| Administrador de Airflow | Airflow | Rol `Admin` (reservado al evaluador) | `AIRFLOW_ADMIN_USERNAME`, `AIRFLOW_ADMIN_PASSWORD` |
| Administrador de Superset | Superset | Rol `Admin` (reservado al evaluador) | `SUPERSET_ADMIN_USERNAME`, `SUPERSET_ADMIN_PASSWORD` |
| Cuentas de clínica | Superset | Sección 3 | `SUPERSET_CLINIC_USER_PASSWORD` (común, de prueba) |
| `superset` (usuario de conexión) | Spark Thrift Server | Usuario de sesión sin autenticación; la conexión no permite DML | — |

`analytics-postgres` revoca todo de `PUBLIC` en cada base: cada cuenta solo entra a la suya.

## 6. Secretos

- Todos los secretos llegan por variables de entorno desde `.env`, que Git ignora. `.env.example` tiene marcadores de desarrollo local para que la pila arranque sin pasos manuales; deben cambiarse en cualquier entorno compartido.
- Airflow recibe las conexiones como `AIRFLOW_CONN_*` en JSON y la URI de su metadato se construye desde el entorno al arrancar; Superset lee todo de `superset_config.py`, que a su vez lee el entorno; la contraseña del metastore se inyecta en `hive-site.xml` al arrancar el contenedor (con escape XML).
- `AnalyticsConfig` nunca muestra contraseñas en su `repr` y los logs no registran secretos.
- El repositorio no contiene credenciales reales, `.venv`, `node_modules` ni volúmenes de datos.

# Capa analítica de MediCitas

Capa OLAP por lotes sobre el OLTP multi-tenant de la Etapa 1: extracción incremental confiable desde PostgreSQL → transformaciones PySpark orquestadas por Airflow → warehouse dimensional en Parquet catalogado en Hive Metastore → Spark SQL por Spark Thrift Server → dashboard en Apache Superset con aislamiento por clínica. Todo se levanta con el mismo `docker compose up` del OLTP.

![Arquitectura de la capa analítica](etapa2-arquitectura.png)

## Empezar

| Documento | Contenido |
|---|---|
| [Operación](operations.md) | Requisitos, versiones, perfiles de memoria de 8 y 16 GB con recursos medidos, cómo levantar la pila, cargar el warehouse, operar el DAG, ejecutar pruebas y experimento, acceso del evaluador y limpieza |
| [Arquitectura](architecture.md) | Diagrama, recorrido de un registro, servicios, arranque, volúmenes, redes, organización del código y decisiones con sus alternativas |

## Diseño

| Documento | Contenido |
|---|---|
| [Extracción](extraction.md) | Esquema de extracción, datos excluidos, corte inicial e incremental por snapshot, formato y estados del lote, punto de control, fallas e idempotencia |
| [Transformación y modelo dimensional](dimensional-model.md) | Staging y reglas de calidad con cuarentena, esquema estrella y granularidad, claves, SCD2 de profesionales, aplicación por versión, particionamiento y ubicaciones Parquet, validaciones de integridad |
| [Diccionario de datos](data-dictionary.md) | Tablas de staging, cuarentena, dimensiones, hecho, vistas expuestas y tablas de control |
| [Protocolo de publicación y recuperación](publication-protocol.md) | Directorios inmutables, diario, compuerta, validación, intercambio de particiones, recuperación hacia adelante o atrás y recolección |
| [DAG de Airflow](dag.md) | Programación, tareas, parámetros y modos, fallas y reintentos, concurrencia, métricas y logs |
| [Indicadores y dashboard](indicators.md) | Fórmulas a–d, consultas Spark SQL versionadas, dashboard, filtros e invalidación de caché |
| [Aislamiento, privacidad y seguridad](security.md) | Exclusión de datos de pacientes, RLS por clínica en Superset, permisos, red, cuentas de servicio y secretos |

## Evidencia

| Documento o carpeta | Contenido |
|---|---|
| [Matriz requisito–prueba–evidencia](testing.md) | Generada desde los reportes JUnit: cada requisito del enunciado con sus pruebas, su resultado y su evidencia |
| [Informe de rendimiento](performance-report.md) | Experimento de poda de particiones: condiciones, datos y semilla, procedimiento, resultados, planes y limitaciones |
| [`evidence/junit/`](evidence/junit/) | Reportes JUnit de pytest (batería completa y CA1 tras reinicios) y de la suite Vitest de la Etapa 1 |
| [`evidence/logs/`](evidence/logs/) | Logs JSON de una corrida real con falla en la publicación, reintento y recuperación, con sus filas de control |
| [`analytics-plane/tests/expected/`](../../analytics-plane/tests/expected/) | Conjunto de control: derivación manual de cada resultado esperado y valores de los indicadores |
| [`analytics-plane/tests/fixtures/control/`](../../analytics-plane/tests/fixtures/control/) | Registros del conjunto de control y sus lotes crudos |
| [`metrics/results/olap-partition-pruning.json`](../../metrics/results/olap-partition-pruning.json) | Resultados crudos del experimento |

## Proyecto

| Documento | Contenido |
|---|---|
| [Cambios respecto de la Etapa 1](changes-from-stage-1.md) | Commit de la Etapa 1 y cambios aditivos sobre el OLTP, el compose y la configuración |
| [Riesgos y límites declarados](limitations.md) | Límites del diseño y de la implementación con su mitigación |
| [Declaración de uso de IA](ai-usage-declaration.md) | Herramientas, partes en que se usaron y verificaciones del grupo |

El código del plano analítico está en [`analytics-plane/`](../../analytics-plane/).

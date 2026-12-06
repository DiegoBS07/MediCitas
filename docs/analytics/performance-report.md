# Informe de rendimiento: optimización medida (E2-12)

> Mediciones del 2026-12-06 con el perfil por defecto de la pila (8 GB de RAM).
>
> Resultados crudos: [`metrics/results/olap-partition-pruning.json`](../../metrics/results/olap-partition-pruning.json) (corrida oficial, la del comando documentado) y [`metrics/results/olap-partition-pruning-run1.json`](../../metrics/results/olap-partition-pruning-run1.json) (corrida anterior con el mismo comando, usada para comparar la reproducción). Código: [`analytics-plane/benchmarks/`](../../analytics-plane/benchmarks/).

## 1. Resumen

Se mide la **poda de particiones** en una consulta de indicadores por periodo sobre el hecho `fact_appointment`, particionado por `scheduled_month`. Se compara contra una copia **no particionada** con los mismos datos y el mismo número de archivos. Las dos variantes devuelven exactamente el mismo resultado: el checksum SHA-256 es idéntico en todas las corridas de las tres variantes medidas.

| Medida (mediana de 5 corridas calientes) | Inicial | Optimizada | Mejora |
|---|---:|---:|---:|
| Bytes de entrada (métrica de Spark) | 6 051 792 B | 404 944 B | **14,9×** menos |
| Registros leídos | 475 130 | 40 724 | **11,7×** menos |
| Archivos leídos | 15 | 1 | 15× menos |
| Tiempo de CPU de los ejecutores | 232 ms | 73 ms | **3,2×** |
| Fase de ejecución (`collect`) | 0,223 s | 0,171 s | 1,30× |
| Tiempo total de la consulta | 0,276 s | 0,266 s | 1,04× |

La poda elimina el 93 % del trabajo de lectura y dos tercios del trabajo de los ejecutores. Ese resultado se repite en las dos corridas del experimento. Con este volumen, en cambio, el tiempo total de una consulta (≈0,27 s) lo dominan costos fijos que no dependen de los datos: análisis, planificación, programación de tareas y recolección del resultado. Por eso la ganancia de extremo a extremo es pequeña (1,04× en una corrida y 1,18× en la otra) y queda dentro de la dispersión de las mediciones. La conclusión se apoya en el plan y en las métricas de Spark, no solo en el reloj, como pide el enunciado.

## 2. Cuello de botella y elección

El uso principal del warehouse son consultas filtradas por un periodo: el dashboard y los indicadores a–d. Sin particionado, Spark tiene que abrir todos los archivos del hecho y leer todas sus filas para quedarse con un mes. El plan de la variante inicial lo muestra:

- `Location: InMemoryFileIndex […/fact_appointment_unpartitioned]`, sin `PartitionFilters`.
- `PushedFilters: [IsNotNull(scheduled_month), GreaterThanOrEqual(scheduled_month,2025-07), LessThanOrEqual(scheduled_month,2025-07)]`: el filtro sí baja al lector Parquet, pero no evita leer nada (sección 6).
- Métricas de Spark: 15 archivos y 475 130 registros leídos (todos los hechos) para devolver 40 724.

Se descartaron otras opciones: broadcast frente a sort-merge, porque Spark ya hace broadcast automático de las dimensiones; compactación de archivos, porque el pipeline reescribe particiones completas; y `cache()`, porque la medición quedaría dominada por la caché.

## 3. Variantes y consulta

La consulta es [`analytics-plane/benchmarks/sql/indicators_by_clinic.sql`](../../analytics-plane/benchmarks/sql/indicators_by_clinic.sql): por clínica, citas, reservadas, atendidas, ausentes, canceladas y reprogramadas, tasa de ausentismo, tasa de cancelación y anticipación promedio en horas. Son las mismas fórmulas de las consultas versionadas de `sql/indicators/`. El periodo es un mes, julio de 2025 (el mes central de los datos). Solo cambian la tabla y el predicado:

| Variante | Tabla | Predicado | Papel |
|---|---|---|---|
| **Inicial** | `medicitas_dw_perf.bench_fact_appointment_unpartitioned` (copia sin particionar) | `scheduled_month BETWEEN '2025-07' AND '2025-07'` | Línea base |
| **Optimizada** | `medicitas_dw_perf.fact_appointment` (particionada por `scheduled_month`) | `scheduled_month BETWEEN '2025-07' AND '2025-07'` | Mejora medida |
| **Diagnóstica** | `medicitas_dw_perf.fact_appointment` (particionada) | `scheduled_date_key BETWEEN 20250701 AND 20250731` | Control: la misma tabla filtrada por una columna que no es de partición |

La variante diagnóstica no es una tercera propuesta de optimización. Separa los dos mecanismos que podrían explicar la mejora: la poda de particiones en el plan y el salto de *row groups* por estadísticas de Parquet. Además, se parece a lo que hacían las consultas de los indicadores antes del cambio de la sección 9 y a lo que hace hoy el filtro de periodo de Superset.

**Construcción de la copia inicial** ([`copy_table.py`](../../analytics-plane/benchmarks/copy_table.py)). Se lee el hecho publicado, se reparte en tantos archivos como tiene el hecho (`repartition(15)`) y se registra como tabla Parquet externa en `lake/perf/benchmarks/`. Antes de medir se comprueba que las dos tablas tienen las mismas filas, con el conteo y la suma de `xxhash64` de cada fila: 475 130 filas y la misma huella `2543131240556475508334` en ambas.

## 4. Datos y volumen

| Parámetro | Valor |
|---|---|
| Generador | `medicitas_analytics.generators.performance` (PySpark) |
| Semilla | `20261206` |
| Citas generadas | 500 000 (10 clínicas, 12 meses desde 2025-01-01, 4 lotes) |
| Registros crudos | 592 567 (versiones intermedias, duplicados exactos y cambios SCD2 incluidos), generados en 14 s |
| Carga | Pipeline normal: una corrida del DAG `{"mode": "fixture", "env": "perf"}` (`benchmark_perf_load_20261206T185902`) en 2 min 16 s, con validación, staging, dimensiones, hechos y publicación |
| Hechos | 475 130 (las citas `held` y `released`, el 5 %, quedan fuera de alcance y no son hechos) |
| Particiones | 15 meses: 2025-01 a 2026-03. Las citas se crean en 12 meses, pero la anticipación de hasta 60 días y las reprogramaciones llevan las fechas de atención hasta marzo de 2026 |
| Tabla particionada | 15 archivos, 34 972 394 B (≈33,4 MiB) |
| Copia sin particionar | 15 archivos, 41 013 831 B (≈39,1 MiB) |
| Filas del mes consultado | 40 724 (8,6 % del hecho) |

**Justificación del tamaño.** 500 000 citas es el volumen por defecto del generador de rendimiento para el perfil de 8 GB de RAM. Ese es el perfil por defecto de la pila y con él se midió: la carga completa pasa por el pipeline real sin acercarse a los límites de memoria. El volumen alcanza para que cada partición mensual tenga decenas de miles de filas y el escaneo completo se vea en las métricas. En el perfil de 16 GB el generador admite 1–2 millones (sección 10).

**Por qué la copia ocupa un 17 % más.** En la tabla particionada cada archivo contiene un solo mes, así que sus columnas se comprimen mejor, y `scheduled_month` no se escribe en los archivos porque va en la ruta. En la copia, cada archivo mezcla todos los meses y guarda `scheduled_month` como columna. Esa diferencia es parte del efecto del particionado; la variante inicial no fue empeorada a propósito.

## 5. Condiciones y procedimiento

### 5.1 Hardware y software (registrados en el JSON)

| Elemento | Valor |
|---|---|
| CPU | Intel Core Ultra 9 285H; 16 CPU lógicas visibles para la VM de WSL2 |
| Memoria visible para la VM de WSL2 | 16 096 920 kB (≈15,4 GiB). El contenedor de medición no tiene límite de cgroup |
| Sistema | Windows 11 Home, Docker 29.10.1 con WSL2 (kernel `6.18.33.2-microsoft-standard-WSL2`) |
| Software | Python 3.11.16, Spark 3.5.10, Hive Metastore 3.1.3 |
| Spark | `local[2]`, driver de 1 GB (perfil de 8 GB), `shuffle.partitions=8`, AQE activo, `files.maxPartitionBytes=128 MB`, `hive.convertMetastoreParquet=true`, `hive.metastorePartitionPruning=true`, `parquet.filterPushdown=true`, poda dinámica de particiones activa, `autoBroadcastJoinThreshold=10 MB` |
| Estado de la pila | Todos los servicios OLTP y OLAP levantados y en reposo. El DAG `medicitas_olap_pipeline` estaba pausado y sin tareas en ejecución; el script lo comprueba por la API de Airflow antes de medir y se niega a medir si no se cumple |

### 5.2 Procedimiento ([`worker.py`](../../analytics-plane/benchmarks/worker.py), [`partition_pruning.py`](../../analytics-plane/benchmarks/partition_pruning.py))

1. **Datos constantes.** La primera ejecución genera y carga el conjunto y escribe un marcador con el perfil (`lake/perf/benchmarks/dataset.json`). Las siguientes lo reutilizan, así que todas las corridas leen los mismos archivos. Si se pide otro perfil sobre un espacio ya cargado, el script lo rechaza en vez de mezclar datos.
2. **Copia inicial** reconstruida en cada ejecución y comprobada por huella (sección 3).
3. **Un solo proceso de medición (una JVM).** Primero corre una sesión de **calentamiento** con una consulta ajena (`dim_date`), que se reporta aparte. Después, cada corrida usa una `SparkSession` y un `SparkContext` **nuevos**: no se arrastran datos en caché, listados de archivos ni el cliente del metastore de la corrida anterior.
4. **Orden.** Una corrida **fría** por variante (la primera de cada una, reportada aparte) y 5 rondas **calientes** cuyo orden rota en cada ronda: `inicial→optimizada→diagnóstica`, `optimizada→diagnóstica→inicial`, … Así ninguna variante queda siempre primera o última.
5. **Tiempos por fase** con `time.perf_counter`: análisis (`spark.sql`: parseo y consulta al metastore), planificación (`executedPlan`: optimización, poda de particiones y listado de archivos) y ejecución (`collect`: escaneo, agregación y entrega del resultado).
6. **Métricas de Spark** de la REST API de monitoreo (`/api/v1/applications/{id}/stages` y `/sql?details=true`): bytes y registros de entrada, tareas, tiempo de CPU de ejecutores, archivos y particiones leídos y tiempo de escaneo. La UI de Spark solo escucha dentro del contenedor y no publica ningún puerto.
7. **Plan** con `EXPLAIN FORMATTED`, capturado **después** de la consulta medida para que no la caliente.
8. **Equivalencia.** Para cada corrida se calcula el SHA-256 de las filas ordenadas, con los decimales redondeados a 6 cifras. Si alguna variante difiere, el script termina con código 1 y la comparación no es válida (E2-12).

### 5.3 Comando reproducible

```powershell
docker compose run --rm analytics-tests python -m benchmarks.partition_pruning --seed 20261206 --appointments 500000
```

Opciones: `--clinics`, `--months`, `--batches`, `--start` (perfil del generador), `--runs` (corridas calientes por variante, ≥3; 5 por defecto), `--period-from`/`--period-to` (meses `YYYY-MM`; por defecto, el mes central), `--output` y `--prepare-only` (solo genera y carga el conjunto). Con el espacio `perf` vacío, la primera ejecución tarda unos 3 minutos más por la carga. La prueba de aceptación [`test_ca8_partition_pruning_experiment.py`](../../analytics-plane/tests/acceptance/test_ca8_partition_pruning_experiment.py) ejecuta el mismo comando con `--runs 3` y comprueba la equivalencia, el número de corridas y la evidencia del plan (CA8).

## 6. Resultados (corrida oficial, 2026-12-06 19:22 UTC)

Calentamiento de la JVM: **2,955 s** para la primera consulta del proceso, unas 11 veces lo que tarda una consulta medida.

### 6.1 Tiempo total de la consulta (s)

| Variante | Fría | Mediana caliente | Media | Desv. estándar | CV | Mín–máx |
|---|---:|---:|---:|---:|---:|---:|
| Inicial | 0,838 | **0,276** | 0,296 | 0,057 | 19,4 % | 0,247–0,395 |
| Optimizada | 0,433 | **0,266** | 0,269 | 0,029 | 10,6 % | 0,227–0,302 |
| Diagnóstica | 0,364 | **0,259** | 0,256 | 0,017 | 6,5 % | 0,239–0,279 |

### 6.2 Fases (mediana caliente, s) y trabajo de Spark (mediana caliente)

| Variante | Análisis | Planificación | Ejecución | CPU de ejecutores | Escaneo |
|---|---:|---:|---:|---:|---:|
| Inicial | 0,044 | 0,010 | 0,223 | 232 ms (203–308) | 52 ms |
| Optimizada | 0,051 | 0,036 | 0,171 | 73 ms (65–94) | 3 ms |
| Diagnóstica | 0,039 | 0,009 | 0,209 | 128 ms (106–141) | 26 ms |

### 6.3 Volumen leído (idéntico en todas las corridas)

| Variante | Archivos | Particiones | Tamaño de los archivos abiertos | Bytes de entrada | Registros de entrada | Tareas |
|---|---:|---:|---:|---:|---:|---:|
| Inicial | 15 | — | 41,0 MB | 6 051 792 | 475 130 | 5 |
| Optimizada | 1 | 1 | 3,0 MB | 404 944 | 40 724 | 4 |
| Diagnóstica | 15 | 15 | 35,0 MB | 766 712 | 40 724 | 5 |

### 6.4 Razones inicial/optimizada

| Medida | Razón |
|---|---:|
| Bytes de entrada | 14,94× |
| CPU de ejecutores (mediana caliente) | 3,18× |
| Fase de ejecución (mediana caliente) | 1,30× |
| Tiempo total (mediana caliente) | 1,04× |
| Tiempo total (corrida fría) | 1,93×, no comparable: ver sección 7 |

### 6.5 Equivalencia

Las 18 corridas (3 variantes × 6) producen el checksum `33ceec6ae69a7169d0d643404493681a48501f4d5b639a8f8a38ab98e6810f7d`: 10 filas, una por clínica, con entre 3 949 y 4 135 citas, que suman las 40 724 del mes. El resultado completo está en `equivalence.result` del JSON.

## 7. Interpretación

### 7.1 El plan

| Variante | `Location` | `PartitionFilters` | `PushedFilters` |
|---|---|---|---|
| Inicial | `InMemoryFileIndex […/fact_appointment_unpartitioned]` | — | rango sobre `scheduled_month` |
| Optimizada | `InMemoryFileIndex […/fact_appointment/scheduled_month=2025-07/pub=pub-20261206T190003Z-3681d117]` | `isnotnull(scheduled_month), scheduled_month >= 2025-07, scheduled_month <= 2025-07` | — |
| Diagnóstica | `CatalogFileIndex […/fact_appointment]` | — | rango sobre `scheduled_date_key` |

- **Optimizada.** El filtro sobre la columna de partición se resuelve **al planificar**. Spark pide al metastore solo las particiones que cumplen el predicado (`metastorePartitionPruning`) y lista una sola carpeta: la publicación vigente de julio, con la ubicación que fijó el protocolo de publicación. El escaneo no ve los otros 14 meses. Por eso la planificación cuesta unos 26 ms más que en la inicial (consulta de particiones y listado de su carpeta), pero la ejecución lee 1 archivo en vez de 15.
- **Inicial.** El filtro baja al lector Parquet (`PushedFilters`), pero cada *row group* de la copia contiene todos los meses, porque `repartition` reparte las filas sin agruparlas. Las estadísticas mín/máx de cada *row group* cubren de 2025-01 a 2026-03 y ninguno se puede saltar: se leen las 475 130 filas y se filtran en memoria.
- **Diagnóstica.** Sin predicado sobre la partición no hay poda: se listan y abren los 15 archivos. Sin embargo, como cada archivo contiene un solo mes, los rangos de `scheduled_date_key` de sus *row groups* no se solapan y el lector Parquet salta los de los otros 14 meses: lee 40 724 registros, los mismos que la optimizada. Le queda el costo de abrir y leer el pie de 15 archivos y de programar más tareas, y por eso su CPU de ejecutores (128 ms) queda entre la de la inicial (232 ms) y la de la optimizada (73 ms).

La diagnóstica muestra que la mejora tiene dos partes. Agrupar las filas por mes en archivos separados hace eficaz el salto por estadísticas, aunque la consulta no filtre por la partición. El predicado sobre la columna de partición elimina además la apertura de los archivos que no hacen falta y es el único mecanismo que no depende de cómo estén ordenadas las filas dentro de cada archivo.

### 7.2 Por qué el tiempo total casi no cambia

En la variante inicial la fase de ejecución dura ≈0,22 s, pero el escaneo es solo 52 ms de CPU. El resto es costo fijo: crear el *job* y sus etapas, el intercambio (*shuffle*) de la agregación con AQE, la etapa final y la entrega de 10 filas al driver. A eso se suman ≈50 ms de análisis y planificación. La poda elimina casi todo el escaneo (de 52 a 3 ms) y la mayor parte de la CPU de ejecutores (159 ms menos). Con dos núcleos (`local[2]`) eso equivale a unos 50–80 ms de reloj, de los que hay que restar los ≈26 ms extra de planificación. Lo que queda (≈0,01–0,05 s) es del orden de la desviación estándar de las corridas.

Esta proporción depende del volumen. El costo de escanear crece con los datos y el costo fijo no, así que con más meses o más citas por mes la ganancia de extremo a extremo debería crecer. En cambio, los bytes de entrada y la CPU de ejecutores ya muestran el efecto con este tamaño. Es una expectativa razonada que no se midió (sección 10).

## 8. Cachés, calentamiento y dispersión

### 8.1 Calentamiento de la JVM

La primera consulta de un proceso nuevo tarda 2,96–3,41 s: carga de clases de Spark y de Hive, inicio del cliente del metastore y JIT. Eso es más de diez veces una consulta medida. El diseño mide todo dentro de una JVM ya calentada y reporta el calentamiento aparte.

Este punto se aprendió en una primera versión del script, que no se conserva: lanzaba un proceso por corrida y cada tiempo incluía el arranque de la JVM. La razón inicial/optimizada salió 0,97×, es decir, ruido del arranque, no de la consulta.

### 8.2 Corridas frías frente a calientes

Con sesión nueva, la corrida fría paga además el código generado y las rutas del lector Parquet que la consulta de calentamiento (`dim_date`, otra forma de datos) no ejercitó. Se nota en la CPU de ejecutores de la primera corrida: 599 ms en la inicial fría frente a 232 ms de mediana caliente.

Las corridas frías se ejecutan siempre en el mismo orden (inicial, optimizada, diagnóstica), así que la inicial fría absorbe ese costo de primera vez. Por eso la razón en frío (1,77–1,93×) **no es una comparación controlada**. La prueba es que la diagnóstica fría (0,36–0,45 s) sale más rápida que la optimizada fría (0,43–0,51 s) aunque hace más trabajo. Las conclusiones se toman de las corridas calientes, cuyo orden rota, y de las métricas de volumen, que no dependen del orden.

### 8.3 Cachés de Spark

Cada corrida crea una `SparkSession` y un `SparkContext` nuevos. No hay `cache()`/`persist()`, ni caché de listados de archivos o de metadatos de particiones de una corrida a otra, ni broadcast reutilizado. Lo que sí sigue activo entre corridas es el servicio del Hive Metastore (su proceso y sus conexiones a PostgreSQL), y eso afecta igual a las tres variantes en las fases de análisis y planificación.

### 8.4 Caché de páginas del sistema operativo

Los 30 archivos (≈76 MB entre las dos tablas) caben en la caché de páginas de la VM de WSL2. Después de la primera lectura se sirven desde memoria, así que el experimento mide sobre todo CPU (descompresión, decodificación y filtrado) y no E/S de disco. Vaciar esa caché (`/proc/sys/vm/drop_caches`) requiere privilegios sobre la VM que el contenedor no tiene, y no se hizo. Para que todas las variantes compartan esa condición, las corridas frías se ejecutan después de la construcción de la copia (que lee toda la tabla particionada y escribe toda la copia) y las rondas calientes alternan el orden. Con disco frío, leer 15 veces menos bytes debería ahorrar bastante más tiempo del que se ve aquí.

### 8.5 Dispersión

El coeficiente de variación de las corridas calientes va de 6,5 % a 19,4 % (de 8,1 % a 12,0 % en la corrida anterior). En la corrida oficial, el valor más alto de la variante inicial (0,395 s) es su primera corrida caliente, que fue la primera de su ronda justo después de las frías. Sin ese valor su desviación baja de 0,057 a 0,017 s. Por eso se reporta la **mediana**, que resiste ese tipo de valores, junto con la media, la desviación y el rango. Los rangos de la inicial y la optimizada se solapan en la corrida oficial y casi no se tocan en la anterior. La diferencia de tiempo total no es robusta con este volumen; las de bytes, registros y CPU de ejecutores sí lo son.

### 8.6 Reproducción

| Medida | Corrida anterior (19:18 UTC) | Corrida oficial (19:22 UTC) |
|---|---:|---:|
| Checksum (las 3 variantes) | `33ceec6a…` | `33ceec6a…` |
| Bytes y registros de entrada, archivos | idénticos | idénticos |
| Calentamiento de la JVM | 3,407 s | 2,955 s |
| Mediana caliente inicial / optimizada / diagnóstica | 0,339 / 0,286 / 0,314 s | 0,276 / 0,266 / 0,259 s |
| CPU de ejecutores inicial / optimizada / diagnóstica | 271 / 84 / 148 ms | 232 / 73 / 128 ms |
| Razón de CPU de ejecutores | 3,23× | 3,18× |
| Razón de la fase de ejecución | 1,34× | 1,30× |
| Razón del tiempo total | 1,18× | 1,04× |

Las dos corridas usan el mismo comando y los mismos datos. Las medidas del trabajo de Spark se reproducen: el volumen es idéntico y la razón de CPU difiere en 1,5 %. El tiempo de reloj varía de una ejecución a otra en todas las variantes por igual. La prueba CA8 hizo una tercera ejecución con `--runs 3` y también obtuvo resultados equivalentes ([evidencia](evidence/junit/pytest-all.xml)).

## 9. Hallazgo aplicado: poda en las consultas de los indicadores

**Hallazgo.** Las consultas versionadas de [`analytics-plane/sql/indicators/`](../../analytics-plane/sql/indicators/) filtraban solo con `scheduled_date BETWEEN :period_from AND :period_to` sobre `v_appointment_analytics`. `scheduled_date` sale del join con `dim_date`, no de la columna de partición. El nodo de escaneo del hecho en `EXPLAIN FORMATTED` de la vista (espacio `perf`, julio de 2025) lo muestra:

```text
-- Solo el filtro por fecha
SELECT count(*) FROM medicitas_dw_perf.v_appointment_analytics
WHERE scheduled_date BETWEEN DATE'2025-07-01' AND DATE'2025-07-31'

(1) Scan parquet spark_catalog.medicitas_dw_perf.fact_appointment
Location: CatalogFileIndex [file:/opt/medicitas/lake/perf/warehouse/fact_appointment]
PartitionFilters: [Subquery subquery#15, [id=#131]]

-- El mismo filtro y el predicado redundante sobre la columna de partición
SELECT count(*) FROM medicitas_dw_perf.v_appointment_analytics
WHERE scheduled_date BETWEEN DATE'2025-07-01' AND DATE'2025-07-31'
  AND scheduled_month BETWEEN '2025-07' AND '2025-07'

(1) Scan parquet spark_catalog.medicitas_dw_perf.fact_appointment
Location: InMemoryFileIndex [file:/opt/medicitas/lake/perf/warehouse/fact_appointment/scheduled_month=2025-07/pub=pub-20261206T190003Z-3681d117]
PartitionFilters: [isnotnull(scheduled_month#91), (scheduled_month#91 >= 2025-07), (scheduled_month#91 <= 2025-07), Subquery subquery#177, [id=#330]]
```

Con solo la fecha, `PartitionFilters` contiene únicamente la subconsulta de la compuerta de publicación (`sql/ddl/30_views.sql`) y el índice es el de la tabla completa: **se leían las 15 particiones**. Con el predicado sobre `scheduled_month`, el escaneo baja a la carpeta del mes, como en la variante optimizada.

**Cambio aplicado.** Las cuatro consultas añaden:

```sql
AND scheduled_month BETWEEN date_format(:period_from, 'yyyy-MM') AND date_format(:period_to, 'yyyy-MM')
```

El predicado no cambia el resultado. `scheduled_month` y `scheduled_date` se derivan del mismo instante en la hora local de la clínica (`local_month` y `local_date_key` de `normalization.py`), así que todo día del rango cae en uno de esos meses. Spark resuelve `date_format` de un literal al optimizar, y el filtro llega al escaneo del hecho como `PartitionFilters`. Lo comprueban dos pruebas:
- `test_indicator_queries_read_only_the_partitions_of_the_period` (CA6, E2-12) explica las cuatro consultas en el Thrift Server: el escaneo del hecho tiene `PartitionFilters` sobre `scheduled_month` y nunca lista la tabla completa;
- `test_every_indicator_also_filters_the_partition_column` (unitaria) revisa el SQL renderizado.

Los valores de CA3, CA5, CA6 y de las pruebas del dashboard no cambian. La variante diagnóstica da una estimación del efecto: con el predicado por fecha y sin poda, la CPU de ejecutores es un 75 % mayor que con poda (128 frente a 73 ms). Sobre la vista completa, que además une dimensiones, la diferencia no se midió.

**Superset no cambia.** El filtro nativo "Periodo de atención programada" del tablero filtra por `scheduled_date` (`main_dttm_col`). Añadirle el predicado del mes automáticamente requiere plantillas Jinja en un dataset virtual, y la configuración de Superset las mantiene desactivadas (`ENABLE_TEMPLATE_PROCESSING: False` en `analytics-plane/docker/conf/superset_config.py`) para que una cuenta de clínica no pueda inyectar SQL. Se prefirió conservar esa garantía: los gráficos del tablero siguen leyendo todas las particiones (sección 10).

## 10. Limitaciones

- **Volumen pequeño frente a los costos fijos.** Con 475 130 hechos (≈35 MB) la consulta tarda ≈0,27 s y el costo fijo domina el tiempo total. La mejora se demuestra en el plan y en las métricas de Spark, no en el reloj.
- **Perfil de 8 GB frente al de 16 GB.** Se midió solo el perfil por defecto (`local[2]`, driver de 1 GB) en una máquina con ≈15,4 GiB visibles. El perfil de 16 GB (`local[4]`, driver de 2 GB) y los volúmenes de 1–2 millones de citas que admite el generador no se midieron. Con más núcleos el escaneo completo se reparte mejor y con más datos crece. No se afirma cuál de los dos efectos domina.
- **La caché de páginas del SO no se vacía** (sección 8.4): se mide CPU, no E/S de disco.
- **Corridas frías en orden fijo** (sección 8.2): la comparación en frío no es controlada y no se usa para concluir.
- **Pila completa en reposo durante la medición.** Los demás contenedores (OLTP, Superset, Airflow) seguían activos aunque en reposo, con el DAG pausado. Sus procesos de fondo explican parte de la dispersión.
- **Una sola consulta y un solo periodo.** Un periodo de un mes es el caso más favorable para la poda (1 de 15 particiones). Para un año completo la ventaja se reduce en proporción; se puede medir con `--period-from`/`--period-to`.
- **Se mide la transformación y la consulta, no la extracción**: el conjunto se genera directamente como lotes crudos.
- **El tablero de Superset no poda particiones** (sección 9): su filtro de periodo es por fecha y las plantillas Jinja, necesarias para añadirle el predicado del mes, están desactivadas. Con el volumen de `main` (miles de citas) el efecto no se nota; con volúmenes como el de `perf`, cada gráfico lee todas las particiones.
- **Ruta de Spark directa, no la del Thrift Server.** Se mide en una sesión Spark propia; Superset pasa además por el Thrift Server, con su red y su sesión compartida.

## 11. Archivos

| Archivo | Contenido |
|---|---|
| `analytics-plane/benchmarks/partition_pruning.py` | Orquestador y línea de comandos: conjunto, copia, medición, resumen y JSON |
| `analytics-plane/benchmarks/worker.py` | Proceso de medición: calentamiento, sesión nueva por corrida, fases, métricas, plan y checksum |
| `analytics-plane/benchmarks/config.py` | Variantes, periodo, predicados y orden rotado de las corridas |
| `analytics-plane/benchmarks/dataset.py`, `airflow_api.py` | Generación y carga del conjunto con el DAG, comprobación del DAG pausado |
| `analytics-plane/benchmarks/copy_table.py` | Copia no particionada y huella de igualdad |
| `analytics-plane/benchmarks/spark_metrics.py`, `analysis.py`, `environment.py` | REST API de Spark, lectura del plan, checksum, estadísticas y entorno |
| `analytics-plane/benchmarks/sql/indicators_by_clinic.sql` | Consulta medida |
| `analytics-plane/tests/unit/test_partition_pruning_benchmark.py` | Pruebas unitarias del script (E2-12) |
| `analytics-plane/tests/acceptance/test_ca8_partition_pruning_experiment.py` | Reproducción con el comando documentado (CA8, E2-12) |
| `metrics/results/olap-partition-pruning.json`, `olap-partition-pruning-run1.json` | Resultados crudos de las dos corridas |
| `analytics-plane/sql/indicators/*.sql` | Consultas de los indicadores con el predicado redundante sobre `scheduled_month` (sección 9) |

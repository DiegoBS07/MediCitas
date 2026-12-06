# Protocolo de publicación y recuperación

Una carga nunca es visible a medias. Cada publicación escribe directorios nuevos, se valida completa, se hace visible con cambios de `LOCATION` en el Hive Metastore registrados uno por uno en un diario, con una **compuerta** cerrada mientras dura, y se termina o se deshace de forma determinista si algo se interrumpe.

Código: `analytics-plane/etl/src/medicitas_analytics/application/publication/` (`validate_publication.py`, `protocol.py`, `publish.py`, `recover.py`, `gc.py`, `gate.py`), la fachada del metastore `infrastructure/catalog/metastore.py` y el diario `infrastructure/control/publications.py`. Vistas: `analytics-plane/sql/ddl/30_views.sql`; compuerta: `01_gate.sql`.

## 1. Piezas

| Pieza | Dónde | Papel |
|---|---|---|
| Directorios inmutables | `warehouse/<tabla>/pub=<id>/` y `warehouse/fact_appointment/scheduled_month=M/pub=<id>/` | Cada publicación escribe solo directorios propios. Un directorio publicado nunca se modifica |
| Catálogo | Hive Metastore | La `LOCATION` de cada tabla no particionada y de cada partición del hecho decide qué se lee. Cambiarla es atómico en el metastore |
| Diario | `publication` y `publication_partition` en `analytics_control` | Estado de la publicación y una entrada por tabla o partición con `old_location`, `new_location` y su estado |
| Compuerta | `medicitas_meta.publication_gate` | `OPEN` o `LOCKED`. Todas las vistas expuestas la comprueban |
| Lotes | `warehouse_apply` | Pasan a `PUBLISHED` en la misma transacción que completa el diario |

## 2. Estados de una publicación

```
PLANNED ─► STAGED ─► VALIDATED ─► LOCKED ─► SWAPPING ─► COMPLETED
   │         │           │
   │         │           └─► FAILED        (no pasó la validación; nada visible cambió)
   └─────────┴─► ROLLED_BACK                (interrumpida antes de validar; recover la deshace)
```

| Estado | Significa |
|---|---|
| `PLANNED` | Construcción en curso (dimensiones) |
| `STAGED` | Dimensiones y meses afectados escritos en `pub=<id>`, con sus entradas `PENDING` en el diario |
| `VALIDATED` | Validada tal como quedará expuesta; las tablas meta también escritas |
| `LOCKED` | Compuerta cerrada, todavía sin swaps |
| `SWAPPING` | Algunas entradas ya `SWAPPED` |
| `COMPLETED` | Todas las entradas aplicadas; lotes `PUBLISHED` |

## 3. Compuerta

`publication_gate` es una tabla Parquet externa cuya `LOCATION` es uno de dos directorios fijos, `meta/gate/open/` (una fila `OPEN`) o `meta/gate/locked/` (una fila `LOCKED`). Cerrar o abrir es **un** `ALTER TABLE … SET LOCATION` seguido de `REFRESH TABLE`: no se escribe ningún archivo, así que la compuerta nunca queda vacía ni a medio escribir. El estado se lee de la ubicación en el catálogo.

Cada vista expuesta une la compuerta de dos formas:

```sql
FROM … CROSS JOIN medicitas_meta.publication_gate g
WHERE CASE WHEN g.state = 'OPEN' THEN TRUE
           ELSE raise_error('Capa analítica en publicación o recuperación; intente más tarde') END
  AND (SELECT CASE WHEN gs.state = 'OPEN' THEN TRUE
                   ELSE raise_error('Capa analítica en publicación o recuperación; intente más tarde') END
       FROM medicitas_meta.publication_gate gs)
```

La condición del `CROSS JOIN` sola no basta: cuando alguna tabla del join está vacía, Spark elimina el join al optimizar y la vista devolvía 0 filas con la compuerta cerrada (comprobado en el Thrift Server). La subconsulta escalar se evalúa siempre. Con la compuerta cerrada, cualquier consulta (Superset, beeline, indicadores) falla con ese mensaje en lugar de devolver datos parciales, y Superset no cachea el error.

El Thrift Server corre con `spark.sql.hive.thriftServer.singleSession=true` y `spark.sql.metadataCacheTTLSeconds=10`. Sin la sesión única, una conexión reutilizada del pool de Superset nunca veía el cambio de `LOCATION` de la compuerta ni de una dimensión, ni siquiera tras un `REFRESH TABLE` desde otra sesión; con ella, el `REFRESH TABLE` del pipeline invalida la caché de todas las conexiones. El TTL acota cualquier caso que el `REFRESH` no cubra. Por la sesión compartida, todo el SQL usa nombres calificados (`medicitas_dw.…`).

## 4. Pasos

### 4.1 Validar (`STAGED` → `VALIDATED` o `FAILED`)

Primero se escriben `meta.load_status` (una fila por clínica real con la publicación y el instante) y `meta.pipeline_runs` (historial + la corrida actual) en `meta/<tabla>/pub=<id>/`, con sus entradas `PENDING`. Así, cualquier roll-forward posterior tiene todos sus directorios completos. Después se valida todo lo que quedará expuesto ([validaciones de integridad](dimensional-model.md#6-validaciones-de-integridad)). Si algo falla: `FAILED` con el motivo, nada visible cambió y los lotes siguen `STAGED` (es un error de datos: la tarea no se reintenta).

### 4.2 Publicar (`VALIDATED` → `LOCKED` → `SWAPPING` → `COMPLETED`)

El DAG lo ejecuta en cuatro tareas, cada una idempotente:

| Tarea | Acción |
|---|---|
| `lock_gate` | Compuerta → `LOCKED`; publicación → `LOCKED` |
| `spark_publish` | Por cada entrada `PENDING`: tabla → `SET LOCATION`; partición existente → `PARTITION … SET LOCATION`; partición nueva → `ADD PARTITION … LOCATION`; inmediatamente después, la entrada → `SWAPPED` |
| `refresh_thrift_metadata` | `REFRESH TABLE` de cada tabla tocada |
| `unlock_gate` | Diario `COMPLETED` y lotes `PUBLISHED` en **una** transacción; después compuerta → `OPEN` |

Estas tareas no arrancan Spark: ejecutan los `ALTER TABLE` y `REFRESH TABLE` por el propio Thrift Server (la sesión por la que consulta Superset), así su caché queda invalidada en el acto. Repetir cualquiera sobre una publicación ya avanzada no hace nada; `swap` con la compuerta abierta y `unlock` con entradas pendientes se rechazan.

### 4.3 Recuperar (primera tarea de cada corrida)

`recover_pending_publication` corre antes que todo lo demás:

| Estado encontrado | Acción |
|---|---|
| `VALIDATED`, `LOCKED`, `SWAPPING` | **Roll-forward**: aplica solo las entradas `PENDING` (nunca rehace las `SWAPPED`), `REFRESH`, completa y abre la compuerta |
| `PLANNED`, `STAGED` | **Roll-back**: cada entrada `SWAPPED` vuelve a su `old_location` o se borra la partición que se agregó (`old_location` nulo); todo → `ROLLED_BACK`. Los lotes siguen `STAGED` para la corrida siguiente |
| Compuerta `LOCKED` sin publicación pendiente | La abre (por ejemplo, una caída entre `COMPLETED` y la apertura) |

La recuperación es idempotente: ejecutarla dos veces no cambia nada. No corre si otra corrida viva tiene el lease del espacio, porque recuperar una publicación en curso la corrompería.

### 4.4 Recolección de directorios (`gc_publications`)

Por tabla y por partición conserva lo que el metastore referencia, lo que una publicación sin terminar puede necesitar (sus ubicaciones viejas y nuevas) y las **últimas 3** publicaciones `COMPLETED`. Borra el resto: publicaciones revertidas o fallidas y huérfanos de construcciones interrumpidas. `pub=initial` nunca se borra. Tiene `--dry-run`.

## 5. Garantías

| Situación | Lo que ve un usuario |
|---|---|
| Publicación normal | Los datos anteriores hasta `lock_gate`; el mensaje de la compuerta durante los swaps (segundos); los datos nuevos completos después |
| Falla después de *k* swaps (`publish.after_k_swaps:K`) | El mensaje de la compuerta hasta que la recuperación (el reintento de la tarea o la corrida siguiente) termina; después, la publicación completa. Nunca una mezcla de particiones viejas y nuevas |
| Falla antes de abrir la compuerta (`publish.before_unlock`) | El mensaje de la compuerta hasta la recuperación, que completa y abre |
| Falla antes de validar | Los datos anteriores, sin interrupción; la publicación queda `ROLLED_BACK` |
| Validación fallida | Los datos anteriores; la publicación queda `FAILED` y la corrida falla visiblemente |
| Reinicio de Hive Metastore, Thrift Server o Superset | Las tablas siguen registradas con sus ubicaciones (catálogo en PostgreSQL, datos en el volumen) y se consultan desde sesiones nuevas (CA1) |

**Límite declarado.** Antes de la primera publicación, el hecho no tiene ninguna partición registrada; Spark sabe al planificar que está vacío y descarta la consulta entera, incluida la subconsulta de la compuerta. En ese único estado `v_appointment_analytics` devuelve 0 filas en lugar del error, y esas 0 filas son exactamente el estado anterior (nada publicado). `v_load_status` y `v_pipeline_operations` sí fallan con la compuerta cerrada aunque estén vacías.

## 6. Pruebas y evidencia

- `tests/unit/test_publication_protocol.py`: orden compuerta/swaps, falla tras *k* swaps y roll-forward, falla antes de abrir, roll-back exacto, publicación repetida sin efecto, los cuatro pasos del DAG equivalentes a una publicación completa.
- `tests/unit/test_publication_checks.py`, `tests/unit/test_publication_gc.py`: validaciones y recolección.
- `tests/integration/test_publication.py`: con jobs reales en el espacio `test`, cancelación real + incremental con falla tras 3 swaps → las tres vistas fallan con el mensaje de la compuerta y el diario queda `SWAPPING`; `recover` → `COMPLETED` y solo cambia la cita cancelada.
- `docs/analytics/evidence/logs/publish-interrupted-recovered.jsonl`: logs JSON, por tarea e intento, de una corrida real `reprocess` en `test` con `fault_point=publish.after_k_swaps:1`. El primer intento de `spark_publish` intercambia `dim_clinic` y sale con 1; el segundo retoma desde el diario los intercambios pendientes y termina. `publish-interrupted-recovered-control.jsonl` tiene sus filas de `run_metrics`, `publication` y `publication_partition` (todas `SWAPPED`, publicación `COMPLETED`).

## 7. Comandos

```
python -m medicitas_analytics.jobs.publish [--env …] [--step lock|swap|refresh|unlock|all] [--fault-point publish.after_k_swaps:K|publish.before_unlock]
python -m medicitas_analytics.jobs.recover [--env …]
python -m medicitas_analytics.jobs.gc_publications [--env …] [--keep 3] [--dry-run]
```

Con `--step all` (el valor por defecto), `publish` hace los cuatro pasos seguidos. La validación es un job de Spark: `spark-submit … jobs/validate_publication.py [--env …] [--publication-id <id>]`.

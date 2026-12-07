# Publication and recovery protocol

A load is never half visible. Each publication writes new directories, is validated in full, becomes visible through `LOCATION` changes in the Hive Metastore recorded one by one in a journal, with a **gate** closed while it lasts, and is finished or undone deterministically if something is interrupted.

Code: `analytics-plane/etl/src/medicitas_analytics/application/publication/` (`validate_publication.py`, `protocol.py`, `publish.py`, `recover.py`, `gc.py`, `gate.py`), the metastore facade `infrastructure/catalog/metastore.py` and the journal `infrastructure/control/publications.py`. Views: `analytics-plane/sql/ddl/30_views.sql`; gate: `01_gate.sql`.

## 1. Pieces

| Piece | Where | Role |
|---|---|---|
| Immutable directories | `warehouse/<table>/pub=<id>/` and `warehouse/fact_appointment/scheduled_month=M/pub=<id>/` | Each publication writes only its own directories. A published directory is never modified |
| Catalog | Hive Metastore | The `LOCATION` of each non-partitioned table and of each partition of the fact decides what is read. Changing it is atomic in the metastore |
| Journal | `publication` and `publication_partition` in `analytics_control` | State of the publication and one entry per table or partition with `old_location`, `new_location` and its status |
| Gate | `medicitas_meta.publication_gate` | `OPEN` or `LOCKED`. Every exposed view checks it |
| Batches | `warehouse_apply` | They become `PUBLISHED` in the same transaction that completes the journal |

## 2. States of a publication

```
PLANNED ─► STAGED ─► VALIDATED ─► LOCKED ─► SWAPPING ─► COMPLETED
   │         │           │
   │         │           └─► FAILED        (did not pass validation; nothing visible changed)
   └─────────┴─► ROLLED_BACK                (interrupted before validation; recover undoes it)
```

| State | Meaning |
|---|---|
| `PLANNED` | Build in progress (dimensions) |
| `STAGED` | Dimensions and affected months written to `pub=<id>`, with their `PENDING` entries in the journal |
| `VALIDATED` | Validated exactly as it will be exposed; the meta tables also written |
| `LOCKED` | Gate closed, still no swaps |
| `SWAPPING` | Some entries already `SWAPPED` |
| `COMPLETED` | Every entry applied; batches `PUBLISHED` |

## 3. Gate

`publication_gate` is an external Parquet table whose `LOCATION` is one of two fixed directories, `meta/gate/open/` (one `OPEN` row) or `meta/gate/locked/` (one `LOCKED` row). Closing or opening is **one** `ALTER TABLE … SET LOCATION` followed by `REFRESH TABLE`: no file is written, so the gate is never empty or half written. The state is read from the location in the catalog.

Each exposed view joins the gate in two ways:

```sql
FROM … CROSS JOIN medicitas_meta.publication_gate g
WHERE CASE WHEN g.state = 'OPEN' THEN TRUE
           ELSE raise_error('Capa analítica en publicación o recuperación; intente más tarde') END
  AND (SELECT CASE WHEN gs.state = 'OPEN' THEN TRUE
                   ELSE raise_error('Capa analítica en publicación o recuperación; intente más tarde') END
       FROM medicitas_meta.publication_gate gs)
```

The `CROSS JOIN` condition alone is not enough: when some table of the join is empty, Spark removes the join during optimization and the view returned 0 rows with the gate closed (verified on the Thrift Server). The scalar subquery is always evaluated. With the gate closed, any query (Superset, beeline, indicators) fails with that message ("analytics layer being published or recovered; try again later", in Spanish because users see it) instead of returning partial data, and Superset does not cache the error.

The Thrift Server runs with `spark.sql.hive.thriftServer.singleSession=true` and `spark.sql.metadataCacheTTLSeconds=10`. Without the single session, a reused connection from Superset's pool never saw the `LOCATION` change of the gate or of a dimension, not even after a `REFRESH TABLE` from another session; with it, the pipeline's `REFRESH TABLE` invalidates the cache of every connection. The TTL bounds any case the `REFRESH` does not cover. Because of the shared session, all SQL uses qualified names (`medicitas_dw.…`).

## 4. Steps

### 4.1 Validate (`STAGED` → `VALIDATED` or `FAILED`)

First, `meta.load_status` (one row per real clinic with the publication and the instant) and `meta.pipeline_runs` (history + the current run) are written to `meta/<table>/pub=<id>/`, with their `PENDING` entries. That way, any later roll-forward has all its directories complete. Then everything that will be exposed is validated ([integrity validations](dimensional-model.md#6-integrity-validations)). If something fails: `FAILED` with the reason, nothing visible changed and the batches stay `STAGED` (it is a data error: the task is not retried).

### 4.2 Publish (`VALIDATED` → `LOCKED` → `SWAPPING` → `COMPLETED`)

The DAG runs it in four tasks, each idempotent:

| Task | Action |
|---|---|
| `lock_gate` | Gate → `LOCKED`; publication → `LOCKED` |
| `spark_publish` | For each `PENDING` entry: table → `SET LOCATION`; existing partition → `PARTITION … SET LOCATION`; new partition → `ADD PARTITION … LOCATION`; immediately afterwards, the entry → `SWAPPED` |
| `refresh_thrift_metadata` | `REFRESH TABLE` of every touched table |
| `unlock_gate` | Journal `COMPLETED` and batches `PUBLISHED` in **one** transaction; then gate → `OPEN` |

These tasks do not start Spark: they run the `ALTER TABLE` and `REFRESH TABLE` statements through the Thrift Server itself (the session Superset queries through), so its cache is invalidated on the spot. Repeating any of them on an already advanced publication does nothing; `swap` with the gate open and `unlock` with pending entries are refused.

### 4.3 Recovery (first task of every run)

`recover_pending_publication` runs before everything else:

| State found | Action |
|---|---|
| `VALIDATED`, `LOCKED`, `SWAPPING` | **Roll-forward**: applies only the `PENDING` entries (never redoes the `SWAPPED` ones), `REFRESH`, completes and opens the gate |
| `PLANNED`, `STAGED` | **Roll-back**: each `SWAPPED` entry goes back to its `old_location`, or the partition that was added is dropped (`old_location` null); everything → `ROLLED_BACK`. The batches stay `STAGED` for the next run |
| Gate `LOCKED` without a pending publication | Opens it (for example, a crash between `COMPLETED` and the opening) |

Recovery is idempotent: running it twice changes nothing. It does not run if another live run holds the space's lease, because recovering a publication in progress would corrupt it.

### 4.4 Directory collection (`gc_publications`)

Per table and per partition, it keeps what the metastore references, what an unfinished publication may need (its old and new locations) and the **last 3** `COMPLETED` publications. It deletes the rest: rolled-back or failed publications and orphans of interrupted builds. `pub=initial` is never deleted. It has `--dry-run`.

## 5. Guarantees

| Situation | What a user sees |
|---|---|
| Normal publication | The previous data until `lock_gate`; the gate's message during the swaps (seconds); the new, complete data afterwards |
| Failure after *k* swaps (`publish.after_k_swaps:K`) | The gate's message until recovery (the task's retry or the next run) finishes; afterwards, the complete publication. Never a mix of old and new partitions |
| Failure before opening the gate (`publish.before_unlock`) | The gate's message until recovery, which completes and opens |
| Failure before validation | The previous data, without interruption; the publication ends `ROLLED_BACK` |
| Failed validation | The previous data; the publication ends `FAILED` and the run fails visibly |
| Restart of Hive Metastore, Thrift Server or Superset | The tables stay registered with their locations (catalog in PostgreSQL, data in the volume) and are queried from new sessions (CA1) |

**Declared limitation.** Before the first publication, the fact has no registered partition; Spark knows at planning time that it is empty and discards the whole query, including the gate's subquery. In that single state `v_appointment_analytics` returns 0 rows instead of the error, and those 0 rows are exactly the previous state (nothing published). `v_load_status` and `v_pipeline_operations` do fail with the gate closed even when empty.

## 6. Tests and evidence

- `tests/unit/test_publication_protocol.py`: gate/swap order, failure after *k* swaps and roll-forward, failure before opening, exact roll-back, repeated publication without effect, the four DAG steps equivalent to a complete publication.
- `tests/unit/test_publication_checks.py`, `tests/unit/test_publication_gc.py`: validations and collection.
- `tests/integration/test_publication.py`: with real jobs in the `test` space, a real cancellation + an incremental load with a failure after 3 swaps → the three views fail with the gate's message and the journal stays `SWAPPING`; `recover` → `COMPLETED` and only the cancelled appointment changes.
- `docs/analytics/evidence/logs/publish-interrupted-recovered.jsonl`: JSON logs, per task and try, of a real `reprocess` run in `test` with `fault_point=publish.after_k_swaps:1`. The first try of `spark_publish` swaps `dim_clinic` and exits with 1; the second resumes the pending swaps from the journal and finishes. `publish-interrupted-recovered-control.jsonl` holds its `run_metrics`, `publication` and `publication_partition` rows (all `SWAPPED`, publication `COMPLETED`).

## 7. Commands

```
python -m medicitas_analytics.jobs.publish [--env …] [--step lock|swap|refresh|unlock|all] [--fault-point publish.after_k_swaps:K|publish.before_unlock]
python -m medicitas_analytics.jobs.recover [--env …]
python -m medicitas_analytics.jobs.gc_publications [--env …] [--keep 3] [--dry-run]
```

With `--step all` (the default), `publish` runs the four steps in a row. Validation is a Spark job: `spark-submit … jobs/validate_publication.py [--env …] [--publication-id <id>]`.

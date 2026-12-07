# Batch extraction

The extractor copies from the OLTP to the raw zone of the lake the appointments that changed since the previous batch and the full dimensions. Each batch ends up **complete or discarded**: it is written to a temporary directory, measured, promoted with `rename` and only then registered as ready. The checkpoint advances only after the batch has been validated as read back from disk.

Code: `analytics-plane/etl/src/medicitas_analytics/` (`application/extract_batch.py`, `application/validate_raw_batch.py`, `infrastructure/oltp/`, `infrastructure/raw/`, `infrastructure/control/repository.py`). The extractor is Python with psycopg 3 and **only serializes**: it does not transform values (transformations belong to Spark).

## 1. Extraction schema

Every source leaves the OLTP through two dedicated read-only accounts (section 5). Instants are written in ISO-8601 **with an offset**, exactly as PostgreSQL returns them; UUIDs as text; `change_xid` (`xid8`) as text. An unexpected type is an extractor error, never a silent conversion.

### 1.1 Appointments (`appointments`, database `medicitas_scheduler`, table `scheduling.appointments`)

| Field | Source type | Analytical use |
|---|---|---|
| `appointment_id` | uuid | Business key of the appointment |
| `tenant_id` | uuid | Clinic: isolation and RLS |
| `professional_id` | uuid | Professional dimension |
| `service_id` | uuid | Service dimension |
| `starts_at`, `ends_at` | timestamptz | Scheduled care and duration |
| `status` | text | Status of the appointment |
| `rescheduled_from_id` | uuid, nullable | Reschedule link |
| `created_at` | timestamptz | Lead time and business instant of the SCD2 |
| `updated_at` | timestamptz | Informational (not used for the cut) |
| `cancelled_at`, `outcome_recorded_at` | timestamptz, nullable | Milestones of the accumulating snapshot |
| `version` | integer | Monotonic order of an appointment's versions |
| `change_xid` | xid8 | Change mark used by the incremental cut |

### 1.2 Dimensions

| Source | Origin | Fields |
|---|---|---|
| `clinics` | `scheduling.tenants` (scheduler replica) | `tenant_id, slug, name, timezone, version, replicated_at` |
| `professionals` | `scheduling.catalog_professionals` | `professional_id, tenant_id, display_name, specialty_id, status, version, replicated_at` |
| `services` | `scheduling.catalog_services` | `service_id, tenant_id, specialty_id, name, duration_minutes, status, version, replicated_at` |
| `specialties` | `catalog.specialties` (database `medicitas_catalog`) | `specialty_id, tenant_id, name` |

Clinics, professionals and services are read in the **same snapshot** as the appointments: the scheduler's foreign keys guarantee that everything an appointment references exists in the batch. The specialty name only exists in the catalog and is read over another connection; if a specialty has not arrived yet, the professional or service gets the name `"Pendiente"` ("pending"; an inferred member, see [dimensional model](dimensional-model.md)). The dimensions are small and are read in full on every batch; the model detects changes by version and by hash.

### 1.3 Excluded data

`patient_id`, `cancel_reason`, Keycloak subjects (`*_by_subject`, `keycloak_subject`), `user_id`, `saga_id`, `license_number`, clinical notes, audit, outbox and data from `identity.patients` are never extracted. The exclusion is **structural**: the extraction accounts only have `SELECT` on the columns of the table above, so a `SELECT patient_id` or `SELECT *` fails with a privilege error (checked by `tests/integration/test_oltp_extraction_contract.py`), and `tests/integration/test_raw_privacy.py` checks that no record or manifest has any other key.

## 2. Initial and incremental cut

### 2.1 Change mark

The appointments table has `change_xid xid8 NOT NULL DEFAULT pg_current_xact_id()` with a B-tree index, and the `appointments_track_change` trigger (`BEFORE UPDATE`) sets `version := OLD.version + 1` and `change_xid := pg_current_xact_id()` on every update. The trigger overrides whatever the statement writes, so the version is monotonic even if a service forgets to increment it, and a transition rejected by the state machine does not consume a version (details in [changes to the OLTP](changes-from-stage-1.md)).

### 2.2 Algorithm of batch *k*

1. `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` on the scheduler; the first statement is `SELECT pg_current_snapshot()`, which fixes the snapshot `S_k` of the whole transaction. The session works in UTC.
2. Appointments: in the initial load, all of them; in an incremental load, `WHERE change_xid >= :xmin_prev`, where `xmin_prev` is the `xmin` of the snapshot of the last validated batch. Clinics, professionals and services in the same transaction; specialties over a read-only connection to the catalog.
3. The batch is written (section 3) and registered in control with the full snapshot, `xmin_from = xmin_prev` and `xmin_to = pg_snapshot_xmin(S_k)`.
4. Only when the batch is validated from disk does the checkpoint of the five sources move to `xmin_to`, in the **same transaction** that marks the batch `VALIDATED`.

### 2.3 Why there are no gaps

`xmin(S)` is the identifier of the oldest active transaction when the snapshot is taken. Every row version that was not visible in `S_{k-1}` was written by a transaction that was in progress at that moment (its xid is ≥ `xmin(S_{k-1})`) or that obtained its xid later (xid ≥ `xmax(S_{k-1})` ≥ `xmin(S_{k-1})`). Therefore, the predicate `change_xid >= xmin(S_{k-1})` captures everything committed after the previous cut, without relying on clocks or on `updated_at` values arriving in order:

- **Ties.** There is no ordering by time or by id, so two rows with the same `updated_at` are not lost.
- **Late commits.** A transaction open during batch *k* is not visible in `S_k`; its xid stays ≥ `xmin(S_k)` and batch *k+1* reads it.
- **Overlap.** What was committed before `S_{k-1}` with an xid in `[xmin, xmax)` is read again in the next batch. That re-read does not duplicate: Spark keeps the highest version per appointment and compares it with the one already applied (`overlap_rows` in `run_metrics` measures how many were re-read).
- **No pause.** The cut does not block writes: bookings keep working during the extraction.

`tests/integration/test_extraction_cut.py` demonstrates it with two connections: a transaction open during batch *k* does not appear in *k*, the checkpoint does not pass its xid, and the row appears in *k+1* with its new version; a change committed with `change_xid ≥ xmin` is in *k* and is re-read in *k+1* with the same version; a real cancellation made through the API appears in the next batch.

### 2.4 Historical load and transition to incremental

`mode=initial` reads everything under the snapshot `S0` and is refused if a checkpoint already exists. The incremental loads start at `xmin(S0)`. Writes that happen while `S0` is being read stay outside `S0` and enter the first incremental load; those already committed with an xid in `[xmin(S0), xmax(S0))` are re-read and resolved by version. There is no need to stop the OLTP for the initial load.

## 3. Batch protocol

### 3.1 Layout in the lake

```
lake/<space>/raw/_incoming/<batch_id>/<source>/part-NNNNN.jsonl.gz   # temporary write
lake/<space>/raw/<source>/batch_id=<batch_id>/part-NNNNN.jsonl.gz   # promoted batch
lake/<space>/raw/<source>/batch_id=<batch_id>/_manifest.json
```

`batch_id` = `<mode>-<yyyymmddThhmmssZ>-<snapshot xmax>` (for example `incremental-20261206T150000Z-48213`). Test batches use `fixture-<UTC>-<n>` and those of the performance generator use `perf-<UTC>-<n>`. If the id already exists (a retry in the same second without writes in the OLTP gets the same `xmax`), the extractor waits for the next second.

Format: gzip-compressed JSON Lines, one source row per line. The parts rotate every 100,000 rows; each part is written with `mtime=0` in the gzip header and its SHA-256 is computed over the compressed bytes. A source without rows still has an empty `part-00000.jsonl.gz`, so every batch has the same shape for Spark.

### 3.2 Manifest (`_manifest.json`)

Each source carries an identical copy of the manifest of the whole batch:

```json
{
  "batch_id": "incremental-20261206T150000Z-48213",
  "mode": "incremental",
  "schema_version": 1,
  "created_at_utc": "2026-12-06T15:00:00Z",
  "completed_at_utc": "2026-12-06T15:00:02Z",
  "snapshot": "48190:48213:48201",
  "xmin_from": "48100",
  "xmin_to": "48190",
  "sources": {
    "appointments": {"files": [{"name": "part-00000.jsonl.gz", "records": 120, "sha256": "…"}], "records": 120},
    "clinics": {"files": [{"name": "part-00000.jsonl.gz", "records": 3, "sha256": "…"}], "records": 3}
  },
  "status": "COMPLETE"
}
```

### 3.3 States in control (`raw_batch`)

```
WRITING ──► COMPLETE ──► VALIDATED
   │            └──────► FAILED      (does not match what was measured; the checkpoint does not move)
   └──► ABANDONED                    (the next try cleans up its leftovers)
```

| Step | What it does |
|---|---|
| 1. Recovery | `WRITING` batches and orphan directories in `_incoming` become `ABANDONED` (with the list of what was deleted in `error`) and their leftovers are removed, including sources that had already been promoted |
| 2. Registration | `WRITING` with the snapshot, `xmin_from` and `xmin_to` |
| 3. Writing | Parts in `_incoming/<batch_id>/<source>/` with `fsync` of files and directories, manifest in every source |
| 4. Promotion | `rename` of each source to `raw/<source>/batch_id=<id>/` and `fsync` of the parent directory |
| 5. Closing | `COMPLETE` in control with counts, files (name, rows, SHA-256) and path |
| 6. Validation | Per `COMPLETE` batch, in extraction order: readable manifests, identical across sources, consistent with control (mode, snapshot, window, schema version, counts), and per file the SHA-256 and the number of lines measured **from disk**. Everything matches → `VALIDATED` + checkpoint; otherwise `FAILED` with the reason |

With five sources there is no single atomic `rename`; the signal that a batch is ready is the `COMPLETE`/`VALIDATED` state in control, never the existence of files. Spark only reads `VALIDATED` batches.

### 3.4 Checkpoint (`extraction_checkpoint`)

One row per source with `last_batch_id`, `snapshot`, `snapshot_xmin` and `advanced_at`. It only moves forward, and only in the transaction that marks the batch `VALIDATED`; if the batch fails, the next incremental load reads again from the same `xmin` and nothing is lost.

## 4. Failures, repetition and idempotency

| Situation | Result |
|---|---|
| Failure in the middle of writing (`extract.after_n_rows:N`) or before promotion (`extract.before_rename`) | The batch stays `WRITING`, nothing promoted, no checkpoint. The retry marks it `ABANDONED`, deletes its leftovers and produces a new `VALIDATED` batch with every row |
| Process killed with `SIGKILL` in the middle of writing | Same as the previous case: the extractor never cleans up "hot", so a real crash and an injected failure follow the same path |
| File altered on disk after `COMPLETE` | Validation detects it (SHA-256 or count) → `FAILED`, the checkpoint does not move |
| Revalidating a `VALIDATED` batch | Does nothing (safe retry) |
| A batch delivered twice (same content, another id) | Spark discards the versions already applied: the facts and the indicators do not change (CA3) |
| Two simultaneous extractions | Impossible: the DAG has `max_active_runs=1` and a lease per space that every job that writes checks ([DAG](dag.md)) |

Fault points are only accepted in the `test` and `perf` spaces; in `main` the job ends with code 2 without creating batches. Tests: `tests/integration/test_extraction_recovery.py` (injected failures, `SIGKILL`, altered batch) and `tests/unit/test_raw_zone.py`.

## 5. Extraction accounts

| Role | Database | Privileges | Session |
|---|---|---|---|
| `sch_etl_extractor` | `medicitas_scheduler` | `CONNECT`, `USAGE` on `scheduling`, per-column `SELECT` exactly as in section 1, permissive policy `etl_extraction FOR SELECT … USING (true)` on the four tables; `NOBYPASSRLS`, no write access | `default_transaction_read_only = on`, `search_path = scheduling, app`, `statement_timeout = 120s`, `idle_in_transaction_session_timeout = 60s` |
| `cat_etl_extractor` | `medicitas_catalog` | `CONNECT`, `USAGE` on `catalog`, `SELECT (id, tenant_id, name)` on `specialties` with its `etl_extraction` policy | Same, with `search_path = catalog, app` |

The dedicated policy allows reading every clinic without `app.tenant_id` and without `BYPASSRLS`; the existing `tenant_isolation` policies still apply to every other role. The passwords come from the environment (`SCH_ETL_EXTRACTOR_PASSWORD`, `CAT_ETL_EXTRACTOR_PASSWORD`).

## 6. Commands

Inside `airflow-scheduler` (or `analytics-tests`); the DAG runs them as the `extract_batch` and `validate_raw_batch` tasks:

```
python -m medicitas_analytics.jobs.extract --mode initial|incremental [--env main|test|perf] [--fault-point extract.after_n_rows:100]
python -m medicitas_analytics.jobs.validate_raw [--mode …] [--env …] [--batch-id <id>]
```

Exit codes: 0 success; 1 transient failure (retried); 2 invalid configuration; 3 data or state error (not retried).

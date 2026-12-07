# Airflow DAG: `medicitas_olap_pipeline`

A single parameterized DAG orchestrates the whole pipeline: recovery, extraction, validation, staging, dimensions, facts, publication validation, gated publication, Superset cache invalidation, cleanup and recording of the run. Each phase is a task that runs a real job of the project in its own process; the state lives in the control database and only identifiers travel through XCom.

Code: `analytics-plane/dags/medicitas_olap_pipeline.py` (the DAG) and `analytics-plane/etl/src/medicitas_analytics/jobs/orchestration.py` (parameters, commands and failure classification, tested without Airflow). Airflow 3.3.2 with `LocalExecutor` and metadata in PostgreSQL.

## 1. Scheduling

| Property | Value | Why |
|---|---|---|
| `schedule` | `0 * * * *` (every hour) | Batch frequency; the dashboard is not real time and says so |
| `catchup` | `False` | Unpausing does not trigger past hours: each incremental run reads everything pending since the checkpoint |
| `is_paused_upon_creation` | `True` | The stack starts without loading anything; the operator decides when to run the initial load |
| `max_active_runs` | 1 | One run at a time; additionally, one lease per space in the control database |
| Retries | 2, with exponential backoff from 30 s (maximum 10 min) | Only for transient failures (section 4) |
| `execution_timeout` | 1 h per task | A hung task does not block the DAG indefinitely |

## 2. Tasks

```
recover_pending_publication → acquire_pipeline_lease (setup) → choose_input (branch by mode)
  ├─ incremental | initial : extract_batch → validate_raw_batch        (batch_id through XCom)
  ├─ fixture               : register_fixture_batches → validate_fixture_batches
  └─ reprocess             : select_reprocess_scope
→ spark_stage_batch → spark_build_dimensions → spark_build_facts → spark_validate_publication
→ lock_gate → spark_publish → refresh_thrift_metadata → unlock_gate
→ invalidate_superset_cache → gc_publications
→ record_run_metrics (teardown) → release_pipeline_lease (teardown)
```

| Task | Job | What it does |
|---|---|---|
| `recover_pending_publication` | `recover` | Finishes or undoes an interrupted publication and opens the gate if it was left closed ([protocol](publication-protocol.md#43-recovery-first-task-of-every-run)) |
| `acquire_pipeline_lease` | — | Takes the space's lease (up to 3 tries if it is taken) |
| `choose_input` | — | Picks the branch according to `mode` |
| `extract_batch` | `extract` | Raw batch with a snapshot-based cut ([extraction](extraction.md)); returns the `batch_id` |
| `validate_raw_batch` | `validate_raw` | Measures the batch from disk, marks it `VALIDATED` and advances the checkpoint |
| `register_fixture_batches`, `validate_fixture_batches` | `register_fixtures`, `validate_raw` | Register already prepared batches (control or performance data set) with the same protocol; only in `test`/`perf` |
| `select_reprocess_scope` | — | Validates the reprocessing scope (period or batches); does not extract |
| `spark_stage_batch` | `stage_batch` (Spark) | Staging, quality, quarantine and deduplication ([transformation](dimensional-model.md#1-staging-typing-normalization-and-deduplication)); opens the run's row in `run_metrics` |
| `spark_build_dimensions` | `build_dimensions` (Spark) | Opens the publication and writes the dimensions (SCD1 and SCD2) |
| `spark_build_facts` | `build_facts` (Spark) | Writes the affected months of the fact |
| `spark_validate_publication` | `validate_publication` (Spark) | Meta tables and full validation (no retries: a failure is a data failure) |
| `lock_gate`, `spark_publish`, `refresh_thrift_metadata`, `unlock_gate` | `publish --step …` | Gate, swaps recorded in the journal, `REFRESH TABLE` and opening |
| `invalidate_superset_cache` | `invalidate_superset_cache` | Only in `main`: updates the exposed datasets so the charts are recomputed |
| `gc_publications` | `gc_publications` | Deletes publication directories that are no longer needed |
| `record_run_metrics` | `record_run_metrics` | Final status `SUCCESS`/`FAILED` of the run, with the tasks that failed |
| `release_pipeline_lease` | — | Releases the lease |

The tasks that run jobs use `PipelineJobOperator` (a `BashOperator`): Spark jobs are launched with `spark-submit --master local[${SPARK_LOCAL_CORES}] --driver-memory ${SPARK_DRIVER_MEMORY}` inside `airflow-scheduler`, and the rest with `python -m`. That way each job is an independent process with its own JSON logs, can be rerun on its own, and its exit code decides what Airflow does. Values interpolated into Bash go through the `shell` filter (`shlex.quote`).

## 3. Parameters

Defined as JSON Schema (`PIPELINE_PARAMS`), so the UI and the API validate them; the cross-field rules are validated when the run starts, and an invalid combination fails it without retries.

| Parameter | Values | Rule |
|---|---|---|
| `mode` | `incremental` (default), `initial`, `reprocess`, `fixture` | — |
| `env` | `main` (default), `test`, `perf` | Execution space: its own databases, lake root and control schema |
| `period_from`, `period_to` | `YYYY-MM` | `reprocess` by period: both, in order |
| `batch_ids` | list of ids | `reprocess` by already applied batches (alternative to the period) |
| `fixture_path` | folder | `fixture`: required; only in `test`/`perf` |
| `fault_point` | `extract.after_n_rows[:N]`, `extract.before_rename`, `stage.after_write`, `publish.after_k_swaps[:K]`, `publish.before_unlock` | Only in `test`/`perf`; reaches its jobs **only on the first try** |

### Modes

- **`initial`**: historical load under a snapshot; refused if a checkpoint already exists.
- **`incremental`**: what changed since the checkpoint. It is the mode of the hourly runs. Without changes, the batch is empty, no publication is opened and the published data does not change.
- **`reprocess`**: does not extract. Rebuilds whole months from every staging batch with the global highest version of each appointment (`spark_build_dimensions --batch-ids=all`, `spark_build_facts --rebuild-months=…` or `--rebuild-batches=…`), with the same journal, validation and gate. Fixes a period without editing code.
- **`fixture`**: registers already prepared batches with the same protocol as an extraction; used by the control data set (`test`) and the performance one (`perf`).

## 4. Failures and retries

Each job ends with an exit code that classifies the failure:

| Code | Meaning | What Airflow does |
|---|---|---|
| 0 | Success | Continues |
| 1 (or other, e.g. 137 for `SIGKILL`) | Transient failure: connection, killed process, injected failure | `AirflowException` → retried (2 times, exponential backoff) |
| 2 | Invalid configuration (parameters, environment, a failure injected in `main`) | `AirflowFailException` → fails without retries |
| 3 | Data or state error: invalid batch, staging that does not reconcile, a publication that does not validate or is in the wrong state, someone else's lease, a malformed fixture | `AirflowFailException` → fails without retries (retrying does not fix it) |

Retries are safe because each task is idempotent: it rewrites its own locations, reuses the open publication and updates `run_metrics` by `run_id`. A `fault_point` is injected only on the first try (`ti.try_number == 1` in the command template), so an injected failure demonstrates a successful retry instead of repeating itself.

If a task fails for good, the following ones become `upstream_failed`, the run becomes `failed`, and both *teardowns* still run: `record_run_metrics` records `FAILED` with the list of failed tasks and `release_pipeline_lease` releases the lease. The next run starts with `recover_pending_publication`.

## 5. Concurrency

- `max_active_runs=1`: a second trigger waits in the queue until the first finishes.
- **Lease** in `pipeline_lease` per space, taken under `pg_try_advisory_xact_lock` with an expiry. Every job that writes checks and renews its run's lease (`MEDICITAS_LEASE_OWNER` = `run_id`); without it, it exits with code 3. Only its owner releases it; an expired lease (a run that died) is taken by the next run, whose first task recovers.
- `recover_pending_publication` runs before the lease, but refuses if another live run holds it.

## 6. Metrics and logs

- **`run_metrics`** (control database): one row per run with the mode, batches, publication, reconciliation counts (`rows_read = rows_valid + rows_rejected + rows_deferred + rows_out_of_scope + rows_duplicate`), inserted, updated, stale, overlap, inferred members, affected partitions, rejections by reason, duration per task and final status.
- **`meta.pipeline_runs`**: the history of published runs, shown in the "Operación del pipeline" dashboard (administrators only).
- **JSON logs**: each job writes one JSON line per event with only the fields it passes explicitly (identifiers, counts, paths, statuses; never records or secrets). Airflow shows them per task and try in the UI and the REST API. A real example with a failure, a retry and recovery is in `docs/analytics/evidence/logs/`.
- **History**: the UI (`http://127.0.0.1:8081`) and the API (`GET /api/v2/dags/medicitas_olap_pipeline/dagRuns`) show each run with its `conf`, status, duration and tries per task.

## 7. How to trigger it

From the scheduler's command line:

```bash
docker compose exec airflow-scheduler airflow dags unpause medicitas_olap_pipeline
docker compose exec airflow-scheduler airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"initial"}'
docker compose exec airflow-scheduler airflow dags trigger medicitas_olap_pipeline --conf '{"mode":"reprocess","period_from":"2026-11","period_to":"2026-12"}'
```

In Windows PowerShell 5.1, the double quotes inside the JSON are written `\"` (for example `--conf '{\"mode\":\"initial\"}'`); in Bash, Git Bash and PowerShell 7.3 or later they are written as is.

Through the REST API: `POST /api/v2/dags/medicitas_olap_pipeline/dagRuns` with `{"dag_run_id": "…", "logical_date": null, "conf": {…}}` and a token from `POST /auth/token`. From the UI: the *Trigger* button with the parameter form.

Unpausing the DAG also creates the scheduled run for the current hour. If there is no initial load yet, that `incremental` run fails with code 3 ("no checkpoint yet (run --mode initial)") without retries: this is the expected behavior. The full procedure is in [operations.md](operations.md).

## 8. Tests

- `tests/unit/test_orchestration.py`: default and inconsistent parameters, the months of a period, commands, exit-code classification, and the DAG as parsed by Airflow (cron, catch-up, pause, concurrency, retries, phase order, branches, setup/teardowns, lease, and failures only on the first try).
- `tests/integration/test_pipeline_dag.py`: real runs through the REST API in the `test` space: invalid input (fails without a retry, teardowns record `FAILED` and release the lease), an injected staging failure and a successful retry, two simultaneous triggers (the second waits), and reprocessing of every month with the same appointments visible.

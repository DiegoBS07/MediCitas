# Transformation and dimensional model

A validated raw batch goes through four layers: **raw → staging → quarantine → warehouse**. All the work is done by PySpark with explicit schemas; neither pandas nor per-row Python loops are used (checked by `tests/unit/test_no_pandas.py`). The column-by-column dictionary is in [data-dictionary.md](data-dictionary.md).

Code: `analytics-plane/etl/src/medicitas_analytics/` (`domain/` rules and schemas, `application/staging`, `application/dimensions`, `application/facts`, `jobs/`).

## 1. Staging: typing, normalization and deduplication

For every `VALIDATED` batch that is not yet published, in extraction order:

1. **Reading with an explicit schema.** The `part-*.jsonl.gz` parts are read with a `StructType` in which every field is text, in `PERMISSIVE` mode with `_corrupt_record`: an unreadable line does not abort the job; it is rejected with R01.
2. **Normalization.** ISO-8601 instants with an offset → UTC (`*_utc`); an instant without an offset or an impossible date becomes null and R04 rejects it (`timeParserPolicy=CORRECTED`). Integers, UUIDs, and the **clinic's local** date and time with `from_utc_timestamp` and its IANA zone: `scheduled_start_local`, `scheduled_date_key`, `scheduled_month` and the local keys of creation, cancellation and outcome. The zone comes first from the batch's clinics and then from the published `dim_clinic`.
3. **Quality rules** (section 2), composed into **one** projection: each record gets the full list of rules it breaks.
4. **Scope.** Only appointments that reached `booked` are facts: `held` is counted as deferred (`deferred`) and `released` as out of scope (`out_of_scope`). Neither is a rejection.
5. **Deduplication within the batch.** Among the valid, in-scope candidates, `row_number()` per business key with `version DESC` (ties broken by `updated_at` and by the raw text, so the same batch always keeps the same record). Exact duplicates and lower versions within the same batch are counted as `duplicate`.
6. **Reconciliation before writing.** The appointments read must match the manifest and satisfy `read = valid + rejected + deferred + out of scope + duplicate`; otherwise the batch is not written. `read` is measured on the raw records, independently of the classification, so a record lost or multiplied by a join is detected.
7. **Writing.** One partition per table and batch, `staging/stg_<source>/batch_id=<id>/`, and the rejected records of every source in `quarantine/batch_id=<id>/` (one Parquet file per partition). Repeating the batch rewrites exactly those partitions and does not touch those of other batches.

The dimensions (`clinics`, `professionals`, `services`, `specialties`) go through the generic rules (R01, R02, R03, R04, R07) and are reduced to the highest version per key. The reconciliation in `run_metrics` is that of the appointments, which are the fact.

## 2. Quality rules and quarantine

Strategy pattern: each rule is a `Rule(rule_id, reason_code, condition, detail)` object and a validator composes any list of rules (`domain/rules.py`, `application/validator.py`).

| Rule | `reason_code` | Rejects when |
|---|---|---|
| R01 | `CORRUPT_RECORD` | The line is not readable JSON (if it is corrupt, the other rules are not evaluated) |
| R02 | `MISSING_REQUIRED_FIELD` | `appointment_id`, `tenant_id`, `professional_id`, `service_id`, `starts_at`, `ends_at`, `status`, `created_at` or `version` is missing (in dimensions: the business key, `version` and, for clinics, `timezone`) |
| R03 | `INVALID_UUID` | An identifier is not in UUID format |
| R04 | `INVALID_TIMESTAMP` | An instant is not readable or has no offset |
| R05 | `INVALID_INTERVAL` | `ends_at <= starts_at` |
| R06 | `UNKNOWN_STATUS` | Status outside `held, released, booked, attended, no_show, cancelled, rescheduled` |
| R07 | `INVALID_VERSION` | `version < 1` |
| R08 | `INCONSISTENT_CANCELLATION` | `cancelled` without `cancelled_at`, or `cancelled_at` with another status |
| R09 | `INCONSISTENT_OUTCOME` | `attended`/`no_show` without `outcome_recorded_at`, or the other way round |
| R10 | `UNRESOLVABLE_CLINIC` | The clinic is neither in the batch nor in the warehouse (without a time zone there are no local dates) |
| R11 | `STALE_VERSION` | The version is lower than the one already applied to the fact (not invalid: a trace is kept and the fact does not go back) |

Each rejection is stored in `medicitas_stage.quarantine_records` with `rule_ids`, `reason_codes`, `reason_detail` (the explanation of each reason), the record's key and the raw record, which is either the corrupt line as is (R01) or the record serialized with **only** the fields of the extraction schema. A missing professional, service or specialty is not a rejection: it creates an inferred member (section 4.4).

## 3. Star schema

```
                 dim_date (roles: creation, care, cancellation, outcome)
                     │
dim_clinic ──── fact_appointment ──── dim_professional (SCD2)
                     │         │
            dim_service   dim_appointment_status
```

### 3.1 Grain of the fact

`fact_appointment` is an **accumulating snapshot**: one row per appointment of a clinic (`tenant_id`, `appointment_id`), updated in place as the appointment progresses (booked → attended, no-show, cancelled or rescheduled). Each row stores the milestones (`created_at_utc`, `scheduled_start_utc`, `cancelled_at_utc`, `outcome_recorded_at_utc`), the `is_*` flags (0/1) that the indicators add up, `lead_time_hours = (scheduled_start_utc − created_at_utc) / 3600`, the duration, the reschedule link in both directions and the lineage (`applied_version`, `source_batch_id`, `published_at_utc`).

### 3.2 Dimensions

| Dimension | Type | Key | Content |
|---|---|---|---|
| `dim_date` | Static, with roles | `date_key` = `yyyymmdd` | 2020-01-01 to 2035-12-31 (5844 days) plus `-1` "No aplica" (not applicable) and `-2` "Desconocida" (unknown); year, quarter, month and day names in Spanish, ISO day of the week, weekend |
| `dim_clinic` | SCD1 | `xxhash64('clinic', tenant_id)` | Slug, name and time zone |
| `dim_service` | SCD1 | `xxhash64('service', tenant_id, service_id)` | Name, duration, denormalized specialty, status |
| `dim_professional` | **SCD2** | `xxhash64('professional', tenant_id, professional_id, valid_from_utc)` | One row per specialty version with validity `[valid_from_utc, valid_to_utc)` |
| `dim_appointment_status` | Static | `status_code` | Spanish label, order, and whether the status enters the denominators of indicators b and c |

### 3.3 Surrogate keys

Deterministic `xxhash64` hash (BIGINT) with a type prefix, computed in Spark. The same business key always produces the same surrogate key, so rebuilding from the same inputs writes the same rows and no persisted sequence is needed. A hash collision is theoretically possible: the validation (section 6) checks that two different business keys never share a key and, if that happens, aborts the publication.

## 4. Model rules

### 4.1 Versions and application to the fact

Spark compares the highest version of each appointment in the run with the `applied_version` of the published fact:

| Case | Result |
|---|---|
| No published fact | `INSERTED` |
| Higher version | `UPDATED`: the row is rewritten in its partition (in the new one and in the previous one if it changed month) |
| Same version | `ALREADY_APPLIED`: nothing is rebuilt (repeating a batch does not change the fact) |
| Lower version | `STALE`: R11 to quarantine; the fact does not go back |
| Another version of the same appointment in a later batch of the run | `SUPERSEDED` |

Reconciliation: `staged = inserted + updated + already_applied + stale + superseded`; `overlap_rows` = already applied + superseded.

### 4.2 SCD type 2 of `dim_professional`

The specialty is the historical attribute. For each professional observed in a batch, compared with its current version:

| Situation | Action |
|---|---|
| No versions | Opens the first one: `[0001-01-01, 9999-12-31)`, which also covers appointments created before the first observation |
| The current version is inferred | Completes it with the real attributes, keeping the same key and validity |
| Source version not newer | Ignored: an old or repeated record never changes the dimension |
| The specialty hash changes | Closes the current version at `replicated_at` (the instant the scheduler learned about the change) and opens another from that instant |
| Same hash | No new version; `source_version` is updated |

`display_name` and `status` are type 1 across every version (documented hybrid), and `specialty_name` is always the current name of each version's specialty. Repeating the same change does not create a version (same hash); going back to a previous specialty does create a new version. If a run applies several batches, each batch is one observation, in extraction order.

### 4.3 Associating a fact with its version

The business instant is the appointment's `created_at`: `professional_key` is the version with `valid_from_utc ≤ created_at_utc < valid_to_utc`. Since `created_at` does not change and the version keys are stable, a later status change (attending, cancelling) does not move the appointment to the current version: the breakdown by specialty shows the specialty the professional had when the appointment was booked. This is checked by `tests/unit/test_fact_planner.py` and `tests/acceptance/test_scd2_control_set.py` with appointments before and after a change.

### 4.4 Inferred and unknown members

If an appointment references a professional, service or clinic that is not yet in the dimension, an **inferred member** is created with the final key (the same one the real record will have), the name `"Pendiente"` ("pending") and `is_inferred = true`; when the real record arrives it is completed without changing the key. The `-2` "Desconocido" (unknown) member exists in every dimension as a last resort, so no fact points to a non-existent key. `run_metrics.inferred_members` counts the inferred members present in each publication.

### 4.5 Reschedules

The `rescheduled_to_appointment_id` of an appointment is the most recent appointment whose `rescheduled_from_id` points to it. If the source appointment was already published and is not in the batch, its row is rewritten (with the same `applied_version`) to link it, and its partition joins the affected ones. The new appointment computes its lead time from its own `created_at`.

## 5. Partitioning and Parquet locations

Every table is an **external Parquet table** registered in the Hive Metastore, with an explicit `LOCATION` in the `medicitas-lakehouse` volume (mounted at `/opt/medicitas/lake` in every service that uses it). There are three execution spaces with separate databases and roots: `main` (real OLTP → dashboard), `test` (control data set and tests) and `perf` (performance data set).

| Layer | Catalog database | Path in `lake/<space>/` | Partition |
|---|---|---|---|
| Raw | — (not catalogued) | `raw/<source>/batch_id=<id>/` | batch |
| Staging | `medicitas_stage[_test|_perf]` | `staging/stg_<source>/batch_id=<id>/` | `batch_id` |
| Quarantine | `medicitas_stage…` | `quarantine/batch_id=<id>/` | `batch_id` |
| Dimensions | `medicitas_dw…` | `warehouse/<dimension>/pub=<publication_id>/` | none; the table points to one publication |
| Fact | `medicitas_dw…` | `warehouse/fact_appointment/scheduled_month=YYYY-MM/pub=<publication_id>/` | `scheduled_month`; each partition points to its publication |
| Meta | `medicitas_meta…` | `meta/<table>/pub=<publication_id>/`, `meta/gate/{open,locked}/` | none |

**Partition of the fact: local month of the scheduled care** (`scheduled_month`, `YYYY-MM` in the clinic's zone). It is the dimension the dashboard and the indicators filter by, so a query for a period reads only the months of the period ([performance report](performance-report.md)). With a few thousand appointments per month, also partitioning by clinic would create very small files; partitioning by day, even smaller ones. A status change rewrites only the month of the appointment (and the previous one if it was rescheduled to another month).

Each publication writes **new, immutable directories** `pub=<publication_id>`, and visibility changes by moving the `LOCATION` in the catalog, never by overwriting published files ([publication protocol](publication-protocol.md)). Before the first publication, each non-partitioned table points to an empty `pub=initial` directory, never to the table root, so a `pub=<id>` not yet published is never read as published data. Each month of the fact is written as a single file.

### 5.1 Rebuilding the affected partitions

The affected partitions are the union of the **previous and new** months of every appointment that changed. Each one is rebuilt in full: `previous − appointments leaving + new versions entering`, and written to its `pub=<id>`. Unaffected partitions keep their location. Reprocessing (`mode=reprocess`) rebuilds whole months from every staging batch with the global highest version of each appointment ([DAG](dag.md)).

## 6. Integrity validations

Before anything becomes visible, the publication is validated **by reading what was written**, exactly as it will be exposed. If a validation fails, the publication becomes `FAILED`, nothing visible changes and the batches stay `STAGED`.

| Scope | Validation |
|---|---|
| Dimensions | Unique surrogate key; no hash collision (two business keys with the same key); `tenant_id` present; a single current version per professional; contiguous validities without gaps or overlaps, starting at `0001-01-01` and ending at `9999-12-31`; no empty interval |
| Fact rows | Required fields present; `(tenant_id, appointment_id)` unique; every foreign key exists in the dimension the publication will expose; known status |
| Whole fact | No published appointment disappears; `applied_version` never decreases; per affected partition, `new = previous − leaving + entering`, and every entering row comes from the batches or from another partition |
| Meta | Gate with exactly one row and a known state; `load_status` with one row per real clinic |

## 7. Idempotency and order

- **The same batch twice:** staging rewrites its partitions; in the fact all its versions are `ALREADY_APPLIED`: there is no publication of changes and the indicators do not change (CA3).
- **An old version after a new one:** `STALE` with R11; the fact keeps the new one (CA5).
- **Retrying a task:** staging, dimensions and facts are rewritten to the same locations with the same result (`published_at_utc` is the creation instant of the publication, the same on every retry). `run_metrics` is updated by `run_id`, never added to.
- **Order of the batches:** always extraction order; the SCD2 applies each batch as one observation.

# Declared risks and limitations

Known limitations of the design and of the implementation, with their mitigation or the reason they are accepted.

## 1. Data and model

| Limitation | Effect | Mitigation or reason |
|---|---|---|
| Long transactions in the OLTP | They hold back the snapshot's `xmin` and enlarge the re-read of the next batch | The re-read does not duplicate (deduplication by version); `run_metrics.overlap_rows` measures it |
| The SCD2 history starts at the first observation | A professional's specialty before their first extraction is unknown; the first version covers from `0001-01-01` | The OLTP keeps no specialty history; it is the best data available |
| Two specialty changes between two batches | Only the last one is recorded | With the hourly DAG, the window is one hour |
| Retroactive corrections | A change with a `replicated_at` earlier than the current version does not rewrite history | It is applied as an observation in extraction order |
| Specialty learned late by the scheduler | An appointment created before the scheduler received the change keeps the previous version | It is consistent with what the booking system knew at that instant |
| `held` and `released` are not facts | Expired or released temporary holds do not appear in the indicators | They are counted as deferred and out of scope in each run's reconciliation |
| A clinic changing time zone | Would recompute the local dates of its history | The OLTP does not allow it today |
| `xxhash64` key collision | Two business keys with the same surrogate key | The uniqueness validation aborts the publication |
| Accumulating snapshot | The indicators describe each appointment's current status, not its status at a past date | It is the grain the indicators require; the full version history stays in the raw batches |
| Professional names | They are personal data of the staff | Needed for the breakdown by professional; they are not patient data |

## 2. Publication and querying

| Limitation | Effect | Mitigation or reason |
|---|---|---|
| First publication of a space | Before the fact has any registered partition, `v_appointment_analytics` returns 0 rows with the gate closed instead of the error (Spark discards the query once it knows the table is empty) | Those 0 rows are exactly the previous state; never a partial result. The other two views fail correctly |
| Thrift Server metadata cache | A session could see an old `LOCATION` | Single session (`singleSession=true`) + `REFRESH TABLE` in the publication + a 10 s TTL for the metadata cache |
| Single session of the Thrift Server | Every connection shares the current database (`USE`) | All SQL uses qualified names; the Superset datasets declare their schema |
| `warehouse-ddl` on every `docker compose up` | Rewrites the two fixed rows of the gate; during that instant a query could see the gate without rows | The views fail or return 0 rows, never partial data; each publication's validation checks the gate |
| Superset does not prune partitions | The dashboard's period filter is by date; adding the month predicate would require Jinja templates | Templates are disabled so that a clinic account cannot inject SQL; with the volume of `main` it is not noticeable |
| Superset cache invalidation | `POST /api/v1/cachekey/invalidate` does not work in Superset 5.0.0 (the key table stays empty) | The pipeline updates the exposed datasets, which changes the cache key of their charts; old entries expire with time |
| Batch, not real time | Up to one hour of delay with the DAG active | The dashboard says so and shows the last load |

## 3. Security

| Limitation | Effect | Mitigation or reason |
|---|---|---|
| The Thrift Server does not authenticate clients | Any process on `analytics-internal` could query it | Internal network without host ports; Superset connection without DML; clinics without SQL Lab |
| Shared password for the clinic accounts | The three test accounts share `SUPERSET_CLINIC_USER_PASSWORD` | They are local test accounts with synthetic data; in a shared environment they are changed in `.env` |
| Superset is not integrated with Keycloak | The Superset accounts are local | The statement does not require it; the Stage 1 application authentication is kept |

## 4. Environment and measurement

| Limitation | Effect | Mitigation or reason |
|---|---|---|
| 8 GB machines | Fewer cores and less memory for Spark; smaller performance data set | 8 GB profile by default (measured peak of the whole stack between 4.2 and 5.2 GiB, under the 6 GB cap), 16 GB profile commented out in `.env.example`, `.wslconfig` documented in [operations.md](operations.md#3-memory-profiles) |
| Spark in local mode | No cluster: one driver with `local[2]` (8 GB) or `local[4]` (16 GB) | Enough for the project's volume; the statement does not ask for a cluster |
| Optimization experiment | Small volume compared with the fixed costs, OS page cache not flushed, a single measured profile | Detailed in [performance-report.md](performance-report.md#10-limitations) |
| OLTP documentation | `docs/erd/` and `docs/data/` do not reflect `change_xid` or the extraction accounts | The Stage 1 documentation is not modified; the changes are in [changes-from-stage-1.md](changes-from-stage-1.md) |

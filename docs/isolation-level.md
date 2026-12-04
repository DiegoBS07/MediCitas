# Isolation level decision and trade-offs

| Transaction | Level | Why |
|---|---|---|
| Booking hold (RF9), reschedule (RF10), cancel (RF11), outcome (RF12), schedules and blocks (RF5/RF6), clinical note (RF15) | **READ COMMITTED** + constraints + explicit row locks | Correctness comes from the exclusion constraints and the agenda lock, which behave deterministically at this level |
| Availability (RF7/RF8) | **REPEATABLE READ, READ ONLY** | One snapshot for the version, schedule, blocks and appointments, so a cached value is never built from mixed states |
| Single-statement reads (history, agenda, counts, audit) | READ COMMITTED | One statement is already a consistent snapshot |

**The race for the last slot.** Both transactions lock the professional's agenda `FOR SHARE`, both upsert the day's availability version (the second waits on that row lock), the first inserts and commits, and the second's exclusion check sees the committed row and fails with `23P01` → `409 SLOT_TAKEN`. The exclusion constraint alone already guarantees a single winner. Deadlocks (`40P01`), serialization failures (`40001`) and lock timeouts are retried up to three times with jitter, then answered `409 CONCURRENCY_CONFLICT`; a global lock order (agendas -> versions -> appointments) prevents cycles between our own transactions.

| Alternative | Gained | Given up | Decision |
|---|---|---|---|
| SERIALIZABLE everywhere | Anomalies prevented without thinking about locks | Spurious serialization failures under contention, more retries and latency | Rejected |
| Check-then-insert in the application | Simple code | A race window by construction | Rejected |
| Advisory locks only | Explicit serialization | Correctness depends on every path taking them | Rejected |
| **READ COMMITTED + exclusion constraints + agenda lock** | Engine-enforced correctness, no spurious aborts, deterministic | Lock ordering must be respected | **Chosen** |

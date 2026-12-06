-- =============================================================================
-- analytics_control — control schema of one execution space (contract C5).
-- Applied by bootstrap/control/migrate.sh once per schema: control, control_test, control_perf.
-- Runs as analytics_control_owner; the pipeline account analytics_control_app gets USAGE + DML only.
-- =============================================================================

-- Raw batches written by the extractor (protocol D02.5, manifest C3).
CREATE TABLE ${controlSchema}.raw_batch (
    batch_id       text        PRIMARY KEY,
    mode           text        NOT NULL CHECK (mode IN ('initial', 'incremental', 'fixture', 'perf')),
    status         text        NOT NULL CHECK (status IN ('WRITING', 'COMPLETE', 'VALIDATED', 'ABANDONED', 'FAILED')),
    snapshot       text,
    xmin_from      xid8,
    xmin_to        xid8,
    schema_version integer     NOT NULL CHECK (schema_version >= 1),
    record_counts  jsonb       NOT NULL DEFAULT '{}'::jsonb,
    files          jsonb       NOT NULL DEFAULT '[]'::jsonb,
    path           text        NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    completed_at   timestamptz,
    validated_at   timestamptz,
    error          text
);

-- Extraction checkpoint per source. It advances only in the transaction that marks the batch
-- VALIDATED (step 4.5). snapshot_xmin holds pg_snapshot_xmin of the extraction snapshot (D02.1);
-- it is not called xmin because PostgreSQL reserves that name for a system column.
CREATE TABLE ${controlSchema}.extraction_checkpoint (
    source        text        PRIMARY KEY
                              CHECK (source IN ('appointments', 'clinics', 'professionals', 'services', 'specialties')),
    last_batch_id text        NOT NULL REFERENCES ${controlSchema}.raw_batch (batch_id),
    snapshot      text        NOT NULL,
    snapshot_xmin xid8        NOT NULL,
    advanced_at   timestamptz NOT NULL DEFAULT now()
);

-- Publication journal (write-ahead, decision D05.2).
CREATE TABLE ${controlSchema}.publication (
    publication_id text        PRIMARY KEY,
    dag_run_id     text,
    mode           text        NOT NULL,
    batch_ids      text[]      NOT NULL DEFAULT '{}',
    status         text        NOT NULL
                               CHECK (status IN ('PLANNED', 'STAGED', 'VALIDATED', 'LOCKED', 'SWAPPING',
                                                 'COMPLETED', 'ROLLED_BACK', 'FAILED')),
    created_at     timestamptz NOT NULL DEFAULT now(),
    finished_at    timestamptz,
    error          text
);

-- Per-batch application state in the warehouse (E2-2).
CREATE TABLE ${controlSchema}.warehouse_apply (
    batch_id       text        PRIMARY KEY REFERENCES ${controlSchema}.raw_batch (batch_id),
    status         text        NOT NULL CHECK (status IN ('PENDING', 'STAGED', 'PUBLISHED', 'FAILED')),
    publication_id text        REFERENCES ${controlSchema}.publication (publication_id),
    staged_at      timestamptz,
    published_at   timestamptz
);

-- Partition swaps of a publication. old_location NULL = new partition (rollback = DROP PARTITION);
-- partition_spec '' = non-partitioned table.
CREATE TABLE ${controlSchema}.publication_partition (
    publication_id text        NOT NULL REFERENCES ${controlSchema}.publication (publication_id),
    table_name     text        NOT NULL,
    partition_spec text        NOT NULL DEFAULT '',
    old_location   text,
    new_location   text        NOT NULL,
    status         text        NOT NULL CHECK (status IN ('PENDING', 'SWAPPED', 'ROLLED_BACK')),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (publication_id, table_name, partition_spec)
);

-- Pipeline lease, used together with pg_try_advisory_lock (decision D06.4).
CREATE TABLE ${controlSchema}.pipeline_lease (
    lease_name  text        PRIMARY KEY,
    owner       text        NOT NULL,
    acquired_at timestamptz NOT NULL DEFAULT now(),
    expires_at  timestamptz NOT NULL,
    CHECK (expires_at > acquired_at)
);

-- Metrics of each pipeline run (decision D06.6).
-- Reconciliation: rows_read = rows_valid + rows_rejected + rows_deferred + rows_out_of_scope + rows_duplicate.
CREATE TABLE ${controlSchema}.run_metrics (
    run_id              text        PRIMARY KEY,
    dag_run_id          text,
    mode                text        NOT NULL,
    batch_ids           text[]      NOT NULL DEFAULT '{}',
    publication_id      text        REFERENCES ${controlSchema}.publication (publication_id),
    rows_read           bigint      NOT NULL DEFAULT 0,
    rows_valid          bigint      NOT NULL DEFAULT 0,
    rows_rejected       bigint      NOT NULL DEFAULT 0,
    rows_deferred       bigint      NOT NULL DEFAULT 0,
    rows_out_of_scope   bigint      NOT NULL DEFAULT 0,
    rows_duplicate      bigint      NOT NULL DEFAULT 0,
    rows_stale          bigint      NOT NULL DEFAULT 0,
    rows_inserted       bigint      NOT NULL DEFAULT 0,
    rows_updated        bigint      NOT NULL DEFAULT 0,
    inferred_members    bigint      NOT NULL DEFAULT 0,
    overlap_rows        bigint      NOT NULL DEFAULT 0,
    partitions_affected integer     NOT NULL DEFAULT 0,
    rejected_by_reason  jsonb       NOT NULL DEFAULT '{}'::jsonb,
    task_durations      jsonb       NOT NULL DEFAULT '{}'::jsonb,
    status              text        NOT NULL,
    started_at          timestamptz NOT NULL DEFAULT now(),
    finished_at         timestamptz
);

CREATE INDEX raw_batch_status_idx ON ${controlSchema}.raw_batch (status, created_at);
CREATE INDEX publication_status_idx ON ${controlSchema}.publication (status, created_at);
CREATE INDEX warehouse_apply_publication_idx ON ${controlSchema}.warehouse_apply (publication_id);

-- Least privilege for the pipeline runtime account (service-account matrix, section 6.9).
GRANT USAGE ON SCHEMA ${controlSchema} TO analytics_control_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${controlSchema} TO analytics_control_app;
ALTER DEFAULT PRIVILEGES FOR ROLE analytics_control_owner IN SCHEMA ${controlSchema}
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO analytics_control_app;

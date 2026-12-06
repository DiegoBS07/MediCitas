-- =============================================================================
-- scheduler-management — incremental extraction support for the analytics plane
-- (OLAP stage, decisions D01.1–D01.3 and D09.1).
--
--   * appointments.version is now maintained by the database on every UPDATE.
--   * appointments.change_xid records the transaction of the last write: the extractor's
--     watermark (snapshot xmin), immune to clock skew and to long transactions.
--   * ${rolePrefix}_etl_extractor reads every clinic through a dedicated SELECT policy, limited
--     by column grants to the extraction contract: no patient identifiers, free-text reasons,
--     actor subjects, saga ids, clinical notes or audit log.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Change tracking
-- -----------------------------------------------------------------------------
ALTER TABLE appointments ADD COLUMN change_xid xid8 NOT NULL DEFAULT pg_current_xact_id();
COMMENT ON COLUMN appointments.change_xid IS
    'Transaction id (xid8) of the last INSERT/UPDATE. The analytics extractor reads rows with '
    'change_xid >= the previous snapshot xmin, so changes committed late by long transactions are '
    'never skipped (D01.2). Set by default on INSERT and by appointments_track_change on UPDATE.';

CREATE OR REPLACE FUNCTION appointments_track_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    -- Overrides any value written by the statement: the version always advances by exactly one.
    NEW.version := OLD.version + 1;
    NEW.change_xid := pg_current_xact_id();
    RETURN NEW;
END;
$$;
COMMENT ON FUNCTION appointments_track_change() IS
    'Increments appointments.version and stamps change_xid on every UPDATE (D01.1, D01.2).';

-- BEFORE triggers fire in name order: this one runs after appointments_guard_update, so only
-- updates accepted by the state machine are versioned.
CREATE TRIGGER appointments_track_change
    BEFORE UPDATE ON appointments
    FOR EACH ROW EXECUTE FUNCTION appointments_track_change();

CREATE INDEX appointments_change_xid_idx ON appointments (change_xid);
COMMENT ON INDEX appointments_change_xid_idx IS
    'Incremental extraction: range scan over change_xid from the previous watermark (D01.2).';

-- -----------------------------------------------------------------------------
-- Extraction role: every clinic, contract columns only (C4)
-- -----------------------------------------------------------------------------
GRANT USAGE ON SCHEMA ${schema} TO ${rolePrefix}_etl_extractor;

DO $$
DECLARE
    v_table text;
BEGIN
    FOREACH v_table IN ARRAY ARRAY['appointments', 'tenants', 'catalog_services', 'catalog_professionals']
    LOOP
        EXECUTE format(
            'CREATE POLICY etl_extraction ON %I FOR SELECT TO ${rolePrefix}_etl_extractor USING (true)',
            v_table);
    END LOOP;
END;
$$;

GRANT SELECT (id, tenant_id, professional_id, service_id, starts_at, ends_at, status, rescheduled_from_id,
              created_at, updated_at, cancelled_at, outcome_recorded_at, version, change_xid)
    ON appointments TO ${rolePrefix}_etl_extractor;
GRANT SELECT (id, slug, name, timezone, version, replicated_at)
    ON tenants TO ${rolePrefix}_etl_extractor;
GRANT SELECT (id, tenant_id, display_name, specialty_id, status, version, replicated_at)
    ON catalog_professionals TO ${rolePrefix}_etl_extractor;
GRANT SELECT (id, tenant_id, specialty_id, name, duration_minutes, status, version, replicated_at)
    ON catalog_services TO ${rolePrefix}_etl_extractor;

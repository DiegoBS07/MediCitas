-- =============================================================================
-- catalog-service-management — extraction access for the analytics plane
-- (OLAP stage, decisions D01.3 and D09.1).
--
-- ${rolePrefix}_etl_extractor reads the specialties of every clinic (the scheduler replicas carry
-- only specialty_id) through a dedicated SELECT policy and the contract columns (C4).
-- =============================================================================

GRANT USAGE ON SCHEMA ${schema} TO ${rolePrefix}_etl_extractor;

CREATE POLICY etl_extraction ON specialties FOR SELECT TO ${rolePrefix}_etl_extractor USING (true);

GRANT SELECT (id, tenant_id, name) ON specialties TO ${rolePrefix}_etl_extractor;

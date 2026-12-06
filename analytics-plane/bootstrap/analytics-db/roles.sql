-- =============================================================================
-- MediCitas analytics plane — cluster roles of analytics-postgres (idempotent).
-- Executed by bootstrap.sh as the analytics-postgres superuser, before databases.sql.
-- Passwords arrive as psql variables (never stored in the repository).
--
--   hive_metastore_owner     LOGIN    Owns hive_metastore (schematool and the metastore service).
--   airflow_owner            LOGIN    Owns airflow (Airflow metadata, from Etapa 2).
--   superset_owner           LOGIN    Owns superset (Superset metadata, from Etapa 2).
--   analytics_control_owner  NOLOGIN  Owns analytics_control and its schemas. Flyway migrates as the
--                                     superuser with SET ROLE to it (developers' decision, Etapa 1).
--   analytics_control_app    LOGIN    Pipeline runtime account: USAGE + DML only (granted by the
--                                     control migrations, service-account matrix of section 6.9).
-- =============================================================================
\set ON_ERROR_STOP on

CREATE OR REPLACE FUNCTION pg_temp.ensure_role(p_name text, p_login boolean)
RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = p_name) THEN
        EXECUTE format('CREATE ROLE %I', p_name);
    END IF;
    EXECUTE format(
        'ALTER ROLE %I %s NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS INHERIT',
        p_name,
        CASE WHEN p_login THEN 'LOGIN' ELSE 'NOLOGIN' END
    );
END;
$$;

SELECT pg_temp.ensure_role('hive_metastore_owner',    true);
SELECT pg_temp.ensure_role('airflow_owner',           true);
SELECT pg_temp.ensure_role('superset_owner',          true);
SELECT pg_temp.ensure_role('analytics_control_owner', false);
SELECT pg_temp.ensure_role('analytics_control_app',   true);

-- Passwords (re-applied on every run so .env changes take effect). %L quotes safely.
SELECT format('ALTER ROLE %I PASSWORD %L', 'hive_metastore_owner',  :'hive_metastore_pw') \gexec
SELECT format('ALTER ROLE %I PASSWORD %L', 'airflow_owner',         :'airflow_pw')        \gexec
SELECT format('ALTER ROLE %I PASSWORD %L', 'superset_owner',        :'superset_pw')       \gexec
SELECT format('ALTER ROLE %I PASSWORD %L', 'analytics_control_app', :'control_app_pw')    \gexec

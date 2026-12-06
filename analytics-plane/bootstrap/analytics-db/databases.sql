-- =============================================================================
-- MediCitas analytics plane — metadata databases and connection privileges (idempotent).
-- Executed by bootstrap.sh as the analytics-postgres superuser, after roles.sql.
-- One database per consumer, each owned by its own role (decision D07.2).
-- =============================================================================
\set ON_ERROR_STOP on

CREATE TEMP TABLE metadata_databases (
    db_name    text PRIMARY KEY,
    owner_role text NOT NULL
);

INSERT INTO metadata_databases VALUES
    ('hive_metastore',    'hive_metastore_owner'),
    ('airflow',           'airflow_owner'),
    ('superset',          'superset_owner'),
    ('analytics_control', 'analytics_control_owner');

-- CREATE DATABASE cannot run inside a function or transaction block: use \gexec.
SELECT format('CREATE DATABASE %I OWNER %I ENCODING ''UTF8'' TEMPLATE template0', db_name, owner_role)
FROM metadata_databases d
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = d.db_name) \gexec

SELECT format('ALTER DATABASE %I OWNER TO %I', db_name, owner_role) FROM metadata_databases \gexec
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', db_name) FROM metadata_databases \gexec

-- The owners connect to their own database by ownership. The control database is owned by a
-- NOLOGIN role, so its runtime account needs an explicit CONNECT.
GRANT CONNECT ON DATABASE analytics_control TO analytics_control_app;

-- Per-database hardening: nobody but the database owner creates objects in public (PostgreSQL 15+
-- already makes public owned by pg_database_owner; this also removes USAGE from PUBLIC).
\connect hive_metastore
REVOKE ALL ON SCHEMA public FROM PUBLIC;
\connect airflow
REVOKE ALL ON SCHEMA public FROM PUBLIC;
\connect superset
REVOKE ALL ON SCHEMA public FROM PUBLIC;
\connect analytics_control
REVOKE ALL ON SCHEMA public FROM PUBLIC;

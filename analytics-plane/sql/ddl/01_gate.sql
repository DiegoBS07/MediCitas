-- Publication gate of one execution space (decision D05.3, contract C6).
-- Two auxiliary tables own the immutable one-row directories meta/gate/open and meta/gate/locked.
-- publication_gate points at one of them; opening or closing the gate is a single atomic
-- ALTER TABLE ... SET LOCATION (Etapa 7). The exposed views (C8) raise an error unless it reads OPEN.

CREATE TABLE IF NOT EXISTS medicitas_meta${env_suffix}.publication_gate_open (state STRING)
  USING PARQUET
  LOCATION '${lake_root}/meta/gate/open';

-- Rewrites the same single row on every run (idempotent).
INSERT OVERWRITE TABLE medicitas_meta${env_suffix}.publication_gate_open SELECT 'OPEN';

CREATE TABLE IF NOT EXISTS medicitas_meta${env_suffix}.publication_gate_locked (state STRING)
  USING PARQUET
  LOCATION '${lake_root}/meta/gate/locked';

INSERT OVERWRITE TABLE medicitas_meta${env_suffix}.publication_gate_locked SELECT 'LOCKED';

-- Created OPEN only the first time: IF NOT EXISTS never reopens a gate left closed by an
-- interrupted publication (its recovery belongs to Etapa 7).
CREATE TABLE IF NOT EXISTS medicitas_meta${env_suffix}.publication_gate (state STRING)
  USING PARQUET
  LOCATION '${lake_root}/meta/gate/open';

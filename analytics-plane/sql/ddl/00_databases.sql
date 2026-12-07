-- Catalog databases of one execution space (contracts C1, C2 and C6).
-- Run by warehouse-ddl once per space with --hivevar env_suffix=<''|_test|_perf> and
-- --hivevar lake_root=<space root>. Idempotent: IF NOT EXISTS never alters an existing database.
-- Every name is fully qualified: the Thrift Server runs with singleSession=true (Etapa 0, step 0.4).

CREATE DATABASE IF NOT EXISTS medicitas_stage${env_suffix}
  COMMENT 'MediCitas analytics: validated staging batches and quarantine'
  LOCATION '${lake_root}/staging';

CREATE DATABASE IF NOT EXISTS medicitas_dw${env_suffix}
  COMMENT 'MediCitas analytics: dimensional warehouse and exposed views'
  LOCATION '${lake_root}/warehouse';

CREATE DATABASE IF NOT EXISTS medicitas_meta${env_suffix}
  COMMENT 'MediCitas analytics: publication gate, load status and pipeline runs'
  LOCATION '${lake_root}/meta';

-- Create databases for Airflow and Superset metadata
SELECT 'CREATE DATABASE airflow_meta'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow_meta')\gexec

SELECT 'CREATE DATABASE superset_meta'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'superset_meta')\gexec

-- Phase 1 DDL. Runs once on a fresh Postgres 16 data dir via
-- /docker-entrypoint-initdb.d/init.sql.
--
-- Header mapping confirmed against the CSVs:
--   openb_node: sn,cpu_milli,memory_mib,gpu,model
--   openb_pod : name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,
--               pod_phase,creation_time,deletion_time,scheduled_time
-- NOTE: gpu_milli is kept as an extra column (user-approved deviation
-- from the fixed schema).

CREATE TABLE IF NOT EXISTS openb_node (
    sn          varchar(64) PRIMARY KEY,
    cpu_milli   int,
    memory_mib  int,
    gpu         smallint,
    model       varchar(40)
);

CREATE TABLE IF NOT EXISTS openb_pod (
    name            varchar(128) PRIMARY KEY,
    cpu_milli       int,
    memory_mib      int,
    num_gpu         int,
    gpu_milli       int,
    gpu_spec        varchar(128),
    qos             varchar(32),
    pod_phase       varchar(40),
    creation_time   bigint,
    scheduled_time  bigint,
    deletion_time   bigint
);

ALTER TABLE openb_node REPLICA IDENTITY FULL;
ALTER TABLE openb_pod  REPLICA IDENTITY FULL;

-- Debezium replication role (dev credential; matches DEBEZIUM_PASSWORD
-- in .env). Fixed by the project constraints.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'debezium') THEN
        CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD 'debezium';
    END IF;
END
$$;

GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON openb_node, openb_pod TO debezium;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_publication') THEN
        CREATE PUBLICATION dbz_publication FOR TABLE openb_node, openb_pod;
    END IF;
END
$$;

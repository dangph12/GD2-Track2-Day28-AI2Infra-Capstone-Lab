\getenv cdc_password CDC_PASSWORD
\getenv ingest_password INGEST_DB_PASSWORD
\getenv agent_app_password AGENT_APP_DB_PASSWORD
\getenv agent_state_password AGENT_STATE_DB_PASSWORD
\getenv airflow_password AIRFLOW_DB_PASSWORD
\getenv litellm_password LITELLM_DB_PASSWORD
\getenv langfuse_password LANGFUSE_DB_PASSWORD

-- Roles (least privilege; idempotent)
SELECT format('CREATE ROLE cdc LOGIN REPLICATION PASSWORD %L', :'cdc_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'cdc')
\gexec
SELECT format('CREATE ROLE ingest LOGIN PASSWORD %L', :'ingest_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ingest')
\gexec
SELECT format('CREATE ROLE agent_app LOGIN PASSWORD %L', :'agent_app_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'agent_app')
\gexec
SELECT format('CREATE ROLE agent_state LOGIN PASSWORD %L', :'agent_state_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'agent_state')
\gexec
SELECT format('CREATE ROLE airflow LOGIN PASSWORD %L', :'airflow_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'airflow')
\gexec
SELECT format('CREATE ROLE litellm LOGIN PASSWORD %L', :'litellm_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'litellm')
\gexec
SELECT format('CREATE ROLE langfuse LOGIN PASSWORD %L', :'langfuse_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'langfuse')
\gexec

-- Additional databases
SELECT format('CREATE DATABASE airflow OWNER airflow')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')
\gexec
SELECT format('CREATE DATABASE litellm OWNER litellm')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'litellm')
\gexec
SELECT format('CREATE DATABASE langfuse OWNER langfuse')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'langfuse')
\gexec
SELECT format('CREATE DATABASE agent OWNER agent_state')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'agent')
\gexec

-- Capstone DB schema
\connect capstone

CREATE EXTENSION IF NOT EXISTS vector;

CREATE SCHEMA IF NOT EXISTS crm;
CREATE SCHEMA IF NOT EXISTS erp;
CREATE SCHEMA IF NOT EXISTS serving;

CREATE TABLE IF NOT EXISTS crm.accounts (
    id text PRIMARY KEY,
    display_name text NOT NULL,
    region text NOT NULL,
    segment text NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
    status text NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
    credit_vnd bigint NOT NULL CHECK (credit_vnd >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS erp.orders (
    id text PRIMARY KEY,
    account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
    status text NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS erp.credit_requests (
    id text PRIMARY KEY,
    account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    requested_vnd bigint NOT NULL CHECK (requested_vnd > 0),
    reason text NOT NULL,
    status text NOT NULL CHECK (status IN ('submitted', 'approved', 'rejected')),
    idempotency_key text NOT NULL UNIQUE,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS serving.account_features (
    account_id text PRIMARY KEY,
    region text NOT NULL,
    segment text NOT NULL,
    status text NOT NULL,
    credit_vnd bigint NOT NULL,
    confirmed_order_count bigint NOT NULL DEFAULT 0,
    confirmed_total_vnd bigint NOT NULL DEFAULT 0,
    open_credit_requests bigint NOT NULL DEFAULT 0,
    gold_version bigint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- Full row images for Debezium UPDATE/DELETE events
ALTER TABLE crm.accounts REPLICA IDENTITY FULL;
ALTER TABLE erp.orders REPLICA IDENTITY FULL;
ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;

-- Logical replication publication for Debezium
SELECT 'CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests'
WHERE NOT EXISTS (
    SELECT FROM pg_publication WHERE pubname = 'day28_publication'
)
\gexec

GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;
GRANT USAGE ON SCHEMA crm, erp TO cdc, agent_app;
GRANT USAGE ON SCHEMA serving TO agent_app;
GRANT USAGE, CREATE ON SCHEMA serving TO ingest;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO cdc;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA serving TO agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA serving TO ingest;

ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA crm, erp
    GRANT SELECT ON TABLES TO cdc, agent_app;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA serving
    GRANT SELECT ON TABLES TO agent_app;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA serving
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO ingest;

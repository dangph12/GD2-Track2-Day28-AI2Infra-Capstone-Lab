-- Roles (least privilege; passwords injected via psql -v from init.sh)
CREATE ROLE cdc WITH LOGIN REPLICATION PASSWORD :'cdc_password';
CREATE ROLE ingest WITH LOGIN PASSWORD :'ingest_password';
CREATE ROLE agent_app WITH LOGIN PASSWORD :'agent_app_password';
CREATE ROLE agent_state WITH LOGIN PASSWORD :'agent_state_password';
CREATE ROLE airflow WITH LOGIN PASSWORD :'airflow_password';
CREATE ROLE litellm WITH LOGIN PASSWORD :'litellm_password';
CREATE ROLE langfuse WITH LOGIN PASSWORD :'langfuse_password';

-- Additional databases
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE litellm OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE DATABASE agent OWNER agent_state;

-- Capstone DB schema
\connect capstone

CREATE EXTENSION IF NOT EXISTS vector;

CREATE SCHEMA IF NOT EXISTS crm;
CREATE SCHEMA IF NOT EXISTS erp;
CREATE SCHEMA IF NOT EXISTS serving;

CREATE TABLE crm.accounts (
    id           text PRIMARY KEY,
    display_name text NOT NULL,
    region       text NOT NULL,
    segment      text NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
    status       text NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
    credit_vnd   bigint NOT NULL CHECK (credit_vnd >= 0),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE erp.orders (
    id         text PRIMARY KEY,
    account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
    status     text NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE erp.credit_requests (
    id              text PRIMARY KEY,
    account_id      text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    requested_vnd   bigint NOT NULL CHECK (requested_vnd > 0),
    reason          text NOT NULL,
    status          text NOT NULL CHECK (status IN ('submitted', 'approved', 'rejected')),
    idempotency_key text NOT NULL UNIQUE,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE serving.account_features (
    account_id          text PRIMARY KEY,
    display_name        text NOT NULL,
    region              text NOT NULL,
    segment             text NOT NULL,
    status              text NOT NULL,
    credit_vnd          bigint NOT NULL,
    confirmed_orders    integer NOT NULL DEFAULT 0,
    confirmed_total_vnd bigint NOT NULL DEFAULT 0,
    open_requests       integer NOT NULL DEFAULT 0,
    gold_version        integer NOT NULL DEFAULT 0,
    updated_at          timestamptz NOT NULL DEFAULT now()
);

-- Full row images for Debezium UPDATE/DELETE events
ALTER TABLE crm.accounts REPLICA IDENTITY FULL;
ALTER TABLE erp.orders REPLICA IDENTITY FULL;
ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;

-- Logical replication publication for Debezium
CREATE PUBLICATION day28_publication FOR TABLE
    crm.accounts,
    erp.orders,
    erp.credit_requests;

-- Grants: cdc (REPLICATION + SELECT on source tables)
GRANT CONNECT ON DATABASE capstone TO cdc;
GRANT USAGE ON SCHEMA crm, erp TO cdc;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO cdc;

-- Grants: ingest (write serving.*)
GRANT CONNECT ON DATABASE capstone TO ingest;
GRANT USAGE, CREATE ON SCHEMA serving TO ingest;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA serving TO ingest;

-- Grants: agent_app (read crm/erp/serving, INSERT-only on erp.credit_requests)
GRANT CONNECT ON DATABASE capstone TO agent_app;
GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp, serving TO agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;

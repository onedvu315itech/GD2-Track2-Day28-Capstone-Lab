-- Checkpoint 1 Postgres initialization: 7 least-privilege roles, 5 databases,
-- capstone schemas/tables, logical replication publication, and RBAC grants.

CREATE ROLE cdc WITH LOGIN REPLICATION PASSWORD :'cdc_password';
CREATE ROLE ingest WITH LOGIN PASSWORD :'ingest_password';
CREATE ROLE agent_app WITH LOGIN PASSWORD :'app_password';
CREATE ROLE airflow WITH LOGIN PASSWORD :'airflow_password';
CREATE ROLE litellm WITH LOGIN PASSWORD :'litellm_password';
CREATE ROLE langfuse WITH LOGIN PASSWORD :'langfuse_password';
CREATE ROLE agent_state WITH LOGIN PASSWORD :'agent_password';

CREATE DATABASE capstone;
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE litellm OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE DATABASE agent OWNER agent_state;

REVOKE ALL ON DATABASE capstone FROM PUBLIC;
REVOKE ALL ON DATABASE airflow FROM PUBLIC;
REVOKE ALL ON DATABASE litellm FROM PUBLIC;
REVOKE ALL ON DATABASE langfuse FROM PUBLIC;
REVOKE ALL ON DATABASE agent FROM PUBLIC;

GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;
GRANT CONNECT ON DATABASE airflow TO airflow;
GRANT CONNECT ON DATABASE litellm TO litellm;
GRANT CONNECT ON DATABASE langfuse TO langfuse;
GRANT CONNECT ON DATABASE agent TO agent_state;

\c capstone

CREATE EXTENSION IF NOT EXISTS vector;

CREATE SCHEMA IF NOT EXISTS crm;
CREATE SCHEMA IF NOT EXISTS erp;
CREATE SCHEMA IF NOT EXISTS serving;

CREATE TABLE crm.accounts (
  id text PRIMARY KEY,
  display_name text NOT NULL,
  region text NOT NULL,
  segment text NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
  status text NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
  credit_vnd bigint NOT NULL CHECK (credit_vnd >= 0),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE erp.orders (
  id text PRIMARY KEY,
  account_id text NOT NULL REFERENCES crm.accounts(id),
  amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
  status text NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE erp.credit_requests (
  id text PRIMARY KEY,
  account_id text NOT NULL REFERENCES crm.accounts(id),
  requested_vnd bigint NOT NULL CHECK (requested_vnd > 0),
  reason text NOT NULL,
  status text NOT NULL CHECK (status IN ('submitted', 'approved', 'rejected')),
  idempotency_key text NOT NULL UNIQUE,
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE serving.account_features (
  account_id text PRIMARY KEY,
  display_name text NOT NULL,
  region text NOT NULL,
  segment text NOT NULL,
  status text NOT NULL,
  credit_vnd bigint NOT NULL,
  confirmed_orders_count bigint NOT NULL DEFAULT 0,
  confirmed_total_vnd bigint NOT NULL DEFAULT 0,
  open_credit_requests bigint NOT NULL DEFAULT 0,
  gold_version bigint NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE crm.accounts REPLICA IDENTITY FULL;
ALTER TABLE erp.orders REPLICA IDENTITY FULL;
ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;

CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;

REVOKE ALL ON SCHEMA crm, erp, serving FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA crm, erp, serving FROM PUBLIC;

GRANT USAGE ON SCHEMA crm, erp TO cdc;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO cdc;
ALTER DEFAULT PRIVILEGES IN SCHEMA crm GRANT SELECT ON TABLES TO cdc;
ALTER DEFAULT PRIVILEGES IN SCHEMA erp GRANT SELECT ON TABLES TO cdc;

GRANT USAGE, CREATE ON SCHEMA serving TO ingest;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA serving TO ingest;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA serving TO ingest;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT ALL PRIVILEGES ON TABLES TO ingest;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT ALL PRIVILEGES ON SEQUENCES TO ingest;

GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp, serving TO agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA crm GRANT SELECT ON TABLES TO agent_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA erp GRANT SELECT ON TABLES TO agent_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT ON TABLES TO agent_app;

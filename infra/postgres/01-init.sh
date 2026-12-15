#!/usr/bin/env bash
(
  set -euo pipefail
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -v cdc_password="$CDC_PASSWORD" \
    -v ingest_password="$INGEST_DB_PASSWORD" \
    -v app_password="$APP_DB_PASSWORD" \
    -v airflow_password="$AIRFLOW_DB_PASSWORD" \
    -v litellm_password="$LITELLM_DB_PASSWORD" \
    -v langfuse_password="$LANGFUSE_DB_PASSWORD" \
    -v agent_password="$AGENT_DB_PASSWORD" \
    -f /etc/postgres-init/init.sql
)

# Sub-Plan · Checkpoint 3: Lakehouse Pipeline & Airflow Orchestration

**Goal:** Build the stateless HTTP `pipeline` service (Bronze/Silver/Gold Delta tables on MinIO, ODCS YAML data contracts with quarantine, OpenLineage events, Postgres serving publish, and document embedding to Qdrant) and schedule it via Airflow 2.11.

**Prerequisites:** Checkpoints 1 & 2 passing (MinIO, Qdrant, LiteLLM `embed`, Kafka `vin.*` topics).

---

## 1. Files to Create

1. **`services/pipeline/` (FastAPI, Python 3.12, DuckDB, `deltalake`, `pyarrow`, `confluent-kafka`/`kafka-python`, `qdrant-client`, `prometheus-client`)**
   - Auth: Bearer `PIPELINE_TOKEN` on all `POST /steps/*` endpoints.
   - **Structured data endpoints (`POST /steps/{step}` with `{airflow_run_id}`):**
     - `bronze`: Consumes new offsets from `vin.crm.accounts`, `vin.erp.orders`, `vin.erp.credit_requests`, appends to Delta `s3://lake/bronze/cdc`, tracks committed offsets so replay never duplicates rows. Returns `{"changed": true|false, "rows": n}`.
     - `silver`: Deduplicates Bronze to latest record per PK into Delta `silver/accounts`, `silver/orders`, `silver/credit_requests`; handles `op="d"` deletes and ignores tombstones.
     - `contract`: Runs **≥15 SQL checks** defined in `contracts/silver_contract.yaml` (ODCS style, each query returns violation count; 0 = pass): unique PKs, non-empty strings, valid `status`/`segment`, non-negative amounts, **segment credit caps** (`sme <= 400M`, `mid <= 2B`, `enterprise <= 10B`), valid FKs, non-empty tables. Writes report to `contracts/` and failing rows to `quarantine/`. Returns **HTTP 422** on any violation.
     - `gold`: Uses DuckDB over Silver to compute `gold/account_facts` (consistent definition of `confirmed_total_vnd` = `confirmed` + `paid`, documented in `docs/`) and `gold/region_summary`, writes to Delta (incrementing Delta table version).
     - `publish`: Upserts `serving.account_features` in Postgres (using `ingest` role) and writes `manifests/latest.json` (`gold_version`, `published_at`, `cdc_delay_seconds`).
   - **Document pipeline endpoints:**
     - `docs_bronze` → `docs_silver` → `docs_contract` (required fields + valid `min_role` in `viewer|analyst|admin`) → `docs_embed` (calls LiteLLM `POST /v1/embeddings` model `embed` → upserts into Qdrant collection `docs` with payload `doc_id`, `title`, `category`, `min_role`, `content`).
   - **OpenLineage**: Every step writes `START` and `COMPLETE`/`FAIL` RunEvents with output `rowCount` to `s3://lake/lineage/YYYYMMDD/*.json`.
   - **Read & Metrics endpoints:**
     - `GET /health`, `GET /publication`, `GET /facts/{account_id}`, `GET /gold/region_summary`, `GET /tables`, `GET /lineage/events?limit=20`, `GET /metrics`.
     - Metrics: `day28_pipeline_steps_total{step,outcome}`, `day28_pipeline_gold_version`, `day28_pipeline_published_seconds`, `day28_pipeline_cdc_delay_seconds`.
2. **`services/airflow/dags/`**
   - `dag_lakehouse_cdc.py` (schedule: `* * * * *`, `max_active_runs=1`, `catchup=False`):
     - `bronze` (ShortCircuitOperator: stops cleanly if `changed=false`) → `silver` → `contract` (`retries=0`, fails on HTTP 422) → `gold` → `publish`.
   - `dag_documents_qdrant.py` (schedule: `*/10 * * * *`, `max_active_runs=1`, `catchup=False`):
     - `docs_bronze` → `docs_silver` → `docs_contract` (`retries=0`) → `docs_embed`.
3. **`docker-compose.yml` additions (profile: `data`)**
   - `pipeline` (`127.0.0.1:28116:8000`, `core-net` + `agents-net` + `obs-net`, `mem_limit: 2g`).
   - `airflow-init` (one-shot DB migrate + admin user).
   - `airflow-webserver` (`apache/airflow:2.11.1-python3.11`, `127.0.0.1:28102:8080`, `LocalExecutor`, Postgres `airflow` DB, `mem_limit: 1800m`).
   - `airflow-scheduler` (same image, `mem_limit: 1800m`).

---

## 2. Verification & Evidence (`evidence/cp3-lakehouse.txt`)

Verify all 5 critical checks from [guides/PHASES.md](../guides/PHASES.md):
1. **End-to-end CDC → Gold**: Update `credit_vnd` for `C-1001` in Postgres → within 1–2 min `gold_version` increments and `GET /facts/C-1001` reflects the new value.
2. **Contract gate**: Set `credit_vnd` above segment cap for one account → DAG fails at `contract` (HTTP 422), `gold` & `publish` marked `upstream_failed`, `gold_version` **unchanged**, quarantine file created. Fix value → next run succeeds and publishes.
3. **Delete propagation**: Delete a test account in Postgres → disappears from `gold/account_facts` and `GET /facts/<id>` returns 404.
4. **Idempotent replay**: Trigger `POST /steps/bronze` twice with no new events → row count unchanged and `changed=false`.
5. **Semantic search**: Embed `"Ai được phê duyệt hạn mức tín dụng?"` via LiteLLM `embed` and query Qdrant `docs` → top hits return the credit approval policy document.

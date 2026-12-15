# Sub-Plan · Checkpoint 1: Core Infrastructure, Stores, Embedding & AI Gateway

**Goal:** Stand up the foundational Docker Compose stack (`postgres`, `minio`, `qdrant`, `vllm-embedding`, `litellm`) with reproducible secret bootstrap, networks, healthchecks, and verified LLM + 384-dim embedding calls.

---

## 1. Files to Create

1. **`scripts/init-env.sh` (or `.py` cross-platform)**
   - Generates `.env` from `.env.example` with random ≥24-char secrets for every variable (idempotent: does not overwrite existing `.env` unless `--force`).
   - Ensures `.llm.env` exists (prompts or fails clearly if `LLM_API_KEY` / `LLM_MODEL` are unset).
2. **`scripts/download-model.py`**
   - Downloads `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` (384-dim multilingual) into `./models/paraphrase-multilingual-MiniLM-L12-v2` (idempotent; skips if already present).
   - Add `models/` to `.gitignore`.
3. **`infra/postgres/init.sql`**
   - Creates databases: `capstone`, `airflow`, `litellm`, `langfuse`, `agent`.
   - Creates least-privilege roles with passwords from environment/init script:
     - `cdc` (`REPLICATION` + `SELECT` on `crm.*`, `erp.*`)
     - `ingest` (read/write on `serving.*`)
     - `agent_app` (`SELECT` on `crm.*`, `erp.*`, `serving.*`; `INSERT` only on `erp.credit_requests`)
     - `airflow`, `litellm`, `langfuse`, `agent_state` (each owns only its respective DB).
   - In `capstone` DB:
     - Enables `CREATE EXTENSION IF NOT EXISTS vector;`
     - Creates schemas `crm`, `erp`, `serving`.
     - Creates tables `crm.accounts`, `erp.orders`, `erp.credit_requests`, `serving.account_features` matching [docs/DATA-SPEC.md](../docs/DATA-SPEC.md).
     - Creates logical replication publication `day28_publication` for `crm.accounts`, `erp.orders`, `erp.credit_requests` (`REPLICA IDENTITY FULL` on all three so deletes carry key/data cleanly).
4. **`infra/litellm/config.yaml`**
   - Model `llm` → `os.environ/LLM_MODEL` with `api_key: os.environ/LLM_API_KEY` (supports OpenRouter/OpenAI/Anthropic cleanly; include `model_info` fallback pricing if needed).
   - Model `embed` → `openai/embed` pointing to `http://vllm-embedding:8000/v1`, `mode: embedding`, `input_cost_per_token: 0`, `output_cost_per_token: 0`.
   - `litellm_settings`: enable Prometheus callback (`callbacks: ["prometheus"]`), DB spend tracking.
5. **`docker-compose.yml` (initial `core` + gateway/model services)**
   - Project name: `vin-day28`.
   - Networks: `core-net`, `agents-net`, `obs-net`, `sandbox-net` (`internal: true`), `models` (`internal: true`).
   - Services in this checkpoint:
     - `postgres` (`pgvector/pgvector:pg16`, `-c wal_level=logical -c max_replication_slots=10 -c max_wal_senders=10`, no host port, `mem_limit: 1g`).
     - `minio` (pinned tag, `127.0.0.1:28103:9000`, `127.0.0.1:28104:9001`, `mem_limit: 800m`) + one-shot `minio-init` creating buckets `lake`, `artifacts`, `langfuse`.
     - `qdrant` (`qdrant/qdrant:v1.20.3`, `127.0.0.1:28107:6333`, `QDRANT__SERVICE__API_KEY`, `mem_limit: 1g`).
     - `vllm-embedding` (`vllm/vllm-openai-cpu:v0.35.0`, `--runner pooling --served-model-name embed --max-model-len 512`, `./models` mounted `:ro`, `models` network only, `mem_limit: 5g`, `start_period: 60s`).
     - `litellm` (`ghcr.io/berriai/litellm:v1.111.0`, `127.0.0.1:28108:4000`, on `core-net`, `agents-net`, `models`, `obs-net`, reads `.llm.env`, `mem_limit: 2g`).
6. **`Makefile`**
   - Targets: `models`, `up`, `stop`, `status`, `verify`, `test`.
   - `scripts/wait-ready.py` to poll service healthchecks without hanging on one-shot init containers.

---

## 2. Virtual Keys Bootstrap

- Create an idempotent bootstrap script (`scripts/bootstrap-litellm.py`) that uses `LITELLM_MASTER_KEY` to ensure virtual keys exist with budgets:
  - `agent-api` key (budget `$1.00`)
  - `research-agent` key (budget `$0.50`)
  - `pipeline` / `mcp-knowledge` key (for `embed`)

---

## 3. Verification & Evidence (`evidence/cp1-core.txt`)

Run and capture output to `evidence/cp1-core.txt` (redacting any secrets):
1. `pg_isready` succeeds; `\dx` in `capstone` shows `vector`; `SHOW wal_level;` returns `logical`; publication `day28_publication` lists all 3 tables.
2. MinIO buckets `lake`, `artifacts`, `langfuse` exist.
3. Qdrant returns `401` without `api-key` header and `200` with valid `api-key`.
4. LiteLLM `/health/liveliness` returns `200`; invalid key returns `401`.
5. `POST /v1/chat/completions` with `model: "llm"` and virtual key returns a valid Vietnamese response.
6. `POST /v1/embeddings` with `model: "embed"` returns a **384-dimensional** vector.
7. `GET /metrics/` (with trailing slash) returns `litellm_*` metrics.

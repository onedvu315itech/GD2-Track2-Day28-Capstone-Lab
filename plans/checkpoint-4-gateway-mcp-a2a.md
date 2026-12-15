# Sub-Plan · Checkpoint 4: Shared JWT Auth, 3 MCP Servers, LiteLLM `/mcp` & A2A Research Agent

**Goal:** Implement two-layer JWT/RBAC enforcement, build all 3 streamable-HTTP MCP servers (`mcp-data`, `mcp-knowledge`, `mcp-actions`), expose them via LiteLLM `/mcp` with JWT forwarding, and build the A2A `research-agent`.

**Prerequisites:** Checkpoints 1 & 3 passing (Postgres, LiteLLM, `pipeline` Gold API, Qdrant `docs` populated).

---

## 1. Files to Create

1. **`services/shared/auth.py`**
   - HS256 JWT mint & verify (`iss="vin-day28"`, required claims `sub`, `role`, `iat`, `exp`).
   - Canonical RBAC matrix matching [docs/API-SPEC.md](../docs/API-SPEC.md):
     - `viewer`: `describe_dataset`, `read_crm`, `query_gold`, `get_lineage`, `search_documents`, `get_document`, `run_python`.
     - `analyst` / `admin`: all tools including `read_erp`, `create_credit_request`, `ask_research_agent`.
     - `research`: `describe_dataset`, `search_documents`, `get_document`.
   - Role hierarchy for document filtering: `viewer` (0) < `analyst` (1) < `admin` (2); `research` sees `viewer` + `analyst` policy docs (or configured per spec, never `admin`-only secrets).
2. **`services/mcp-data/` (port `28112`, Streamable HTTP `/mcp`, `mem_limit: 384m`)**
   - Independently extracts and verifies `Authorization: Bearer <jwt>` on every tool call; rejects unauthorized roles (e.g., `viewer` calling `read_erp` → error/403).
   - 5 read-only tools with clear docstrings:
     - `describe_dataset(name?)`
     - `read_crm(account_id?, region?, segment?, limit?)` (Postgres `agent_app` role)
     - `read_erp(account_id?, kind="orders"|"credit_requests", status?, limit?)` (`analyst`/`admin` only)
     - `query_gold(view="account_facts"|"region_summary", account_id?)` (calls `pipeline` HTTP API, includes `gold_version`)
     - `get_lineage(limit=20)` (calls `pipeline` `/lineage/events`)
   - `GET /health`, `GET /metrics`.
3. **`services/mcp-knowledge/` (port `28113`, Streamable HTTP `/mcp`, `mem_limit: 384m`)**
   - Independently verifies forwarded JWT.
   - 2 tools:
     - `search_documents(query, top_k=5, category?)`: embeds `query` via LiteLLM `POST /v1/embeddings` (`model="embed"`), queries Qdrant `docs` with a **Qdrant payload filter** on `min_role <= caller_role` (never post-filtered in Python).
     - `get_document(doc_id)`: fetches document and enforces `min_role <= caller_role`.
   - `GET /health`, `GET /metrics`.
4. **`services/mcp-actions/` (port `28114`, Streamable HTTP `/mcp`, `mem_limit: 384m`)**
   - Independently verifies forwarded JWT (`analyst` or `admin` only; `viewer` rejected).
   - 1 write tool:
     - `create_credit_request(account_id, requested_vnd, reason, idempotency_key)`:
       - Validates `0 < requested_vnd <= 5_000_000_000`, `8 <= len(idempotency_key) <= 80`, and `account_id` exists in `crm.accounts`.
       - Deterministic `request_id = f"R-{hash_from_key}"`.
       - Inserts into `erp.credit_requests` using `agent_app` role with `ON CONFLICT (idempotency_key) DO NOTHING`.
       - Returns `{request_id, status: "submitted", created: bool, idempotent_replay: bool}`.
   - `GET /health`, `GET /metrics`.
5. **LiteLLM `/mcp` wiring (`infra/litellm/config.yaml`)**
   - Register `mcp-data`, `mcp-knowledge`, `mcp-actions` under LiteLLM MCP gateway with user `Authorization` header pass-through.
6. **`services/research-agent/` (port `28111`, `a2a-sdk`, `mem_limit: 384m`)**
   - `GET /.well-known/agent-card.json` (public, no auth required): returns name, description, skills, URL.
   - `POST /` JSON-RPC (requires `Authorization: Bearer <A2A_TOKEN>`):
     - Transitions task state `working` → mints short-TTL `research` JWT → calls `mcp-knowledge` (`search_documents` / `get_document`) → synthesizes Vietnamese answer via LiteLLM `llm` with `[DOC-...]` citations → returns `completed` with artifacts `answer` and `sources` (or `failed` with error message, never hangs).
   - `GET /health`, `GET /metrics` (`day28_a2a_tasks_total{outcome}`).

---

## 2. Verification & Evidence (`evidence/cp4-mcp-a2a.txt`)

1. MCP `tools/list` via LiteLLM `/mcp` lists all 8 tools (`describe_dataset`, `read_crm`, `read_erp`, `query_gold`, `get_lineage`, `search_documents`, `get_document`, `create_credit_request`).
2. **Direct RBAC test**: `viewer` JWT calling `read_erp` directly on `mcp-data:28112` is rejected; `analyst` JWT succeeds.
3. **Qdrant RBAC filter test**: `viewer` calling `search_documents` never receives `min_role="analyst"` documents; `analyst` does.
4. **Idempotency test**: `analyst` calls `create_credit_request` twice with the same `idempotency_key` → returns the same `request_id`, second call has `idempotent_replay=true`, Postgres has exactly 1 row.
5. **A2A test**: `GET http://127.0.0.1:28111/.well-known/agent-card.json` returns 200 without token; `POST /` without `A2A_TOKEN` returns 401; with `A2A_TOKEN` returns Vietnamese policy answer with `[DOC-...]` citations.

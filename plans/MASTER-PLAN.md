# Master Build Plan — Capstone Day 28 (Internal Data Assistant)

This plan breaks the 22-container Docker Compose platform (`vin-day28`) into **7 sequential checkpoints**, ordered strictly bottom-up by dependency from the C3 architecture diagram ([overview.png](../assets/diagrams/overview.png)). Each checkpoint has its own standalone sub-plan, deliverables, verification checks, and evidence file in `evidence/`.

---

## 1. Dependency-Ordered Build Sequence

```mermaid
flowchart LR
    C1["Checkpoint 1: Core Infra, Stores, vLLM & LiteLLM"] --> C2["Checkpoint 2: Seed Data & Debezium CDC"]
    C2 --> C3["Checkpoint 3: Lakehouse Pipeline & Airflow"]
    C1 --> C4["Checkpoint 4: JWT Auth, 3 MCP Servers & A2A"]
    C3 --> C4
    C4 --> C5["Checkpoint 5: Sandbox Runner & Agent API"]
    C1 --> C6["Checkpoint 6: Prometheus, Grafana & Langfuse"]
    C5 --> C6
    C6 --> C7["Checkpoint 7: Acceptance Tests & Submission"]
```

| Stage | Sub-Plan | Diagram Zones | Containers / Components Built | Evidence Artifact |
|---|---|---|---|---|
| **Checkpoint 1** | [checkpoint-1-core.md](checkpoint-1-core.md) | Core Infra, Models, AI Gateway | Compose skeleton, `Makefile`, `init-env`, `postgres`, `minio`, `qdrant`, `vllm-embedding`, `litellm` | `evidence/cp1-core.txt` |
| **Checkpoint 2** | [checkpoint-2-data-cdc.md](checkpoint-2-data-cdc.md) | Data (Left) | Deterministic data generator, DB loader, `kafka`, `connect` (Debezium), `register-cdc` | `evidence/cp2-cdc.txt` |
| **Checkpoint 3** | [checkpoint-3-lakehouse-airflow.md](checkpoint-3-lakehouse-airflow.md) | Data (Right) | `pipeline` (Delta + DuckDB + ODCS contracts + OpenLineage + Qdrant embed), `airflow`, `airflow-scheduler` | `evidence/cp3-lakehouse.txt` |
| **Checkpoint 4** | [checkpoint-4-gateway-mcp-a2a.md](checkpoint-4-gateway-mcp-a2a.md) | MCP, AI Gateway (`/mcp`), A2A | Shared JWT/RBAC lib, `mcp-data`, `mcp-knowledge`, `mcp-actions`, LiteLLM `/mcp` wiring, `research-agent` | `evidence/cp4-mcp-a2a.txt` |
| **Checkpoint 5** | [checkpoint-5-agent-sandbox.md](checkpoint-5-agent-sandbox.md) | Agent | `sandbox-runner`, `agent-api` (LangChain/LangGraph + Postgres checkpoint + HITL) | `evidence/cp5-agent.txt` |
| **Checkpoint 6** | [checkpoint-6-observability.md](checkpoint-6-observability.md) | Observability | `clickhouse`, `redis`, `langfuse-web`, `langfuse-worker`, `prometheus` (+ SLO rules), `grafana` (≥12 panels) | `evidence/cp6-observability.txt` |
| **Checkpoint 7** | [checkpoint-7-integration-submission.md](checkpoint-7-integration-submission.md) | Full System | Automated 10-case `make test`, `make verify`, clean-slate 3× run, secret scan, `submission/REPORT.md` | `evidence/cp7-test-run-{1,2,3}.txt` |

---

## 2. Target Repository Layout

```text
.
├── docker-compose.yml          # 22 services, profiles: core, data, agents, observability
├── Makefile                    # make models | up | stop | status | verify | test
├── scripts/
│   ├── init-env.sh             # Generates random >=24-char secrets into .env (chmod 600)
│   ├── download-model.py       # Downloads 384-dim multilingual MiniLM into ./models
│   ├── wait-ready.sh           # Healthcheck polling (avoids docker compose --wait hangs)
│   ├── generate-data.py        # Deterministic seed generator (CRM, ERP, 40+ docs JSON)
│   ├── seed-db.py              # Loads generated CSV/JSON into Postgres capstone DB
│   ├── verify-checkpoint.py    # Automated checks per checkpoint
│   └── run-acceptance.py       # 10 acceptance test cases (make test)
├── infra/
│   ├── postgres/init.sql       # 5 DBs, 7 least-privilege roles, schemas, publication
│   ├── debezium/connector.json # Debezium Postgres CDC config
│   ├── litellm/config.yaml     # Aliases `llm`, `embed`, MCP servers, metrics, Langfuse
│   ├── prometheus/
│   │   ├── prometheus.yml      # 10 scrape targets (note: LiteLLM /metrics/)
│   │   └── slo_rules.yml       # PipelineStalled, ScrapeDown, latency/error SLOs
│   └── grafana/
│       └── provisioning/       # Datasource + dashboard JSON (>= 12 panels)
├── services/
│   ├── shared/                 # Shared JWT verify/sign, RBAC matrix, Prometheus helpers
│   ├── pipeline/               # FastAPI + DuckDB + deltalake + ODCS YAML contracts
│   ├── airflow/dags/           # 1-min CDC->Gold DAG + 10-min Documents->Qdrant DAG
│   ├── mcp-data/               # 5 read-only MCP tools (streamable HTTP /mcp)
│   ├── mcp-knowledge/          # 2 RAG MCP tools (LiteLLM embed + Qdrant min_role)
│   ├── mcp-actions/            # 1 idempotent write MCP tool (create_credit_request)
│   ├── research-agent/         # A2A JSON-RPC agent + public agent-card.json
│   ├── sandbox-runner/         # Hardened ephemeral Python runner (Docker SDK)
│   └── agent-api/              # FastAPI + LangChain/LangGraph + HITL + Postgres memory
├── models/                     # Gitignored offline embedding weights (./models)
├── evidence/                   # Real logs & screenshots for Checkpoints 1–7
└── submission/REPORT.md        # Final capstone report
```

---

## 3. Global Non-Negotiable Constraints

1. **Ports & Binding**: Bind **only** to `127.0.0.1` on ports `28101–28116` (see [docs/SERVICES.md](../docs/SERVICES.md)). Internal services (`postgres`, `kafka`, `vllm-embedding`, `sandbox-runner`, `clickhouse`, `redis`, `langfuse-worker`) publish **no** host ports.
2. **Networks**: `core-net`, `agents-net`, `obs-net`, `sandbox-net` (internal), `models` (internal — only `litellm` and `vllm-embedding`).
3. **Memory Limits**: Every service declares `mem_limit` in `docker-compose.yml` (total target ~9–10 GiB on a 12+ GiB Docker allocation).
4. **Secrets**: Never commit `.env` or `.llm.env`. Never log API keys, JWT secrets, or DB passwords.
5. **Two-Layer RBAC**: `agent-api` checks role before calling tools, **and** every MCP server independently verifies the forwarded JWT.
6. **Observability Early**: Add `/metrics` with the required `day28_*` metric names as each custom service is built in Checkpoints 3–5 rather than retrofitting in Checkpoint 6.
7. **Windows / Docker Desktop Note**: `runsc` (gVisor) is Linux-only; on Windows/Docker Desktop use `runc` with full container hardening (`network_mode="none"`, `read_only=True`, `cap_drop=["ALL"]`, `security_opt=["no-new-privileges"]`, `user="65534:65534"`, pids/mem/cpu limits, `noexec` tmpfs) and document this in `submission/REPORT.md`.

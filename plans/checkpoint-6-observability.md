# Sub-Plan · Checkpoint 6: Observability (Prometheus, Grafana, Langfuse)

**Goal:** Stand up the observability plane (`clickhouse`, `redis`, `langfuse-web`, `langfuse-worker`, `prometheus`, `grafana`), verify 10/10 Prometheus targets up, SLO alerting without idle false positives, a ≥12-panel provisioned Grafana dashboard, and full `agent-chat` + LiteLLM traces in Langfuse.

**Prerequisite:** Checkpoint 5 passing (all application services exposing `/metrics`).

---

## 1. Files to Create

1. **`infra/prometheus/prometheus.yml`**
   - Global scrape interval `15s`.
   - 10 scrape targets (all on `obs-net`):
     1. `agent-api:8000/metrics`
     2. `litellm:4000/metrics/` (**note trailing slash** to avoid HTTP 307)
     3. `pipeline:8000/metrics`
     4. `mcp-data:8000/metrics`
     5. `mcp-knowledge:8000/metrics`
     6. `mcp-actions:8000/metrics`
     7. `research-agent:8000/metrics`
     8. `sandbox-runner:8000/metrics`
     9. `qdrant:6333/metrics` (with `api-key` header)
     10. `prometheus:9090/metrics`
2. **`infra/prometheus/slo_rules.yml`**
   - Alert rules:
     - `ScrapeDown`: `up == 0` for `30s`.
     - `PipelineStalled`: based on the **bronze heartbeat** (e.g., `increase(day28_pipeline_steps_total{step="bronze"}[5m]) == 0`) — **never** on time-since-last-publish, so idle periods do not trigger false alerts.
     - `AgentHighErrorRate`: 5m error rate > 5% on `day28_agent_chats_total`.
     - `AgentHighLatencyP95`: p95 `day28_agent_chat_seconds` > threshold.
     - `ContractViolationDetected`: `increase(day28_pipeline_steps_total{step="contract",outcome="failed"}[5m]) > 0`.
3. **`infra/grafana/provisioning/`**
   - `datasources/prometheus.yml`: auto-provisions Prometheus as default datasource.
   - `dashboards/provider.yml` + `dashboards/day28-overview.json`: **≥ 12 panels** with real data:
     1. Targets Up (stat: 10/10)
     2. Agent Chats by Outcome (timeseries)
     3. Agent Chat Latency p50 / p95 (timeseries)
     4. Tool Denials by Tool & Role (bar/timeseries)
     5. Pipeline Gold Version (stat)
     6. Pipeline Steps by Step & Outcome (timeseries)
     7. CDC Delay Seconds (timeseries)
     8. Last Gold Publish Timestamp (stat)
     9. Sandbox Runs by Outcome (timeseries)
     10. A2A Research Tasks by Outcome (timeseries)
     11. LiteLLM Requests & Spend / Tokens (timeseries)
     12. Active Alerts / Firing SLO Rules (table/stat)
4. **`docker-compose.yml` additions (profile: `observability`)**
   - `clickhouse` (`clickhouse/clickhouse-server:25.8.33.6-alpine`, `obs-net`, `mem_limit: 2g` — tuned for 16 GiB laptops).
   - `redis` (`redis:7.2.11-alpine`, password-protected, `obs-net`, `mem_limit: 256m`).
   - `langfuse-web` (`langfuse/langfuse:3.227.1`, `127.0.0.1:28109:3000`, `obs-net` + `core-net`, Postgres `langfuse` DB + MinIO `langfuse` bucket + ClickHouse + Redis, `mem_limit: 2g`).
   - `langfuse-worker` (`langfuse/langfuse-worker:3.227.1`, `obs-net` + `core-net`, `mem_limit: 1200m`).
   - `prometheus` (`prom/prometheus:v3.5.0`, `127.0.0.1:28106:9090`, `obs-net`, `mem_limit: 512m`).
   - `grafana` (`grafana/grafana:12.1.1`, `127.0.0.1:28105:3000`, `obs-net`, `mem_limit: 512m`).
5. **Trace wiring**:
   - Configure Langfuse project keys (seeded deterministically via `LANGFUSE_INIT_*` env vars so `make up` from empty volumes works automatically without manual UI clicks).
   - Enable Langfuse callback in `litellm/config.yaml` and Langfuse tracer in `agent-api` (optionally propagate W3C `traceparent` header for bonus points).

---

## 2. Verification & Evidence (`evidence/cp6-observability.txt` + screenshots)

1. Prometheus `/api/v1/targets` shows **10/10 targets `up`**.
2. Prometheus `/api/v1/rules` shows all SLO rules loaded and healthy (no false-positive alerts when idle).
3. **Alert firing test**: `docker compose stop pipeline` → `ScrapeDown` / `PipelineStalled` transitions to `pending`/`firing` → `docker compose start pipeline` → alert resolves.
4. Grafana (`http://127.0.0.1:28105`) loads provisioned dashboard with ≥ 12 panels populated with live metrics; capture screenshot to `evidence/grafana-dashboard.png`.
5. Langfuse (`http://127.0.0.1:28109`) shows `agent-chat` trace with `sessionId = <user>:<thread>`, nested tool spans, and LiteLLM generation trace; capture screenshot to `evidence/langfuse-trace.png`.

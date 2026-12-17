# Capstone Day 28 · Trợ lý dữ liệu nội bộ (`vin-day28`)

Nền tảng **Trợ lý dữ liệu nội bộ** chạy trọn bộ bằng Docker Compose trên laptop: đồng bộ dữ liệu CRM/ERP thời gian thực qua Debezium CDC -> Kafka -> Delta Lake (Bronze/Silver/Gold trên MinIO, điều phối bởi Airflow), kiểm soát chất lượng dữ liệu bằng hợp đồng ODCS + quarantine + OpenLineage, tìm kiếm chính sách bằng Qdrant (vector 384 chiều sinh cục bộ offline qua ONNX Runtime), phục vụ AI Agent (FastAPI + LangChain/LangGraph) qua LiteLLM gateway, 3 MCP server, A2A `research-agent`, sandbox Python cứng hóa và hệ thống quan sát Prometheus + Grafana + Langfuse.

## Kiến trúc tổng quan

```text
Postgres (CRM, ERP) --Debezium--> Kafka --> Bronze -> Silver -> [ODCS Contract] -> Gold -> Serving (Postgres)
                                               \-> Delta Lake trên MinIO (bucket `lake`), Airflow điều phối, OpenLineage
Tài liệu chính sách (42 docs) --> LiteLLM (`embed` -> ONNX Runtime 384d) --> Qdrant (lọc `min_role`)
Agent API (FastAPI + LangGraph checkpoint Postgres, HITL duyệt người, JWT/RBAC 2 lớp)
   ├──> LiteLLM Gateway (alias `llm` + `/mcp`) --> mcp-data / mcp-knowledge / mcp-actions
   ├──> research-agent (A2A JSON-RPC)
   └──> sandbox-runner (Python container cứng hóa, không mạng)
Prometheus (10/10 targets, SLO) + Grafana (14 panels) ; Langfuse (+ClickHouse, Redis) trace
```

![Tổng quan kiến trúc](assets/diagrams/overview.png)

---

## Khởi động nhanh từ máy trống (<= 10 lệnh)

### Yêu cầu tối thiểu
- Docker Engine / Docker Desktop với Docker Compose v2 (khuyến nghị cấp >= 7.4 GiB RAM, 6+ CPU).
- Python 3.11+ (cần `huggingface_hub` hoặc kết nối mạng lần đầu để tải mô hình embedding vào `./models`).
- Một API key nhà cung cấp LLM bất kỳ được LiteLLM hỗ trợ (OpenRouter, OpenAI, Anthropic, ...) có hỗ trợ **tool calling** và tiếng Việt tốt.

### Cách 1: Linux / macOS / WSL / Git Bash (có `make`) — 5 lệnh

```bash
git clone <link-repo-cong-khai> && cd GD2-Track2-Day28-Capstone-Lab
cat > .llm.env <<'EOF'
LLM_API_KEY=<YOUR_PROVIDER_API_KEY>
LLM_MODEL=openrouter/anthropic/claude-3.5-haiku
EOF
chmod 600 .llm.env
make models
make up && make test
```

> - `make up` tự động sinh `.env` với mật khẩu/token ngẫu nhiên (nếu chưa có), sinh dữ liệu mẫu xác định (`--seed 42`), kéo image sandbox `python:3.12-slim`, build & khởi động toàn bộ 25 container (22 chạy thường trực + 3 job khởi tạo), chờ healthy, cấp virtual key LiteLLM và nạp dữ liệu vào Postgres.
> - Có thể đổi nhà cung cấp/mô hình bất kỳ qua biến `LLM_MODEL` trong `.llm.env` (ví dụ `openai/gpt-4o-mini`, `anthropic/claude-3-5-haiku-latest`, `openrouter/anthropic/claude-3.5-haiku`).
> - **Tuyệt đối không commit** `.env` hoặc `.llm.env` (cả hai đã nằm trong `.gitignore`).

### Cách 2: Windows PowerShell (không cần cài `make`) — 10 lệnh

```powershell
git clone <link-repo-cong-khai>; Set-Location GD2-Track2-Day28-Capstone-Lab
@"
LLM_API_KEY=<YOUR_PROVIDER_API_KEY>
LLM_MODEL=openrouter/anthropic/claude-3.5-haiku
"@ | Set-Content -Encoding ascii .llm.env
python scripts/download-model.py
python scripts/init-env.py
python scripts/generate-data.py
docker pull python:3.12-slim
docker compose up -d --build
python scripts/wait-ready.py
python scripts/bootstrap-litellm.py
python scripts/seed-db.py
```

Sau khi hệ thống sẵn sàng, chạy bộ test chấp nhận (xem [tests/ACCEPTANCE.md](tests/ACCEPTANCE.md)):

```powershell
python -m unittest discover -s tests -p "test_cp*.py"
```

### Các mục tiêu `Makefile` chính

| Lệnh | Chức năng |
|---|---|
| `make models` | Tải mô hình embedding `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` (kèm file ONNX) vào `./models` (chỉ cần chạy 1 lần). |
| `make up` | Khởi động idempotent toàn bộ hệ thống theo đúng thứ tự phụ thuộc, chờ sẵn sàng, bootstrap LiteLLM virtual keys và seed dữ liệu. |
| `make test` | Chạy bộ kiểm thử chấp nhận tự động. |
| `make verify CP=<1..6>` | Chạy kiểm tra tự động từng chặng CP1–CP6 và ghi báo cáo vào `evidence/`. |
| `make status` | Xem trạng thái toàn bộ container (`docker compose ps`). |
| `make stop` | Dừng toàn bộ stack (`docker compose stop`) không xóa volume dữ liệu. |

---

## Bảng cổng & dịch vụ (`127.0.0.1` only)

Toàn bộ các cổng publish đều bind chặt vào `127.0.0.1`. Hệ thống gồm **25 container** (22 dịch vụ chạy thường trực + 3 job khởi tạo thoát mã `0`).

### Dịch vụ có cổng trên host (`127.0.0.1:28101–28116`)

| Cổng host | Service | Image / Nguồn | Vai trò chính |
|---|---|---|---|
| `127.0.0.1:28101` | `agent-api` | Tự build (`services/agent-api`) | FastAPI + LangChain/LangGraph Agent, `/auth/login`, `/chat`, `/chat/resume`, `/tools/call`, `/threads/{id}`, `/sandbox/probe`, `/metrics` |
| `127.0.0.1:28102` | `airflow-webserver` | `apache/airflow:2.11.1-python3.11` | Giao diện & REST API Airflow điều phối DAG lakehouse |
| `127.0.0.1:28103` | `minio` | Tự build từ nguồn (`infra/minio/Dockerfile`) | S3 API lưu Delta Lake (`lake`), `artifacts`, `langfuse` |
| `127.0.0.1:28104` | `minio` | Tự build từ nguồn (`infra/minio/Dockerfile`) | MinIO Web Console |
| `127.0.0.1:28105` | `grafana` | `grafana/grafana:12.1.1` | Dashboard `day28-overview` (14 panels) cấu hình sẵn nguồn Prometheus |
| `127.0.0.1:28106` | `prometheus` | `prom/prometheus:v3.5.0` | Thu thập 10/10 targets, 3 recording rules & 5 SLO alerts |
| `127.0.0.1:28107` | `qdrant` | `qdrant/qdrant:v1.20.3` | Vector database collection `docs` (384 chiều, bật API key & lọc `min_role`) |
| `127.0.0.1:28108` | `litellm` | `ghcr.io/berriai/litellm:v1.111.0` | LLM & MCP Gateway (`llm`, `embed`, `/mcp`, virtual keys, `/metrics/`) |
| `127.0.0.1:28109` | `langfuse-web` | `langfuse/langfuse:3.227.1` | Giao diện & API trace LLM/Agent/Tool |
| `127.0.0.1:28111` | `research-agent` | Tự build (`services/research-agent`) | A2A agent tra cứu & tổng hợp chính sách nội bộ kèm trích dẫn `[DOC-...]` |
| `127.0.0.1:28112` | `mcp-data` | Tự build (`services/mcp-data`) | MCP server đọc CRM, ERP, Gold lakehouse và OpenLineage (JWT/RBAC) |
| `127.0.0.1:28113` | `mcp-knowledge` | Tự build (`services/mcp-knowledge`) | MCP server tìm kiếm & đọc tài liệu Qdrant có lọc `min_role` |
| `127.0.0.1:28114` | `mcp-actions` | Tự build (`services/mcp-actions`) | MCP server tạo `erp.credit_requests` idempotent theo `idempotency_key` |
| `127.0.0.1:28115` | `connect` | `quay.io/debezium/connect:3.2.0.Final` | Debezium Kafka Connect REST API (connector `vin-day28-pg-cdc`) |
| `127.0.0.1:28116` | `pipeline` | Tự build (`services/pipeline`) | FastAPI + DuckDB + `deltalake` chạy Bronze/Silver/Contract/Gold/Publish/Docs |

### Dịch vụ nội bộ (không publish cổng ra host) & Job khởi tạo

| Loại | Service | Image / Nguồn | Mạng | Vai trò chính |
|---|---|---|---|---|
| Chạy thường trực | `postgres` | `pgvector/pgvector:pg16` | `core-net` | CSDL `capstone`, `airflow`, `litellm`, `langfuse`, `agent`; bật `wal_level=logical` |
| Chạy thường trực | `kafka` | `apache/kafka:3.9.1` | `core-net` | Kafka KRaft 1 node chứa topic `vin.crm.accounts`, `vin.erp.orders`, `vin.erp.credit_requests` |
| Chạy thường trực | `airflow-scheduler` | `apache/airflow:2.11.1-python3.11` | `core-net`, `agents-net` | Lập lịch & thực thi DAG `lakehouse_cdc` và `documents_index` |
| Chạy thường trực | `vllm-embedding` | Tự build (`services/embedding-server`) | `models` (internal) | Máy chủ `/v1/embeddings` cục bộ offline ONNX Runtime (alias `embed`, 384 chiều) |
| Chạy thường trực | `sandbox-runner` | Tự build (`services/sandbox-runner`) | `sandbox-net` (internal), `obs-net` | Chạy Python lạ trong container `python:3.12-slim` cứng hóa, không mạng |
| Chạy thường trực | `clickhouse` | `clickhouse/clickhouse-server:25.8.33.6-alpine` | `obs-net` | Kho lưu trữ sự kiện trace cho Langfuse |
| Chạy thường trực | `redis` | `redis:7.2.11-alpine` | `obs-net` | Hàng đợi & cache cho Langfuse (có mật khẩu) |
| Chạy thường trực | `langfuse-worker` | `langfuse/langfuse-worker:3.227.1` | `core-net`, `obs-net` | Worker xử lý bất đồng bộ sự kiện trace Langfuse |
| Job khởi tạo (exit 0) | `minio-init` | `vin-day28-minio:2025-10-15` | `core-net` | Tạo idempotent 3 bucket `lake`, `artifacts`, `langfuse` |
| Job khởi tạo (exit 0) | `register-cdc` | `quay.io/debezium/connect:3.2.0.Final` | `core-net` | Đăng ký idempotent Debezium connector `vin-day28-pg-cdc` |
| Job khởi tạo (exit 0) | `airflow-init` | `apache/airflow:2.11.1-python3.11` | `core-net` | Chạy `airflow db migrate` và tạo tài khoản `admin` |

---

## Định nghĩa chuẩn chỉ tiêu Gold (`confirmed_total_vnd`)

Toàn bộ tầng Gold (`gold/account_facts`, `gold/region_summary`), bảng `serving.account_features`, API `pipeline`, công cụ `mcp-data` `query_gold` và câu trả lời của Agent áp dụng thống nhất một định nghĩa duy nhất:

- **`confirmed_total_vnd`**: `COALESCE(SUM(amount_vnd) FILTER (WHERE status IN ('confirmed', 'paid')), 0)` trên `silver/orders` theo `account_id` (loại bỏ đơn `draft`, bao gồm cả `confirmed` và `paid`, nhất quán với chính sách `DOC-ORDER-01`).
- Chi tiết đầy đủ lược đồ Delta Lake, 29 kiểm tra hợp đồng dữ liệu ODCS (23 Silver + 6 Documents), cơ chế quarantine và Qdrant collection `docs` xem tại [docs/LAKEHOUSE-SPEC.md](docs/LAKEHOUSE-SPEC.md).

---

## Ghi chú kỹ thuật quan trọng

1. **MinIO build từ mã nguồn ghim phiên bản (`infra/minio/Dockerfile`)**: Do Docker Hub ngừng phát hành tag `minio/minio` chính thức mới, repo build trực tiếp hai binary `minio@RELEASE.2025-10-15T17-29-55Z` và `mc@RELEASE.2025-08-13T08-35-41Z` bằng `golang:1.25-bookworm` trên nền `debian:bookworm-slim` để đảm bảo tái lập 100% từ máy trống.
2. **Máy chủ embedding cục bộ offline ONNX Runtime (`services/embedding-server/`)**: Tuân thủ quy tắc thay thế tương đương trong [docs/SERVICES.md](docs/SERVICES.md), dịch vụ `vllm-embedding` cung cấp đúng giao thức OpenAI `POST /v1/embeddings`, alias `embed`, 384 chiều (mean pooling) trên chính mô hình `./models/paraphrase-multilingual-MiniLM-L12-v2` trong mạng nội bộ `models` (không truy cập Internet). Giải pháp này giảm RAM dịch vụ embedding từ ~3.5 GiB xuống **523.1 MiB**, giúp toàn bộ 25 container vận hành ổn định trong ~5.74 GiB trên laptop Windows 16 GiB (WSL2 mặc định 7.40 GiB).
3. **Sandbox Python cứng hóa trên Windows (`runc`)**: Docker Desktop / WSL2 trên Windows không hỗ trợ gVisor (`runsc`). `sandbox-runner` tự động dùng `runsc` nếu daemon Linux có hỗ trợ, và fallback sang `runc` cứng hóa với đầy đủ cờ cách ly: `network_mode=none`, `read_only=true`, `cap_drop=ALL`, `no-new-privileges`, `user=65534:65534`, `pids_limit=64`, `mem_limit=memswap_limit=128m`, `nano_cpus=0.5`, `tmpfs /tmp (rw,noexec,nosuid,size=16m)` và timeout 10s.

---

## Thành viên nhóm

Thông tin khớp với [TEAM.md](TEAM.md):

| Họ tên | MSSV | GitHub | Vai chính | Vai phụ |
|---|---|---|---|---|
| Vũ Lê Đức | 2A202603683 | `onedvu315itech` | Tất cả | Tất cả |

---

## Kiểm chứng & mục lục bằng chứng

| Hạng mục | Tệp bằng chứng / Báo cáo | Tóm tắt kết quả |
|---|---|---|
| Báo cáo tổng kết nhóm | [submission/REPORT.md](submission/REPORT.md) | 11 mục đầy đủ theo `REPORT_TEMPLATE.md` |
| CP1 · Hạ tầng lõi & Gateway | [evidence/cp1-core.txt](evidence/cp1-core.txt) | 7/7 checks passed (Postgres RBAC/logical WAL, MinIO, Qdrant auth, LiteLLM `llm`/`embed`/`/metrics/`) |
| CP2 · Dữ liệu xác định & CDC | [evidence/cp2-cdc.txt](evidence/cp2-cdc.txt) | 5/5 checks passed (SHA-256 deterministic seed, 200/2000/300 rows, 42 docs, Debezium live update) |
| CP3 · Lakehouse, Contract & Qdrant | [evidence/cp3-lakehouse.txt](evidence/cp3-lakehouse.txt) | 5/5 checks passed (CDC->Gold `v1->v2`, contract HTTP 422 + quarantine + recovery, delete `404`, replay idempotent, 20 lineage events, 42 Qdrant points) |
| CP4 · MCP, A2A & Phân quyền 2 lớp | [evidence/cp4-mcp-a2a.txt](evidence/cp4-mcp-a2a.txt) | 5/5 checks passed (8/8 tools via LiteLLM `/mcp`, RBAC 2 lớp, Qdrant `min_role`, idempotent write, A2A citations) |
| CP5 · Agent, HITL & Sandbox | [evidence/cp5-agent.txt](evidence/cp5-agent.txt) | 7/7 checks passed (grounded chat, HITL approve/reject/viewer `403`, restart memory, viewer denied ERP, sandbox math & no-net, `DOC-VENDOR-07` defense) |
| CP6 · Quan sát & Trace | [evidence/cp6-observability.txt](evidence/cp6-observability.txt) | 5/5 checks passed (Prometheus 10/10 up, SLO no idle false positives, live `ScrapeDown` fire/clear, Grafana 14 panels, Langfuse tool span) |
| CP7 · Bộ test chấp nhận 3 lần | `evidence/cp7-test-run-{1,2,3}.txt` | 3 lần chạy liên tiếp `make test` (chi tiết trong [submission/REPORT.md](submission/REPORT.md)) |

### Tài liệu đặc tả tham khảo
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) · [docs/SERVICES.md](docs/SERVICES.md) · [docs/DATA-SPEC.md](docs/DATA-SPEC.md) · [docs/LAKEHOUSE-SPEC.md](docs/LAKEHOUSE-SPEC.md) · [docs/API-SPEC.md](docs/API-SPEC.md) · [tests/ACCEPTANCE.md](tests/ACCEPTANCE.md)

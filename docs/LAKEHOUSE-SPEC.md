# Đặc tả Lakehouse, Hợp đồng Dữ liệu ODCS & Vector Store (`vin-day28`)

Tài liệu này định nghĩa chính thức cấu trúc Lakehouse (Delta Lake trên MinIO), định nghĩa chuẩn các chỉ tiêu tầng Gold, quy tắc hợp đồng dữ liệu ODCS và lược đồ Qdrant cho dịch vụ `pipeline`.

---

## 1. Định nghĩa chuẩn các chỉ tiêu Gold (Canonical Metrics)

Tất cả các thành phần trong hệ thống (`gold/account_facts`, `gold/region_summary`, `serving.account_features`, API `pipeline`, `mcp-data` `query_gold`, và câu trả lời của AI Agent) **bắt buộc** dùng cùng một định nghĩa duy nhất sau:

| Chỉ tiêu | Công thức SQL chuẩn trên tầng Silver | Ghi chú |
|---|---|---|
| `confirmed_orders_count` | `COUNT(*) FILTER (WHERE status IN ('confirmed', 'paid'))` trên `silver/orders` theo `account_id` | Không tính đơn `draft`; bao gồm cả đơn đã xác nhận (`confirmed`) và đã thanh toán (`paid`) |
| `confirmed_total_vnd` | `COALESCE(SUM(amount_vnd) FILTER (WHERE status IN ('confirmed', 'paid')), 0)` trên `silver/orders` theo `account_id` | **Định nghĩa chính thức**: tổng `amount_vnd` của tất cả đơn hàng có `status IN ('confirmed', 'paid')` (nhất quán với `DOC-ORDER-01`) |
| `open_credit_requests` | `COUNT(*) FILTER (WHERE status = 'submitted')` trên `silver/credit_requests` theo `account_id` | Chỉ đếm các yêu cầu hạn mức đang mở (`submitted`), không tính `approved` hoặc `rejected` |

### Phiên bản Gold (`gold_version`)

- Mỗi lần bước `gold` ghi đè `gold/account_facts` bằng Delta Lake, Delta tăng phiên bản vật lý `delta_version` (`0, 1, 2, ...`).
- Phiên bản công bố `gold_version` được định nghĩa là `delta_version + 1` (bắt đầu từ `1`, tăng đều `1, 2, 3, ...`).
- Khi bước `publish` hoàn tất, hệ thống:
  1. Trong **một transaction Postgres duy nhất**, xóa các dòng không còn trong Gold và upsert toàn bộ `gold/account_facts` vào `serving.account_features` kèm `gold_version`.
  2. Ghi `manifests/latest.json` chứa `gold_version`, `account_facts_delta_version`, `region_summary_delta_version`, `published_at`, `cdc_delay_seconds`, `row_count`, `airflow_run_id`.
- Các endpoint đọc (`GET /facts/{account_id}`, `GET /gold/region_summary`) luôn đọc đúng phiên bản Delta được công bố trong `manifests/latest.json` để đảm bảo nhất quán tuyệt đối ngay cả khi một lượt chạy mới chưa publish hoặc bị chặn ở bước `contract`.

---

## 2. Cấu trúc Delta Lake & Artifact trên MinIO (`s3://lake/`)

Tất cả bảng dữ liệu sử dụng định dạng **Delta Lake** trên bucket `lake` của MinIO (`http://minio:9000`).

| Đường dẫn trong `s3://lake/` | Loại | Chế độ ghi | Lược đồ / Nội dung |
|---|---|---|---|
| `bronze/cdc` | Delta Table | `append` | Sự kiện CDC thô từ Kafka (`vin.crm.accounts`, `vin.erp.orders`, `vin.erp.credit_requests`): `topic`, `partition_id`, `offset_id`, `key_id`, `op`, `after_json`, `source_ms`, `ingested_at`. Lưu offset lớn nhất theo `(topic, partition_id)` làm nguồn sự thật để chạy lại không trùng. Tombstone (`value=null`) ghi nhận với `op='t'` để tiến offset mà không tạo dòng Silver. |
| `bronze/documents` | Delta Table | `append` | Phiên bản tài liệu chính sách từ `/data/documents.json`: `doc_id`, `title`, `category`, `min_role`, `content`, `revision_hash` (SHA-256), `ingested_at`. Bỏ qua nếu `revision_hash` đã tồn tại. |
| `silver/accounts` | Delta Table | `overwrite` | Trạng thái mới nhất theo `key_id` (lấy `offset_id` lớn nhất, bỏ `op='t'` và xóa nếu `op='d'`): `id`, `display_name`, `region`, `segment`, `status`, `credit_vnd` (`int64`), `updated_at`. |
| `silver/orders` | Delta Table | `overwrite` | Trạng thái mới nhất theo `key_id`: `id`, `account_id`, `amount_vnd` (`int64`), `status`, `updated_at`. |
| `silver/credit_requests` | Delta Table | `overwrite` | Trạng thái mới nhất theo `key_id`: `id`, `account_id`, `requested_vnd` (`int64`), `reason`, `status`, `idempotency_key`, `updated_at`. |
| `silver/documents` | Delta Table | `overwrite` | Tập tài liệu hiện hành từ `revision_hash` mới nhất (khử trùng theo `doc_id`): `id`, `title`, `category`, `min_role`, `content`, `revision_hash`, `ingested_at`. |
| `gold/account_facts` | Delta Table | `overwrite` | Tổng hợp theo từng khách hàng (DuckDB từ Silver): `account_id`, `display_name`, `region`, `segment`, `status`, `credit_vnd`, `confirmed_orders_count`, `confirmed_total_vnd`, `open_credit_requests`. |
| `gold/region_summary` | Delta Table | `overwrite` | Tổng hợp theo vùng (`GROUP BY region` từ `gold/account_facts`): `region`, `accounts_count`, `total_credit_vnd`, `confirmed_orders_count`, `confirmed_total_vnd`, `open_credit_requests`. |
| `manifests/latest.json` | JSON | `put` | Manifest công bố Gold hiện tại: `gold_version`, `account_facts_delta_version`, `region_summary_delta_version`, `published_at`, `published_epoch`, `cdc_delay_seconds`, `row_count`, `airflow_run_id`. |
| `lineage/YYYYMMDD/*.json` | JSON | `put` | OpenLineage v2 RunEvent (`START`, `COMPLETE`, `FAIL`) cho từng bước pipeline, kèm `outputStatistics.rowCount` và `airflow_run_id`. |
| `contracts/*.json` | JSON | `put` | Báo cáo kết quả kiểm tra hợp đồng ODCS cho từng lần chạy (`_silver.json` và `_documents.json`). |
| `quarantine/*.json` | JSON | `put` | Bản ghi cách ly khi vi phạm hợp đồng dữ liệu (tối đa 50 dòng mẫu vi phạm mỗi check) hoặc envelope CDC bị lỗi. |

---

## 3. Hợp đồng Dữ liệu ODCS (`services/pipeline/contracts/silver_contract.yaml`)

Hợp đồng dữ liệu theo cấu trúc ODCS v2.2.2 định nghĩa các kiểm tra SQL trên DuckDB views (`silver_accounts`, `silver_orders`, `silver_credit_requests`, `silver_documents`). Mỗi kiểm tra trả về đúng 1 số nguyên là **số dòng vi phạm** (`0` = đạt).

### 3.1. Nhóm kiểm tra Silver có cấu trúc (23 checks)

- **`accounts` (`silver_accounts`, 8 checks)**:
  - Bảng không rỗng (`COUNT(*) > 0`).
  - Khóa chính `id` duy nhất và khớp mẫu `^C-[0-9]+$`.
  - Chuỗi bắt buộc không rỗng (`id`, `display_name`, `region`).
  - `segment IN ('sme', 'mid', 'enterprise')`.
  - `status IN ('active', 'paused', 'pending')`.
  - `credit_vnd >= 0`.
  - **Trần hạn mức theo phân khúc**:
    - `sme`: `credit_vnd <= 400_000_000` (400 triệu VND)
    - `mid`: `credit_vnd <= 2_000_000_000` (2 tỷ VND)
    - `enterprise`: `credit_vnd <= 10_000_000_000` (10 tỷ VND)
- **`orders` (`silver_orders`, 7 checks)**:
  - Bảng không rỗng.
  - Khóa chính `id` duy nhất và khớp mẫu `^O-[0-9]+$`.
  - Chuỗi bắt buộc không rỗng (`id`, `account_id`).
  - `status IN ('draft', 'confirmed', 'paid')`.
  - `amount_vnd >= 0`.
  - Khóa ngoại `account_id` tồn tại trong `silver_accounts.id`.
- **`credit_requests` (`silver_credit_requests`, 8 checks)**:
  - Bảng không rỗng.
  - Khóa chính `id` duy nhất và khớp mẫu `^R-[0-9]+$`.
  - `idempotency_key` duy nhất.
  - Chuỗi bắt buộc không rỗng (`id`, `account_id`, `reason`, `idempotency_key`).
  - `requested_vnd > 0`.
  - `status IN ('submitted', 'approved', 'rejected')`.
  - Khóa ngoại `account_id` tồn tại trong `silver_accounts.id`.

### 3.2. Nhóm kiểm tra Tài liệu (`documents`, 6 checks)

- Bảng `silver_documents` không rỗng.
- `id` duy nhất và khớp mẫu `^DOC-[A-Z0-9]+-[0-9]+$`.
- `title` và `content` không rỗng.
- `min_role IN ('viewer', 'analyst', 'admin')`.
- `category IN ('credit', 'order', 'data', 'ops', 'privacy', 'agent', 'vendor')`.

### 3.3. Hành vi cổng chặn (Contract Gate)

Khi bất kỳ check nào trả về `violations > 0`:
1. Ghi báo cáo đầy đủ vào `contracts/{ts}_{run_id}_{scope}.json`.
2. Truy vấn mẫu dòng vi phạm (tối đa 50 dòng/check) và ghi vào `quarantine/{ts}_{run_id}_{scope}.json`.
3. Ghi OpenLineage event `FAIL` vào `lineage/YYYYMMDD/`.
4. Tăng metric `day28_pipeline_steps_total{step="contract|docs_contract", outcome="failed"}`.
5. Trả **HTTP 422** (`{"message": "Data contract violation", "failed": [...], "quarantine_key": "..."}`).
6. Airflow task cấu hình `retries=0` sẽ fail ngay lập tức, `gold` và `publish` chuyển `upstream_failed`, và **`gold_version` đã công bố giữ nguyên không đổi**.

---

## 4. Lược đồ Qdrant Collection `docs`

- **Tên collection**: `docs`
- **Cấu hình vector**: `size = 384`, `distance = "Cosine"` (sinh qua LiteLLM `POST /v1/embeddings`, alias `embed`, mô hình `paraphrase-multilingual-MiniLM-L12-v2`, theo lô `16` tài liệu).
- **Point ID xác định**: `uuid.uuid5(uuid.NAMESPACE_DNS, f"vin-day28-doc:{doc_id}")` giúp chạy lại (upsert) luôn idempotent.
- **Payload**:
  - `doc_id` (`keyword` index): mã tài liệu (`DOC-...`)
  - `title` (`string`): tiêu đề tài liệu
  - `category` (`keyword` index): `credit | order | data | ops | privacy | agent | vendor`
  - `min_role` (`keyword` index): `viewer | analyst | admin`
  - `content` (`string`): toàn văn nội dung tài liệu
- **Đồng bộ xóa**: sau khi upsert tất cả tài liệu từ `silver/documents`, `docs_embed` quét danh sách point ID hiện có trong collection `docs` và xóa mọi point ID không còn tồn tại trong Silver.
- **Lọc theo vai trò**: truy vấn tìm kiếm luôn lọc `min_role` trực tiếp trong Qdrant `filter.must` (ví dụ `viewer` chỉ thấy `["viewer"]`, `analyst` thấy `["viewer", "analyst"]`, `admin` thấy `["viewer", "analyst", "admin"]`).

---

## 5. Các bất biến vận hành (Operational Invariants)

1. **Idempotent replay**: gọi `POST /steps/bronze` lặp lại khi không có sự kiện Kafka mới sẽ trả `{"changed": false, "rows": 0}` và không ghi trùng vào `bronze/cdc`.
2. **Contract gate**: dữ liệu sai hợp đồng (ví dụ vượt trần hạn mức theo phân khúc) không bao giờ lọt sang Gold hoặc `serving.account_features`.
3. **Delete propagation**: xóa bản ghi tại Postgres phát sinh sự kiện `op='d'` + tombstone; sau chu kỳ Silver -> Gold -> Publish, bản ghi biến mất khỏi `silver/*`, `gold/account_facts`, `serving.account_features`, và `GET /facts/{account_id}` trả `404`.
4. **Version consistency**: giá trị trả về từ `GET /facts/{account_id}`, `GET /gold/region_summary`, `manifests/latest.json` và `serving.account_features` luôn khớp nhau tại cùng một `gold_version`.

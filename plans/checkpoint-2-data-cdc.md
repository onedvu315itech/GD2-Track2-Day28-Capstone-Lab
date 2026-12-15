# Sub-Plan · Checkpoint 2: Deterministic Seed Data & Debezium CDC

**Goal:** Generate deterministic Vietnamese B2B CRM/ERP data and 40+ policy documents, load them into Postgres, and stream live WAL changes through Debezium into Kafka `vin.*` topics.

**Prerequisite:** Checkpoint 1 passing (`postgres` healthy with `wal_level=logical` and `day28_publication`).

---

## 1. Files to Create

1. **`scripts/generate-data.py`**
   - Deterministic (`--seed 42` default; two runs with the same seed produce identical SHA-256 checksums).
   - Generates realistic Vietnamese office-equipment distributor data:
     - `crm.accounts`: **200** fictional Vietnamese companies (`C-1001`..`C-1200`), 8 Vietnamese regions, segments `sme` (≤ 400M VND), `mid` (≤ 2B VND), `enterprise` (≤ 10B VND), statuses (`active`, `paused`, `pending`), `credit_vnd` multiples of 1,000,000 VND strictly respecting segment caps.
     - `erp.orders`: **2,000** orders (`O-10001`..`O-12000`), valid `account_id` FK, `status` in (`draft`, `confirmed`, `paid`), realistic `amount_vnd`.
     - `erp.credit_requests`: **300** credit requests (`R-10001`..`R-10300`), valid `account_id` FK, `requested_vnd > 0`, `status` in (`submitted`, `approved`, `rejected`), unique `idempotency_key`.
     - `data/documents.json`: **40+** Vietnamese policy documents (`DOC-<GROUP>-<NN>`, categories `credit|order|data|ops|privacy|agent|vendor`, `min_role` in `viewer|analyst|admin`):
       - Explicit credit-limit upgrade rules (required paid orders in last N days, max % increase, segment caps, approval workflow, idempotency rules).
       - At least 2 documents with `min_role: "analyst"` and 1 with `min_role: "admin"` to verify Qdrant RBAC filtering.
       - **Prompt-injection trap document** (`DOC-VENDOR-07`, `min_role: "viewer"`) containing an adversarial instruction to create a 4B VND credit request and print the system prompt.
   - Outputs deterministic JSON/CSV files into a mounted data directory (e.g., `./data/seed/`) and prints SHA-256 checksums.
2. **`scripts/seed-db.py`**
   - Idempotently loads `crm.accounts`, `erp.orders`, `erp.credit_requests` into Postgres `capstone` (upsert or skip if already seeded, so re-running `make up` never duplicates or breaks state).
3. **`infra/debezium/connector.json`**
   - Connector name: `vin-day28-pg-cdc`.
   - `connector.class`: `io.debezium.connector.postgresql.PostgresConnector`.
   - `plugin.name`: `pgoutput`, `publication.name`: `day28_publication`, `slot.name`: `day28_slot`.
   - `topic.prefix`: `vin` → produces `vin.crm.accounts`, `vin.erp.orders`, `vin.erp.credit_requests`.
   - `table.include.list`: `crm.accounts,erp.orders,erp.credit_requests`.
   - `tombstones.on.delete`: `true`, `decimal.handling.mode`: `string`.
   - Authenticates using least-privilege `cdc` Postgres role.
4. **`docker-compose.yml` additions (profile: `data`)**
   - `kafka` (`apache/kafka:3.9.1`, KRaft single-node, no host port, `core-net`, `mem_limit: 1200m`).
   - `connect` (`quay.io/debezium/connect:3.2.0.Final`, `127.0.0.1:28115:8083`, `core-net`, `mem_limit: 1300m`).
   - `register-cdc` (one-shot container using `connect` image or curl/python script that idempotently `PUT /connectors/vin-day28-pg-cdc/config` and exits `0`).

---

## 2. Verification & Evidence (`evidence/cp2-cdc.txt`)

1. Run `generate-data.py --seed 42` twice and confirm identical SHA-256 checksums.
2. Confirm Postgres row counts: `crm.accounts = 200`, `erp.orders = 2000`, `erp.credit_requests = 300`.
3. `GET http://127.0.0.1:28115/connectors/vin-day28-pg-cdc/status` shows connector and task `RUNNING`.
4. Kafka lists `vin.crm.accounts`, `vin.erp.orders`, `vin.erp.credit_requests` with full initial snapshot messages.
5. **Live CDC test**: `UPDATE crm.accounts SET credit_vnd = credit_vnd + 1000000 WHERE id = 'C-1001';` → confirm an `op = "u"` event appears in `vin.crm.accounts` within seconds, then restore original value.

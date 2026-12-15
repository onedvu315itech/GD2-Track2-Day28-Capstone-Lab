"""Unit tests for Checkpoint 3 Lakehouse pipeline service, ODCS contracts, and spec."""

from __future__ import annotations

import ast
import importlib.util
import json
import os
import re
import sys
import tempfile
import unittest
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
PIPELINE_DIR = REPO_ROOT / "services" / "pipeline"
CONTRACT_PATH = PIPELINE_DIR / "contracts" / "silver_contract.yaml"
LAKEHOUSE_SPEC_PATH = REPO_ROOT / "docs" / "LAKEHOUSE-SPEC.md"
DOCS_JSON_PATH = REPO_ROOT / "data" / "documents.json"

if str(PIPELINE_DIR) not in sys.path:
    sys.path.insert(0, str(PIPELINE_DIR))

from app.config import KNOWN_DELTA_TABLES, Settings, parse_env_file, resolve_litellm_key
from app.lineage import build_openlineage_event, derive_run_uuid, emit_lineage_event, lineage_object_key
from app.steps_cdc import (
    ContractViolationError,
    compute_cdc_delay_seconds,
    evaluate_contract,
    parse_cdc_message,
)
from app.steps_docs import build_embedding_text, compute_content_hash, doc_point_id

HAS_YAML = importlib.util.find_spec("yaml") is not None
HAS_DUCKDB = importlib.util.find_spec("duckdb") is not None
HAS_PYARROW = importlib.util.find_spec("pyarrow") is not None
HAS_FASTAPI = importlib.util.find_spec("fastapi") is not None
HAS_PROM = importlib.util.find_spec("prometheus_client") is not None


def _parse_contract_checks_fallback(yaml_text: str) -> dict[str, list[dict[str, str]]]:
    """Minimal deterministic parser for silver_contract.yaml when PyYAML is not installed."""
    datasets: dict[str, list[dict[str, str]]] = {}
    in_datasets = False
    current_ds: str | None = None
    current_check: dict[str, str] | None = None
    multiline_field: str | None = None

    for line in yaml_text.splitlines():
        if line.startswith("datasets:"):
            in_datasets = True
            continue
        if not in_datasets:
            continue

        ds_match = re.match(r"^  ([a-z_]+):\s*$", line)
        if ds_match:
            current_ds = ds_match.group(1)
            datasets[current_ds] = []
            current_check = None
            multiline_field = None
            continue

        if current_ds is None:
            continue

        check_match = re.match(r"^      - name:\s*(.+?)\s*$", line)
        if check_match:
            current_check = {"name": check_match.group(1), "description": "", "sql": ""}
            datasets[current_ds].append(current_check)
            multiline_field = None
            continue

        if current_check is None:
            continue

        field_match = re.match(r"^        (description|sql|sample_sql):\s*(.*)$", line)
        if field_match:
            field_name, rest = field_match.group(1), field_match.group(2).strip()
            if rest in (">", ">-", "|", "|-"):
                current_check[field_name] = ""
                multiline_field = field_name
            else:
                current_check[field_name] = rest
                multiline_field = None
            continue

        if multiline_field and line.startswith("          "):
            chunk = line.strip()
            prev = current_check.get(multiline_field, "")
            current_check[multiline_field] = f"{prev} {chunk}".strip()

    return datasets


def _load_contract_datasets() -> dict[str, list[dict[str, Any]]]:
    text = CONTRACT_PATH.read_text(encoding="utf-8")
    if HAS_YAML:
        import yaml

        spec = yaml.safe_load(text)
        return {ds: cfg["checks"] for ds, cfg in spec["datasets"].items()}
    return _parse_contract_checks_fallback(text)


class FakeMemoryStorage:
    """In-memory JSON writer for testing lineage and contract quarantine offline."""

    def __init__(self) -> None:
        self.objects: dict[str, Any] = {}

    def put_json(self, key: str, payload: Any) -> str:
        clean = key.lstrip("/")
        self.objects[clean] = payload
        return clean

    def get_json(self, key: str) -> Any | None:
        return self.objects.get(key.lstrip("/"))


class TestPipelineStaticArtifacts(unittest.TestCase):
    def test_all_pipeline_python_files_parse_cleanly(self) -> None:
        py_files = sorted((PIPELINE_DIR / "app").glob("*.py"))
        expected = {
            "__init__.py",
            "config.py",
            "lineage.py",
            "main.py",
            "metrics.py",
            "steps_cdc.py",
            "steps_docs.py",
            "storage.py",
        }
        self.assertEqual({p.name for p in py_files}, expected)
        for path in py_files:
            source = path.read_text(encoding="utf-8")
            ast.parse(source, filename=str(path))

    def test_dockerfile_and_requirements(self) -> None:
        dockerfile = (PIPELINE_DIR / "Dockerfile").read_text(encoding="utf-8")
        self.assertIn("FROM python:3.12-slim", dockerfile)
        self.assertIn("EXPOSE 8000", dockerfile)
        self.assertIn('CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]', dockerfile)
        self.assertIn("COPY app ./app", dockerfile)
        self.assertIn("COPY contracts ./contracts", dockerfile)

        reqs = (PIPELINE_DIR / "requirements.txt").read_text(encoding="utf-8").lower()
        for pkg in (
            "fastapi",
            "uvicorn[standard]",
            "duckdb",
            "deltalake",
            "pyarrow",
            "confluent-kafka",
            "psycopg[binary]",
            "httpx",
            "pyyaml",
            "prometheus-client",
            "boto3",
        ):
            self.assertIn(pkg, reqs, f"Missing requirement: {pkg}")

    def test_lakehouse_spec_documents_canonical_metrics_and_paths(self) -> None:
        spec = LAKEHOUSE_SPEC_PATH.read_text(encoding="utf-8")
        for token in (
            "confirmed_total_vnd",
            "confirmed_orders_count",
            "open_credit_requests",
            "'confirmed', 'paid'",
            "bronze/cdc",
            "bronze/documents",
            "silver/accounts",
            "silver/orders",
            "silver/credit_requests",
            "silver/documents",
            "gold/account_facts",
            "gold/region_summary",
            "manifests/latest.json",
            "lineage/YYYYMMDD/*.json",
            "contracts/*.json",
            "quarantine/*.json",
            "384",
            "Cosine",
        ):
            self.assertIn(token, spec, f"LAKEHOUSE-SPEC.md missing expected token: {token}")


class TestODCSContractDefinition(unittest.TestCase):
    def test_contract_check_counts_and_rules(self) -> None:
        datasets = _load_contract_datasets()
        self.assertEqual(set(datasets.keys()), {"accounts", "orders", "credit_requests", "documents"})

        structured_checks = (
            datasets["accounts"] + datasets["orders"] + datasets["credit_requests"]
        )
        doc_checks = datasets["documents"]

        self.assertGreaterEqual(len(structured_checks), 18)
        self.assertGreaterEqual(len(doc_checks), 6)

        all_checks = structured_checks + doc_checks
        names = [c["name"] for c in all_checks]
        self.assertEqual(len(names), len(set(names)), "Duplicate check names in silver_contract.yaml")

        for check in all_checks:
            self.assertTrue(check["name"].strip())
            self.assertTrue(check["description"].strip())
            self.assertIn("SELECT", check["sql"].upper())

        cap_checks = [c for c in datasets["accounts"] if c["name"] == "accounts_segment_credit_cap"]
        self.assertEqual(len(cap_checks), 1)
        cap_sql = cap_checks[0]["sql"]
        for cap in ("400000000", "2000000000", "10000000000"):
            self.assertIn(cap, cap_sql)

    def test_generated_documents_json_satisfies_contract_rules(self) -> None:
        if not DOCS_JSON_PATH.is_file():
            self.skipTest("data/documents.json not present")
        docs = json.loads(DOCS_JSON_PATH.read_text(encoding="utf-8"))
        self.assertGreaterEqual(len(docs), 40)

        id_re = re.compile(r"^DOC-[A-Z0-9]+-[0-9]+$")
        valid_roles = {"viewer", "analyst", "admin"}
        valid_categories = {"credit", "order", "data", "ops", "privacy", "agent", "vendor"}
        seen_ids: set[str] = set()

        for d in docs:
            doc_id = d["id"]
            self.assertRegex(doc_id, id_re)
            self.assertNotIn(doc_id, seen_ids)
            seen_ids.add(doc_id)
            self.assertTrue(str(d["title"]).strip())
            self.assertTrue(str(d["content"]).strip())
            self.assertIn(d["min_role"], valid_roles)
            self.assertIn(d["category"], valid_categories)


class TestConfigAndKeyResolution(unittest.TestCase):
    def test_dynamic_litellm_key_resolution_after_settings_created(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            keys_file = Path(tmpdir) / "litellm-keys.env"
            old_env = os.environ.copy()
            try:
                os.environ.pop("LITELLM_KEY_PIPELINE", None)
                os.environ["LITELLM_API_KEY"] = "fallback-env-key"
                os.environ["LITELLM_KEYS_FILE"] = str(keys_file)
                os.environ["PIPELINE_TOKEN"] = "secret-pipeline-token"

                settings = Settings.from_env()
                self.assertEqual(settings.pipeline_token, "secret-pipeline-token")
                # File does not exist yet -> falls back to env
                self.assertEqual(resolve_litellm_key(settings), "fallback-env-key")

                # File created AFTER settings initialized -> dynamically picked up
                keys_file.write_text(
                    '# generated keys\nLITELLM_KEY_PIPELINE="sk-dynamic-pipeline-123"\n',
                    encoding="utf-8",
                )
                self.assertEqual(resolve_litellm_key(settings), "sk-dynamic-pipeline-123")
            finally:
                os.environ.clear()
                os.environ.update(old_env)

    def test_parse_env_file_handles_export_and_quotes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            env_path = Path(tmpdir) / "sample.env"
            env_path.write_text(
                "# comment\nexport FOO='bar'\nBAZ=\"qux\"\nPLAIN=123\n",
                encoding="utf-8",
            )
            parsed = parse_env_file(env_path)
            self.assertEqual(parsed, {"FOO": "bar", "BAZ": "qux", "PLAIN": "123"})

    def test_known_delta_tables_complete(self) -> None:
        self.assertEqual(len(KNOWN_DELTA_TABLES), 8)
        self.assertIn("gold/account_facts", KNOWN_DELTA_TABLES)
        self.assertIn("silver/documents", KNOWN_DELTA_TABLES)


class TestCDCEnvelopeParsing(unittest.TestCase):
    def test_parse_valid_insert_update_snapshot(self) -> None:
        for op in ("c", "u", "r"):
            key_bytes = json.dumps({"id": "C-1001"}).encode("utf-8")
            val_bytes = json.dumps(
                {
                    "before": None,
                    "after": {
                        "id": "C-1001",
                        "display_name": "Cong ty A",
                        "region": "Ha Noi",
                        "segment": "sme",
                        "status": "active",
                        "credit_vnd": 200_000_000,
                    },
                    "source": {"ts_ms": 1700000000000},
                    "op": op,
                    "ts_ms": 1700000000500,
                }
            ).encode("utf-8")
            row, bad = parse_cdc_message(
                topic="vin.crm.accounts",
                partition_id=0,
                offset_id=42,
                key_bytes=key_bytes,
                value_bytes=val_bytes,
                ingested_at="2026-01-01T00:00:00.000000Z",
            )
            self.assertIsNone(bad)
            self.assertIsNotNone(row)
            assert row is not None
            self.assertEqual(row["op"], op)
            self.assertEqual(row["key_id"], "C-1001")
            self.assertEqual(row["offset_id"], 42)
            self.assertEqual(row["source_ms"], 1700000000500)
            self.assertIn("Cong ty A", row["after_json"])

    def test_parse_delete_and_tombstone(self) -> None:
        key_bytes = json.dumps({"id": "C-1001"}).encode("utf-8")
        delete_val = json.dumps(
            {
                "before": {"id": "C-1001", "display_name": "Cong ty A"},
                "after": None,
                "source": {"ts_ms": 1700000001000},
                "op": "d",
                "ts_ms": 1700000001200,
            }
        ).encode("utf-8")
        row_d, bad_d = parse_cdc_message(
            topic="vin.crm.accounts",
            partition_id=0,
            offset_id=43,
            key_bytes=key_bytes,
            value_bytes=delete_val,
        )
        self.assertIsNone(bad_d)
        assert row_d is not None
        self.assertEqual(row_d["op"], "d")
        self.assertIsNone(row_d["after_json"])
        self.assertEqual(row_d["key_id"], "C-1001")

        # Tombstone message (null value)
        row_t, bad_t = parse_cdc_message(
            topic="vin.crm.accounts",
            partition_id=0,
            offset_id=44,
            key_bytes=key_bytes,
            value_bytes=None,
        )
        self.assertIsNone(bad_t)
        assert row_t is not None
        self.assertEqual(row_t["op"], "t")
        self.assertIsNone(row_t["after_json"])
        self.assertEqual(row_t["source_ms"], 0)

    def test_malformed_envelopes_are_quarantined(self) -> None:
        cases = [
            # Invalid JSON
            ("vin.crm.accounts", b'{"id":"C-1001"}', b"{not-json"),
            # Invalid op
            ("vin.crm.accounts", b'{"id":"C-1001"}', b'{"op":"x","after":{"id":"C-1001"}}'),
            # Wrong prefix for topic
            ("vin.crm.accounts", b'{"id":"O-1001"}', b'{"op":"c","after":{"id":"O-1001"}}'),
            # Invalid key format
            ("vin.erp.orders", b'{"id":"BAD-1"}', b'{"op":"c","after":{"id":"BAD-1"}}'),
            # Missing after on update
            ("vin.erp.orders", b'{"id":"O-1001"}', b'{"op":"u","after":null}'),
            # Mismatched after.id vs key.id
            ("vin.erp.credit_requests", b'{"id":"R-1001"}', b'{"op":"c","after":{"id":"R-9999"}}'),
            # Tombstone missing key
            ("vin.crm.accounts", None, None),
        ]
        for topic, key_b, val_b in cases:
            row, bad = parse_cdc_message(
                topic=topic,
                partition_id=0,
                offset_id=10,
                key_bytes=key_b,
                value_bytes=val_b,
            )
            self.assertIsNone(row, f"Expected quarantine for {topic} {key_b!r} {val_b!r}")
            self.assertIsNotNone(bad)

    def test_compute_cdc_delay_seconds(self) -> None:
        self.assertEqual(compute_cdc_delay_seconds(None, 1000.0), 0.0)
        self.assertEqual(compute_cdc_delay_seconds(0, 1000.0), 0.0)
        self.assertEqual(compute_cdc_delay_seconds(1_000_000, 1002.5), 2.5)
        # Future source timestamp clamped to 0.0
        self.assertEqual(compute_cdc_delay_seconds(2_000_000, 1000.0), 0.0)


class TestDocumentHelpersAndLineage(unittest.TestCase):
    def test_doc_helpers(self) -> None:
        p1 = doc_point_id("DOC-CREDIT-01")
        p2 = doc_point_id("DOC-CREDIT-01")
        p3 = doc_point_id("DOC-CREDIT-02")
        self.assertEqual(p1, p2)
        self.assertNotEqual(p1, p3)
        parsed = uuid.UUID(p1)
        self.assertEqual(parsed.version, 5)

        h1 = compute_content_hash(b"hello")
        h2 = compute_content_hash(b"hello")
        self.assertEqual(len(h1), 64)
        self.assertEqual(h1, h2)

        text = build_embedding_text({"title": "Tieu de", "content": "Noi dung"})
        self.assertEqual(text, "Tieu de\n\nNoi dung")

    def test_openlineage_event_builder_and_emitter(self) -> None:
        ts = datetime(2026, 6, 15, 10, 20, 30, tzinfo=timezone.utc)
        ev_start = build_openlineage_event(
            event_type="START",
            step="gold",
            airflow_run_id="scheduled__2026-06-15T10:20:00+00:00",
            inputs=["silver/accounts", "silver/orders"],
            event_time=ts,
        )
        ev_complete = build_openlineage_event(
            event_type="COMPLETE",
            step="gold",
            airflow_run_id="scheduled__2026-06-15T10:20:00+00:00",
            inputs=["silver/accounts", "silver/orders"],
            outputs=[{"name": "gold/account_facts", "rowCount": 200}],
            event_time=ts,
        )
        self.assertEqual(ev_start["run"]["runId"], ev_complete["run"]["runId"])
        self.assertEqual(
            ev_start["run"]["runId"],
            derive_run_uuid("scheduled__2026-06-15T10:20:00+00:00", "gold"),
        )
        self.assertEqual(ev_complete["job"]["name"], "pipeline.gold")
        self.assertEqual(
            ev_complete["outputs"][0]["facets"]["outputStatistics"]["rowCount"],
            200,
        )

        storage = FakeMemoryStorage()
        key = emit_lineage_event(
            storage,
            event_type="FAIL",
            step="contract",
            airflow_run_id="run-42",
            inputs=["silver/accounts"],
            error_message="credit cap exceeded",
        )
        self.assertRegex(key, r"^lineage/[0-9]{8}/.*_contract_run-42_fail\.json$")
        stored = storage.get_json(key)
        self.assertEqual(stored["eventType"], "FAIL")
        self.assertEqual(stored["run"]["facets"]["errorMessage"]["message"], "credit cap exceeded")

        with self.assertRaises(ValueError):
            build_openlineage_event(event_type="UNKNOWN", step="bronze", airflow_run_id="r1")

        self.assertTrue(lineage_object_key("bronze", "r/1:2", "START", now=ts).startswith("lineage/20260615/"))


@unittest.skipUnless(
    HAS_DUCKDB and HAS_PYARROW and HAS_YAML and HAS_PROM,
    "Requires duckdb, pyarrow, pyyaml, and prometheus_client (installed in pipeline container)",
)
class TestDuckDBContractExecution(unittest.TestCase):
    def test_contract_passes_valid_data_and_blocks_segment_cap_violation(self) -> None:
        import duckdb
        import pyarrow as pa

        storage = FakeMemoryStorage()
        con = duckdb.connect(":memory:")
        try:
            accounts_ok = pa.Table.from_pylist(
                [
                    {
                        "id": "C-1001",
                        "display_name": "Cong ty Alpha",
                        "region": "Ha Noi",
                        "segment": "sme",
                        "status": "active",
                        "credit_vnd": 300_000_000,
                        "updated_at": "2026-01-01T00:00:00Z",
                    },
                    {
                        "id": "C-1002",
                        "display_name": "Cong ty Beta",
                        "region": "TP. Ho Chi Minh",
                        "segment": "enterprise",
                        "status": "active",
                        "credit_vnd": 9_000_000_000,
                        "updated_at": "2026-01-01T00:00:00Z",
                    },
                ]
            )
            orders_ok = pa.Table.from_pylist(
                [
                    {
                        "id": "O-1001",
                        "account_id": "C-1001",
                        "amount_vnd": 50_000_000,
                        "status": "paid",
                        "updated_at": "2026-01-01T00:00:00Z",
                    }
                ]
            )
            crs_ok = pa.Table.from_pylist(
                [
                    {
                        "id": "R-1001",
                        "account_id": "C-1001",
                        "requested_vnd": 50_000_000,
                        "reason": "Mo rong chi nhanh",
                        "status": "submitted",
                        "idempotency_key": "req-key-00001",
                        "updated_at": "2026-01-01T00:00:00Z",
                    }
                ]
            )
            docs_ok = pa.Table.from_pylist(
                [
                    {
                        "id": "DOC-CREDIT-01",
                        "title": "Chinh sach han muc",
                        "category": "credit",
                        "min_role": "viewer",
                        "content": "Noi dung chinh sach.",
                    }
                ]
            )
            con.register("silver_accounts", accounts_ok)
            con.register("silver_orders", orders_ok)
            con.register("silver_credit_requests", crs_ok)
            con.register("silver_documents", docs_ok)

            res = evaluate_contract(
                con=con,
                storage=storage,
                contract_path=CONTRACT_PATH,
                dataset_names=("accounts", "orders", "credit_requests"),
                scope="silver",
                step_name="contract",
                airflow_run_id="unit-ok-1",
            )
            self.assertTrue(res["ok"])
            self.assertGreaterEqual(res["checks"], 18)

            res_docs = evaluate_contract(
                con=con,
                storage=storage,
                contract_path=CONTRACT_PATH,
                dataset_names=("documents",),
                scope="documents",
                step_name="docs_contract",
                airflow_run_id="unit-docs-1",
            )
            self.assertTrue(res_docs["ok"])
            self.assertGreaterEqual(res_docs["checks"], 6)

            # Inject SME credit cap violation (500M > 400M)
            accounts_bad = pa.Table.from_pylist(
                [
                    {
                        "id": "C-1001",
                        "display_name": "Cong ty Alpha",
                        "region": "Ha Noi",
                        "segment": "sme",
                        "status": "active",
                        "credit_vnd": 500_000_000,
                        "updated_at": "2026-01-01T00:00:00Z",
                    }
                ]
            )
            con.register("silver_accounts", accounts_bad)
            with self.assertRaises(ContractViolationError) as ctx:
                evaluate_contract(
                    con=con,
                    storage=storage,
                    contract_path=CONTRACT_PATH,
                    dataset_names=("accounts", "orders", "credit_requests"),
                    scope="silver",
                    step_name="contract",
                    airflow_run_id="unit-bad-1",
                )
            failed_names = [f["name"] for f in ctx.exception.failed]
            self.assertIn("accounts_segment_credit_cap", failed_names)
            quarantine = storage.get_json(ctx.exception.quarantine_key)
            self.assertIsNotNone(quarantine)
            self.assertEqual(quarantine["samples"]["accounts_segment_credit_cap"][0]["id"], "C-1001")
        finally:
            con.close()


if __name__ == "__main__":
    unittest.main()

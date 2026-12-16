"""Offline unit tests for Checkpoint 6 Prometheus, SLO rules, Grafana provisioning/dashboard, and ClickHouse config."""

from __future__ import annotations

import json
import re
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PROM_DIR = ROOT / "infra" / "prometheus"
GRAFANA_DIR = ROOT / "infra" / "grafana" / "provisioning"
CLICKHOUSE_DIR = ROOT / "infra" / "clickhouse"

PROM_CONFIG = PROM_DIR / "prometheus.yml"
PROM_ENTRYPOINT = PROM_DIR / "entrypoint.sh"
SLO_RULES = PROM_DIR / "slo_rules.yml"
GRAFANA_DS = GRAFANA_DIR / "datasources" / "prometheus.yml"
GRAFANA_PROVIDER = GRAFANA_DIR / "dashboards" / "provider.yml"
GRAFANA_DASHBOARD = GRAFANA_DIR / "dashboards" / "json" / "day28-overview.json"
CLICKHOUSE_MEMORY = CLICKHOUSE_DIR / "memory.xml"


def _parse_scrape_jobs(yaml_text: str) -> dict[str, str]:
    """Extract each scrape job block keyed by job_name from prometheus.yml using stdlib regex."""
    match = re.search(r"(?m)^scrape_configs:\s*$", yaml_text)
    if not match:
        return {}
    body = yaml_text[match.end() :]
    blocks = re.split(r"(?m)^  - job_name:\s*", body)
    jobs: dict[str, str] = {}
    for block in blocks[1:]:
        lines = block.splitlines()
        if not lines:
            continue
        job_name = lines[0].strip().strip('"').strip("'")
        jobs[job_name] = block
    return jobs


def _parse_alert_blocks(yaml_text: str) -> dict[str, str]:
    """Extract alert rule blocks keyed by alert name from slo_rules.yml."""
    blocks = re.split(r"(?m)^      - alert:\s*", yaml_text)
    alerts: dict[str, str] = {}
    for block in blocks[1:]:
        lines = block.splitlines()
        if not lines:
            continue
        alert_name = lines[0].strip().strip('"').strip("'")
        alerts[alert_name] = block
    return alerts


def _parse_record_blocks(yaml_text: str) -> dict[str, str]:
    """Extract recording rule blocks keyed by record name from slo_rules.yml."""
    blocks = re.split(r"(?m)^      - record:\s*", yaml_text)
    records: dict[str, str] = {}
    for block in blocks[1:]:
        lines = block.splitlines()
        if not lines:
            continue
        record_name = lines[0].strip().strip('"').strip("'")
        records[record_name] = block
    return records


class TestCheckpoint6PrometheusGrafana(unittest.TestCase):
    def test_01_prometheus_config_10_jobs_and_settings(self) -> None:
        self.assertTrue(PROM_CONFIG.is_file(), f"Missing {PROM_CONFIG}")
        text = PROM_CONFIG.read_text(encoding="utf-8")

        self.assertRegex(text, r"(?m)^\s*scrape_interval:\s*10s\s*$")
        self.assertRegex(text, r"(?m)^\s*evaluation_interval:\s*15s\s*$")
        self.assertIn("/etc/prometheus/slo_rules.yml", text)

        jobs = _parse_scrape_jobs(text)
        expected_jobs: dict[str, tuple[str, str]] = {
            "agent-api": ("agent-api:8000", "/metrics"),
            "litellm": ("litellm:4000", "/metrics/"),
            "pipeline": ("pipeline:8000", "/metrics"),
            "mcp-data": ("mcp-data:8000", "/metrics"),
            "mcp-knowledge": ("mcp-knowledge:8000", "/metrics"),
            "mcp-actions": ("mcp-actions:8000", "/metrics"),
            "research-agent": ("research-agent:8000", "/metrics"),
            "sandbox-runner": ("sandbox-runner:8000", "/metrics"),
            "qdrant": ("qdrant:6333", "/metrics"),
            "prometheus": ("localhost:9090", "/metrics"),
        }

        self.assertEqual(len(jobs), 10, f"Expected exactly 10 scrape jobs, found {len(jobs)}: {list(jobs.keys())}")
        self.assertEqual(set(jobs.keys()), set(expected_jobs.keys()))

        for job_name, (target, metrics_path) in expected_jobs.items():
            block = jobs[job_name]
            self.assertIn(target, block, f"Job {job_name} missing target {target}")
            self.assertRegex(
                block,
                rf"(?m)^\s*metrics_path:\s*{re.escape(metrics_path)}\s*$",
                f"Job {job_name} must set metrics_path: {metrics_path}",
            )

        # LiteLLM MUST have trailing slash to prevent HTTP 307 redirect.
        self.assertRegex(jobs["litellm"], r"(?m)^\s*metrics_path:\s*/metrics/\s*$")

        # Qdrant MUST authenticate via Bearer token from /tmp/qdrant_api_key.
        qdrant_block = jobs["qdrant"]
        self.assertRegex(qdrant_block, r"(?m)^\s*authorization:\s*$")
        self.assertRegex(qdrant_block, r"(?m)^\s*type:\s*Bearer\s*$")
        self.assertRegex(qdrant_block, r"(?m)^\s*credentials_file:\s*/tmp/qdrant_api_key\s*$")

    def test_02_prometheus_entrypoint_lf_and_secret_safety(self) -> None:
        self.assertTrue(PROM_ENTRYPOINT.is_file(), f"Missing {PROM_ENTRYPOINT}")
        raw = PROM_ENTRYPOINT.read_bytes()
        self.assertNotIn(b"\r", raw, "infra/prometheus/entrypoint.sh must use LF line endings only")

        text = raw.decode("utf-8")
        lines = text.splitlines()
        self.assertGreaterEqual(len(lines), 4)
        self.assertEqual(lines[0], "#!/bin/sh")
        self.assertRegex(text, r"(?m)^set -eu\s*$")
        self.assertNotRegex(text, r"(?m)^set\s+-[a-zA-Z]*x", "entrypoint.sh must never enable set -x")
        self.assertNotRegex(text, r"\becho\b.*QDRANT_API_KEY", "entrypoint.sh must never echo QDRANT_API_KEY")

        self.assertIn("printf '%s' \"${QDRANT_API_KEY:-}\" > /tmp/qdrant_api_key", text)
        self.assertIn("chmod 600 /tmp/qdrant_api_key", text)
        self.assertIn('exec /bin/prometheus "$@"', text)

    def test_03_slo_rules_recording_and_no_idle_false_positives(self) -> None:
        self.assertTrue(SLO_RULES.is_file(), f"Missing {SLO_RULES}")
        text = SLO_RULES.read_text(encoding="utf-8")

        self.assertRegex(text, r"(?m)^groups:\s*$")

        records = _parse_record_blocks(text)
        expected_records = {
            "day28:agent_availability_1h",
            "day28:agent_latency_p95_5m",
            "day28:pipeline_bronze_ok_15m",
        }
        self.assertEqual(set(records.keys()), expected_records)
        self.assertIn('day28_agent_chats_total{outcome!="error"}[1h]', records["day28:agent_availability_1h"])
        self.assertIn("clamp_min(", records["day28:agent_availability_1h"])
        self.assertIn("histogram_quantile(0.95", records["day28:agent_latency_p95_5m"])
        self.assertIn("day28_agent_chat_seconds_bucket[5m]", records["day28:agent_latency_p95_5m"])
        self.assertIn('step="bronze"', records["day28:pipeline_bronze_ok_15m"])
        self.assertIn('outcome="ok"', records["day28:pipeline_bronze_ok_15m"])
        self.assertIn("[15m]", records["day28:pipeline_bronze_ok_15m"])

        alerts = _parse_alert_blocks(text)
        expected_alerts = {
            "ScrapeDown",
            "PipelineStalled",
            "PipelineErrors",
            "AgentAvailabilityLow",
            "AgentLatencyHigh",
        }
        self.assertEqual(set(alerts.keys()), expected_alerts)

        # ScrapeDown: up == 0 for 15s
        self.assertRegex(alerts["ScrapeDown"], r"(?m)^\s*expr:\s*up == 0\s*$")
        self.assertRegex(alerts["ScrapeDown"], r"(?m)^\s*for:\s*15s\s*$")

        # PipelineStalled: bronze heartbeat == 0 for 1m (never time() - published_seconds)
        self.assertRegex(alerts["PipelineStalled"], r"(?m)^\s*expr:\s*day28:pipeline_bronze_ok_15m == 0\s*$")
        self.assertRegex(alerts["PipelineStalled"], r"(?m)^\s*for:\s*1m\s*$")

        # PipelineErrors: error|failed over 10m for 1m
        self.assertIn('outcome=~"error|failed"', alerts["PipelineErrors"])
        self.assertIn("[10m]", alerts["PipelineErrors"])
        self.assertRegex(alerts["PipelineErrors"], r"(?m)^\s*for:\s*1m\s*$")

        # AgentAvailabilityLow: < 0.99 with minimum volume >= 10 for 2m
        self.assertIn("day28:agent_availability_1h < 0.99", alerts["AgentAvailabilityLow"])
        self.assertIn(">= 10", alerts["AgentAvailabilityLow"])
        self.assertRegex(alerts["AgentAvailabilityLow"], r"(?m)^\s*for:\s*2m\s*$")

        # AgentLatencyHigh: > 20 with minimum volume >= 5 for 2m
        self.assertIn("day28:agent_latency_p95_5m > 20", alerts["AgentLatencyHigh"])
        self.assertIn(">= 5", alerts["AgentLatencyHigh"])
        self.assertRegex(alerts["AgentLatencyHigh"], r"(?m)^\s*for:\s*2m\s*$")

        # Explicitly verify NO alert expression uses day28_pipeline_published_seconds.
        for alert_name, block in alerts.items():
            self.assertNotIn(
                "day28_pipeline_published_seconds",
                block,
                f"Alert {alert_name} must never alert on day28_pipeline_published_seconds (causes idle false positives)",
            )

    def test_04_grafana_provisioning_yamls(self) -> None:
        self.assertTrue(GRAFANA_DS.is_file(), f"Missing {GRAFANA_DS}")
        ds_text = GRAFANA_DS.read_text(encoding="utf-8")
        self.assertRegex(ds_text, r"(?m)^apiVersion:\s*1\s*$")
        self.assertRegex(ds_text, r"(?m)^\s*-\s*name:\s*Prometheus\s*$")
        self.assertRegex(ds_text, r"(?m)^\s*uid:\s*prometheus\s*$")
        self.assertRegex(ds_text, r"(?m)^\s*type:\s*prometheus\s*$")
        self.assertRegex(ds_text, r"(?m)^\s*access:\s*proxy\s*$")
        self.assertRegex(ds_text, r"(?m)^\s*url:\s*http://prometheus:9090\s*$")
        self.assertRegex(ds_text, r"(?m)^\s*isDefault:\s*true\s*$")
        self.assertRegex(ds_text, r"(?m)^\s*editable:\s*true\s*$")

        self.assertTrue(GRAFANA_PROVIDER.is_file(), f"Missing {GRAFANA_PROVIDER}")
        prov_text = GRAFANA_PROVIDER.read_text(encoding="utf-8")
        self.assertRegex(prov_text, r"(?m)^apiVersion:\s*1\s*$")
        self.assertIn("Day 28 Capstone", prov_text)
        self.assertRegex(prov_text, r"(?m)^\s*type:\s*file\s*$")
        self.assertRegex(prov_text, r"(?m)^\s*path:\s*/etc/grafana/provisioning/dashboards/json\s*$")

    def test_05_grafana_dashboard_json_14_panels_and_layout(self) -> None:
        self.assertTrue(GRAFANA_DASHBOARD.is_file(), f"Missing {GRAFANA_DASHBOARD}")
        dashboard = json.loads(GRAFANA_DASHBOARD.read_text(encoding="utf-8"))

        self.assertEqual(dashboard.get("uid"), "day28-overview")
        self.assertEqual(dashboard.get("title"), "Vin Day 28 · Internal Data Assistant Overview")
        self.assertEqual(dashboard.get("schemaVersion"), 39)
        self.assertEqual(dashboard.get("refresh"), "15s")

        panels = dashboard.get("panels")
        self.assertIsInstance(panels, list)
        self.assertGreaterEqual(len(panels), 12)
        self.assertEqual(len(panels), 14, f"Expected 14 panels, got {len(panels)}")

        seen_ids: set[int] = set()
        occupied_cells: dict[tuple[int, int], int] = {}
        all_exprs: list[str] = []

        for panel in panels:
            pid = panel.get("id")
            self.assertIsInstance(pid, int)
            self.assertNotIn(pid, seen_ids, f"Duplicate panel id: {pid}")
            seen_ids.add(pid)

            title = panel.get("title")
            self.assertIsInstance(title, str)
            self.assertTrue(title.strip(), f"Panel {pid} has empty title")

            ds = panel.get("datasource")
            self.assertIsInstance(ds, dict, f"Panel {pid} missing datasource object")
            self.assertEqual(ds.get("type"), "prometheus", f"Panel {pid} datasource type mismatch")
            self.assertEqual(ds.get("uid"), "prometheus", f"Panel {pid} datasource uid mismatch")

            gp = panel.get("gridPos")
            self.assertIsInstance(gp, dict, f"Panel {pid} missing gridPos")
            x, y, w, h = gp.get("x"), gp.get("y"), gp.get("w"), gp.get("h")
            for coord_name, coord in (("x", x), ("y", y), ("w", w), ("h", h)):
                self.assertIsInstance(coord, int, f"Panel {pid} gridPos.{coord_name} must be int")
            self.assertGreaterEqual(x, 0)
            self.assertGreaterEqual(y, 0)
            self.assertGreater(w, 0)
            self.assertGreater(h, 0)
            self.assertLessEqual(x + w, 24, f"Panel {pid} overflows 24-column Grafana grid")

            for cx in range(x, x + w):
                for cy in range(y, y + h):
                    self.assertNotIn(
                        (cx, cy),
                        occupied_cells,
                        f"Panel {pid} overlaps panel {occupied_cells.get((cx, cy))} at ({cx}, {cy})",
                    )
                    occupied_cells[(cx, cy)] = pid

            targets = panel.get("targets")
            self.assertIsInstance(targets, list)
            self.assertGreaterEqual(len(targets), 1, f"Panel {pid} has no PromQL targets")
            for target in targets:
                tds = target.get("datasource")
                self.assertIsInstance(tds, dict)
                self.assertEqual(tds.get("uid"), "prometheus", f"Panel {pid} target datasource uid mismatch")
                expr = target.get("expr")
                self.assertIsInstance(expr, str)
                self.assertTrue(expr.strip(), f"Panel {pid} has empty PromQL expr")
                all_exprs.append(expr)

        combined_exprs = "\n".join(all_exprs)
        required_promql_tokens = [
            "sum(up)",
            "day28_agent_chats_total",
            "day28_agent_chat_seconds_bucket",
            "histogram_quantile(0.95",
            "histogram_quantile(0.50",
            "day28:agent_availability_1h",
            "day28_mcp_tool_calls_total",
            "day28_agent_tool_denied_total",
            "day28_pipeline_gold_version",
            "day28:pipeline_bronze_ok_15m",
            "day28_pipeline_steps_total",
            "day28_pipeline_cdc_delay_seconds",
            "day28_sandbox_runs_total",
            "day28_a2a_tasks_total",
            "litellm_proxy_total_requests_metric",
        ]
        for token in required_promql_tokens:
            self.assertIn(token, combined_exprs, f"Dashboard missing expected PromQL token: {token}")

    def test_06_clickhouse_memory_xml_valid(self) -> None:
        self.assertTrue(CLICKHOUSE_MEMORY.is_file(), f"Missing {CLICKHOUSE_MEMORY}")
        tree = ET.parse(CLICKHOUSE_MEMORY)
        root = tree.getroot()
        self.assertEqual(root.tag, "clickhouse")

        max_mem = root.find("max_server_memory_usage")
        self.assertIsNotNone(max_mem)
        self.assertEqual(int((max_mem.text or "").strip()), 750_000_000)

        max_queries = root.find("max_concurrent_queries")
        self.assertIsNotNone(max_queries)
        self.assertEqual(int((max_queries.text or "").strip()), 32)

        mark_cache = root.find("mark_cache_size")
        self.assertIsNotNone(mark_cache)
        self.assertEqual(int((mark_cache.text or "").strip()), 67_108_864)


if __name__ == "__main__":
    unittest.main()

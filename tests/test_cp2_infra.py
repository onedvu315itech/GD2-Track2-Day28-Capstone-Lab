"""Offline infrastructure & unit tests for Checkpoint 2 (Kafka + Debezium CDC)."""

from __future__ import annotations

import base64
import importlib.util
import io
import json
import re
import subprocess
import sys
import unittest
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = ROOT / "scripts"


def _load_script_module(name: str, filename: str) -> ModuleType:
    path = SCRIPTS_DIR / filename
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


wait_ready_mod = _load_script_module("cp2_wait_ready_mod", "wait-ready.py")
verify_mod = _load_script_module("cp2_verify_mod", "verify-checkpoint.py")


class _FakeHTTPResponse:
    def __init__(self, status: int, body: str) -> None:
        self.status = status
        self._body = body.encode("utf-8")

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> "_FakeHTTPResponse":
        return self

    def __exit__(self, *args: object) -> None:
        return None


class TestCheckpoint2Infra(unittest.TestCase):
    def test_01_debezium_connector_json(self) -> None:
        cfg_path = ROOT / "infra" / "debezium" / "connector.json"
        self.assertTrue(cfg_path.is_file(), "infra/debezium/connector.json must exist")

        data = json.loads(cfg_path.read_text(encoding="utf-8"))
        self.assertEqual(data.get("name"), "vin-day28-pg-cdc")
        cfg = data.get("config")
        self.assertIsInstance(cfg, dict)

        expected = {
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "database.hostname": "postgres",
            "database.port": "5432",
            "database.user": "cdc",
            "database.password": "${CDC_PASSWORD}",
            "database.dbname": "capstone",
            "plugin.name": "pgoutput",
            "publication.name": "day28_publication",
            "publication.autocreate.mode": "disabled",
            "slot.name": "day28_slot",
            "topic.prefix": "vin",
            "table.include.list": "crm.accounts,erp.orders,erp.credit_requests",
            "snapshot.mode": "initial",
            "tombstones.on.delete": "true",
            "decimal.handling.mode": "string",
            "key.converter": "org.apache.kafka.connect.json.JsonConverter",
            "key.converter.schemas.enable": "false",
            "value.converter": "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable": "false",
        }
        for key, val in expected.items():
            self.assertEqual(cfg.get(key), val, f"connector.json config[{key!r}] mismatch")

    def test_02_register_cdc_sh_lf_and_safety(self) -> None:
        script_path = ROOT / "infra" / "debezium" / "register-cdc.sh"
        self.assertTrue(script_path.is_file(), "infra/debezium/register-cdc.sh must exist")

        raw = script_path.read_bytes()
        self.assertNotIn(b"\r\n", raw, "register-cdc.sh must use LF line endings, not CRLF")
        self.assertNotIn(b"\r", raw, "register-cdc.sh must not contain CR bytes")

        text = raw.decode("utf-8")
        self.assertTrue(text.startswith("#!/bin/sh\n"), "register-cdc.sh must start with #!/bin/sh")
        self.assertIn("set -eu", text)
        self.assertNotIn("set -x", text, "register-cdc.sh must never enable shell trace (would leak secrets)")
        self.assertIn("CDC_PASSWORD", text)
        self.assertIn("/connectors", text)
        self.assertIn("/config", text)
        self.assertIn("/status", text)
        self.assertIn("-X PUT", text)
        self.assertIn("RUNNING", text)
        self.assertIn("while [", text)
        self.assertIsNone(
            re.search(r"echo[^\n]*\$(\{)?CDC_PASSWORD", text),
            "register-cdc.sh must not echo CDC_PASSWORD",
        )

    def test_03_compose_cp2_yaml_structure(self) -> None:
        compose_text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertRegex(compose_text, r"(?m)^  kafka_data:\s*\{\}\s*$")
        for svc in ("kafka", "connect", "register-cdc"):
            self.assertRegex(
                compose_text,
                rf"(?m)^  {re.escape(svc)}:\s*$",
                f"docker-compose.yml must define service {svc}",
            )
        self.assertIn("apache/kafka:3.9.1", compose_text)
        self.assertIn("quay.io/debezium/connect:3.2.0.Final", compose_text)
        self.assertIn("127.0.0.1:28115:8083", compose_text)
        self.assertIn("/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list", compose_text)
        self.assertIn("./infra/debezium/connector.json:/config/connector.json:ro", compose_text)
        self.assertIn("./infra/debezium/register-cdc.sh:/config/register-cdc.sh:ro", compose_text)

        # Verify Kafka CLUSTER_ID is a valid 22-char URL-safe Base64 16-byte UUID required by KRaft StorageTool
        match = re.search(r"(?m)^\s+CLUSTER_ID:\s*([A-Za-z0-9_-]+)\s*$", compose_text)
        self.assertIsNotNone(match, "kafka service must define CLUSTER_ID")
        cluster_id = match.group(1)  # type: ignore[union-attr]
        self.assertEqual(len(cluster_id), 22, f"Kafka KRaft CLUSTER_ID must be 22-char base64url UUID, got {cluster_id!r}")
        decoded = base64.urlsafe_b64decode(cluster_id + "==")
        self.assertEqual(len(decoded), 16, "Kafka KRaft CLUSTER_ID must decode to 16 bytes")

    def test_04_docker_compose_config_cp2(self) -> None:
        proc = subprocess.run(
            ["docker", "compose", "--env-file", ".env.example", "config", "--format", "json"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, f"docker compose config failed: {proc.stderr}")
        cfg = json.loads(proc.stdout)

        volumes = cfg.get("volumes", {})
        self.assertIn("kafka_data", volumes)

        services = cfg.get("services", {})
        for svc_name in ("kafka", "connect", "register-cdc"):
            self.assertIn(svc_name, services)
            svc = services[svc_name]
            self.assertNotIn("profiles", svc, f"{svc_name} should not define profiles in CP2")
            self.assertEqual(set(svc.get("networks", {}).keys()), {"core-net"})
            mem = (
                svc.get("mem_limit")
                or svc.get("deploy", {}).get("resources", {}).get("limits", {}).get("memory")
            )
            self.assertIsNotNone(mem, f"{svc_name} must define mem_limit")

        # kafka checks
        kafka = services["kafka"]
        self.assertEqual(kafka.get("image"), "apache/kafka:3.9.1")
        self.assertFalse(kafka.get("ports"), "kafka must not publish host ports")
        kafka_env = kafka.get("environment", {})
        self.assertEqual(str(kafka_env.get("KAFKA_NODE_ID")), "1")
        self.assertEqual(kafka_env.get("KAFKA_PROCESS_ROLES"), "broker,controller")
        self.assertEqual(kafka_env.get("KAFKA_ADVERTISED_LISTENERS"), "PLAINTEXT://kafka:9092")
        self.assertEqual(kafka_env.get("KAFKA_CONTROLLER_QUORUM_VOTERS"), "1@kafka:9093")
        kafka_hc = " ".join(kafka.get("healthcheck", {}).get("test", []))
        self.assertIn("kafka-topics.sh", kafka_hc)

        # connect checks
        connect = services["connect"]
        self.assertEqual(connect.get("image"), "quay.io/debezium/connect:3.2.0.Final")
        connect_ports = connect.get("ports", [])
        self.assertEqual(len(connect_ports), 1)
        self.assertEqual(connect_ports[0].get("host_ip"), "127.0.0.1")
        self.assertEqual(str(connect_ports[0].get("published")), "28115")
        self.assertEqual(str(connect_ports[0].get("target")), "8083")
        connect_deps = connect.get("depends_on", {})
        self.assertEqual(connect_deps.get("postgres", {}).get("condition"), "service_healthy")
        self.assertEqual(connect_deps.get("kafka", {}).get("condition"), "service_healthy")
        connect_env = connect.get("environment", {})
        self.assertEqual(connect_env.get("BOOTSTRAP_SERVERS"), "kafka:9092")
        self.assertEqual(connect_env.get("GROUP_ID"), "vin-day28-connect")
        self.assertEqual(str(connect_env.get("CONNECT_KEY_CONVERTER_SCHEMAS_ENABLE")).lower(), "false")
        self.assertEqual(str(connect_env.get("CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE")).lower(), "false")
        connect_hc = " ".join(connect.get("healthcheck", {}).get("test", []))
        self.assertIn("http://127.0.0.1:8083/connectors", connect_hc)

        # register-cdc checks
        reg = services["register-cdc"]
        self.assertEqual(reg.get("image"), "quay.io/debezium/connect:3.2.0.Final")
        self.assertEqual(reg.get("restart"), "no")
        self.assertFalse(reg.get("ports"), "register-cdc must not publish host ports")
        self.assertEqual(reg.get("depends_on", {}).get("connect", {}).get("condition"), "service_healthy")
        self.assertEqual(reg.get("entrypoint"), ["/bin/sh", "/config/register-cdc.sh"])

    def test_05_wait_ready_cp2_services(self) -> None:
        self.assertIn("kafka", wait_ready_mod.HEALTHCHECK_SERVICES)
        self.assertIn("connect", wait_ready_mod.HEALTHCHECK_SERVICES)
        self.assertIn("register-cdc", wait_ready_mod.ONE_SHOT_SERVICES)

        all_ready_stack = [
            {"Service": "postgres", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "minio", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "minio-init", "State": "exited", "Health": "", "ExitCode": 0},
            {"Service": "qdrant", "State": "running", "Health": "", "ExitCode": 0},
            {"Service": "vllm-embedding", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "litellm", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "kafka", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "connect", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "register-cdc", "State": "exited", "Health": "", "ExitCode": 0},
        ]
        ready, pending, failed = wait_ready_mod.evaluate_compose_services(all_ready_stack)
        self.assertTrue(ready)
        self.assertEqual(pending, [])
        self.assertEqual(failed, [])

        starting_cp2 = [
            {"Service": "kafka", "State": "running", "Health": "starting", "ExitCode": 0},
            {"Service": "connect", "State": "running", "Health": "starting", "ExitCode": 0},
            {"Service": "register-cdc", "State": "running", "Health": "", "ExitCode": 0},
        ]
        ready2, pending2, failed2 = wait_ready_mod.evaluate_compose_services(starting_cp2)
        self.assertFalse(ready2)
        self.assertEqual(failed2, [])
        self.assertEqual(len(pending2), 3)

        failed_reg = [
            {"Service": "kafka", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "connect", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "register-cdc", "State": "exited", "Health": "", "ExitCode": 1},
        ]
        sleep_calls: list[float] = []
        with self.assertRaises(RuntimeError) as ctx:
            wait_ready_mod.wait_until_ready(
                timeout=30,
                interval=2,
                qdrant_url=None,
                ps_fn=lambda: failed_reg,
                logs_fn=lambda svc: f"mock error from {svc}",
                sleep_fn=sleep_calls.append,
            )
        self.assertIn("register-cdc", str(ctx.exception))
        self.assertEqual(sleep_calls, [])

    def test_06_makefile_cp2_workflow(self) -> None:
        text = (ROOT / "Makefile").read_text(encoding="utf-8")
        self.assertRegex(text, r"(?m)^CP\s*\?=\s*[2-9]\b")
        up_block = re.search(r"(?ms)^up:\s*\n((?:\t[^\n]*\n)+)", text)
        self.assertIsNotNone(up_block, "Makefile must define up: recipe")
        up_recipe = up_block.group(1)  # type: ignore[union-attr]
        expected_order = [
            "scripts/init-env.py",
            "scripts/generate-data.py",
            "docker compose up -d",
            "scripts/wait-ready.py",
            "scripts/bootstrap-litellm.py",
            "scripts/seed-db.py",
        ]
        positions = [up_recipe.find(step) for step in expected_order]
        for step, pos in zip(expected_order, positions):
            self.assertGreaterEqual(pos, 0, f"Makefile up: missing step {step!r}")
        self.assertEqual(positions, sorted(positions), f"Makefile up: steps out of order: {positions}")

        self.assertIn("--checkpoint $(CP)", text)
        self.assertIn('test_cp*.py', text)

    def test_07_verify_checkpoint_cp2_helpers_and_determinism(self) -> None:
        # parse_kafka_offsets
        parsed_off = verify_mod.parse_kafka_offsets(
            "vin.crm.accounts:0:200\nvin.crm.accounts:1:5\nWARNING: ignore me\n"
        )
        self.assertEqual(parsed_off, {0: 200, 1: 5})

        # parse_debezium_event (schema-less and envelope)
        ev1 = verify_mod.parse_debezium_event('{"op":"u","after":{"id":"C-1001","credit_vnd":301000000}}')
        self.assertIsNotNone(ev1)
        self.assertEqual(ev1["op"], "u")  # type: ignore[index]
        ev2 = verify_mod.parse_debezium_event('{"schema":{},"payload":{"op":"c","after":{"id":"C-1002"}}}')
        self.assertIsNotNone(ev2)
        self.assertEqual(ev2["op"], "c")  # type: ignore[index]
        self.assertIsNone(verify_mod.parse_debezium_event("Processed a total of 1 messages"))

        # check_cp2_debezium_status with fake urlopen (no network socket required)
        running_json = json.dumps(
            {
                "name": "vin-day28-pg-cdc",
                "connector": {"state": "RUNNING", "worker_id": "connect:8083"},
                "tasks": [{"id": 0, "state": "RUNNING", "worker_id": "connect:8083"}],
                "type": "source",
            }
        )
        res_ok = verify_mod.check_cp2_debezium_status(
            urlopen=lambda req, timeout=15.0: _FakeHTTPResponse(200, running_json)
        )
        self.assertTrue(res_ok.passed, "\n".join(res_ok.details))

        failed_json = json.dumps(
            {
                "name": "vin-day28-pg-cdc",
                "connector": {"state": "RUNNING", "worker_id": "connect:8083"},
                "tasks": [{"id": 0, "state": "FAILED", "worker_id": "connect:8083"}],
                "type": "source",
            }
        )
        res_fail = verify_mod.check_cp2_debezium_status(
            urlopen=lambda req, timeout=15.0: _FakeHTTPResponse(200, failed_json)
        )
        self.assertFalse(res_fail.passed)

        # CLI parser check
        args_cp2 = verify_mod.build_parser().parse_args(["--checkpoint", "2"])
        self.assertEqual(args_cp2.checkpoint, 2)
        self.assertIsNone(args_cp2.evidence)

        # Check 1 deterministic generation runs offline cleanly if generate-data.py exists
        gen_script = ROOT / "scripts" / "generate-data.py"
        if gen_script.is_file():
            det_res = verify_mod.check_cp2_deterministic_generation(generate_script=gen_script, seed=42)
            self.assertTrue(det_res.passed, "\n".join(det_res.details))


if __name__ == "__main__":
    unittest.main()

"""Offline infrastructure & unit tests for Checkpoint 3 (Lakehouse Pipeline + Airflow DAGs)."""

from __future__ import annotations

import ast
import importlib.util
import io
import json
import os
import re
import subprocess
import sys
import types
import unittest
import urllib.error
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = ROOT / "scripts"
DAGS_DIR = ROOT / "services" / "airflow" / "dags"


def _load_script_module(name: str, filename: str) -> ModuleType:
    path = SCRIPTS_DIR / filename
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


wait_ready_mod = _load_script_module("cp3_wait_ready_mod", "wait-ready.py")
verify_mod = _load_script_module("cp3_verify_mod", "verify-checkpoint.py")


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


def _load_dag_with_fake_airflow(dag_path: Path, mod_name: str) -> tuple[ModuleType, type[Exception], list[dict[str, Any]], list[dict[str, Any]]]:
    """Load an Airflow DAG module with a lightweight fake `airflow` package so callables can be unit-tested offline."""
    created_dags: list[dict[str, Any]] = []
    created_tasks: list[dict[str, Any]] = []

    class FakeAirflowFailException(Exception):
        pass

    class FakeDAG:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.kwargs = kwargs
            created_dags.append(kwargs)

        def __enter__(self) -> "FakeDAG":
            return self

        def __exit__(self, *args: Any) -> None:
            return None

    class FakeOperator:
        op_type = "Operator"

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.task_id = kwargs.get("task_id")
            self.kwargs = kwargs
            self.downstream: list[str] = []
            created_tasks.append({"type": self.op_type, "kwargs": kwargs, "node": self})

        def __rshift__(self, other: "FakeOperator") -> "FakeOperator":
            self.downstream.append(str(other.task_id))
            return other

    class FakePythonOperator(FakeOperator):
        op_type = "PythonOperator"

    class FakeShortCircuitOperator(FakeOperator):
        op_type = "ShortCircuitOperator"

    airflow_pkg = types.ModuleType("airflow")
    airflow_pkg.DAG = FakeDAG  # type: ignore[attr-defined]
    exc_mod = types.ModuleType("airflow.exceptions")
    exc_mod.AirflowFailException = FakeAirflowFailException  # type: ignore[attr-defined]
    ops_pkg = types.ModuleType("airflow.operators")
    ops_py = types.ModuleType("airflow.operators.python")
    ops_py.PythonOperator = FakePythonOperator  # type: ignore[attr-defined]
    ops_py.ShortCircuitOperator = FakeShortCircuitOperator  # type: ignore[attr-defined]

    fake_modules = {
        "airflow": airflow_pkg,
        "airflow.exceptions": exc_mod,
        "airflow.operators": ops_pkg,
        "airflow.operators.python": ops_py,
    }
    with mock.patch.dict(sys.modules, fake_modules):
        spec = importlib.util.spec_from_file_location(mod_name, dag_path)
        if spec is None or spec.loader is None:
            raise RuntimeError(f"Unable to load DAG {dag_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module, FakeAirflowFailException, created_dags, created_tasks


def _extract_imported_roots(source: str) -> set[str]:
    tree = ast.parse(source)
    roots: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                roots.add(alias.name.split(".", 1)[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            roots.add(node.module.split(".", 1)[0])
    return roots


class TestCheckpoint3Infra(unittest.TestCase):
    def test_01_dag_lakehouse_cdc_syntax_structure_and_422_handling(self) -> None:
        dag_path = DAGS_DIR / "dag_lakehouse_cdc.py"
        self.assertTrue(dag_path.is_file(), "services/airflow/dags/dag_lakehouse_cdc.py must exist")
        source = dag_path.read_text(encoding="utf-8")

        # Only stdlib + core airflow imports (no extra Airflow provider dependencies).
        imported = _extract_imported_roots(source)
        allowed = {"__future__", "datetime", "json", "os", "typing", "urllib", "airflow"}
        self.assertTrue(imported.issubset(allowed), f"Unexpected imports in dag_lakehouse_cdc.py: {imported - allowed}")
        self.assertNotIn("airflow.providers", source)

        mod, fake_fail_exc, dags, tasks = _load_dag_with_fake_airflow(dag_path, "test_dag_lakehouse_cdc")
        self.assertEqual(len(dags), 1)
        dag_cfg = dags[0]
        self.assertEqual(dag_cfg.get("dag_id"), "dag_lakehouse_cdc")
        self.assertEqual(dag_cfg.get("schedule"), "* * * * *")
        self.assertIs(dag_cfg.get("catchup"), False)
        self.assertEqual(dag_cfg.get("max_active_runs"), 1)
        self.assertIs(dag_cfg.get("is_paused_upon_creation"), False)
        self.assertEqual(dag_cfg.get("default_args", {}).get("retries"), 2)

        by_id = {t["kwargs"]["task_id"]: t for t in tasks}
        self.assertEqual(
            list(by_id.keys()),
            ["cdc_to_bronze", "bronze_to_silver", "contract_check", "silver_to_gold", "publish"],
        )
        self.assertEqual(by_id["cdc_to_bronze"]["type"], "ShortCircuitOperator")
        self.assertEqual(by_id["contract_check"]["kwargs"].get("retries"), 0)

        # Verify task chain ordering.
        self.assertEqual(by_id["cdc_to_bronze"]["node"].downstream, ["bronze_to_silver"])
        self.assertEqual(by_id["bronze_to_silver"]["node"].downstream, ["contract_check"])
        self.assertEqual(by_id["contract_check"]["node"].downstream, ["silver_to_gold"])
        self.assertEqual(by_id["silver_to_gold"]["node"].downstream, ["publish"])

        # Exercise callables with mocked urllib.request.urlopen.
        seen_requests: list[tuple[str, str | None, dict[str, Any]]] = []

        def fake_urlopen_ok(req: Any, timeout: int = 120) -> _FakeHTTPResponse:
            seen_requests.append((req.full_url, req.get_header("Authorization"), json.loads(req.data.decode("utf-8"))))
            return _FakeHTTPResponse(200, json.dumps({"changed": False, "rows": 0}))

        with mock.patch.dict(os.environ, {"PIPELINE_TOKEN": "tok-test-123", "PIPELINE_URL": "http://pipeline:8000"}):
            with mock.patch.object(mod.urllib.request, "urlopen", side_effect=fake_urlopen_ok):
                changed = mod.run_bronze(run_id="manual__1")
            self.assertIs(changed, False)
            self.assertEqual(seen_requests[-1][0], "http://pipeline:8000/steps/bronze")
            self.assertEqual(seen_requests[-1][1], "Bearer tok-test-123")
            self.assertEqual(seen_requests[-1][2], {"airflow_run_id": "manual__1"})

            def fake_urlopen_422(req: Any, timeout: int = 120) -> _FakeHTTPResponse:
                raise urllib.error.HTTPError(
                    req.full_url, 422, "Unprocessable Entity", {}, io.BytesIO(b'{"failed":["cap_check"]}')
                )

            with mock.patch.object(mod.urllib.request, "urlopen", side_effect=fake_urlopen_422):
                with self.assertRaises(fake_fail_exc):
                    mod.run_contract(run_id="manual__2")

            def fake_urlopen_500(req: Any, timeout: int = 120) -> _FakeHTTPResponse:
                raise urllib.error.HTTPError(
                    req.full_url, 500, "Internal Server Error", {}, io.BytesIO(b"transient error")
                )

            with mock.patch.object(mod.urllib.request, "urlopen", side_effect=fake_urlopen_500):
                with self.assertRaises(RuntimeError):
                    mod.run_silver(run_id="manual__3")

    def test_02_dag_documents_qdrant_syntax_structure_and_422_handling(self) -> None:
        dag_path = DAGS_DIR / "dag_documents_qdrant.py"
        self.assertTrue(dag_path.is_file(), "services/airflow/dags/dag_documents_qdrant.py must exist")
        source = dag_path.read_text(encoding="utf-8")

        imported = _extract_imported_roots(source)
        allowed = {"__future__", "datetime", "json", "os", "typing", "urllib", "airflow"}
        self.assertTrue(imported.issubset(allowed), f"Unexpected imports in dag_documents_qdrant.py: {imported - allowed}")
        self.assertNotIn("airflow.providers", source)

        mod, fake_fail_exc, dags, tasks = _load_dag_with_fake_airflow(dag_path, "test_dag_documents_qdrant")
        self.assertEqual(len(dags), 1)
        dag_cfg = dags[0]
        self.assertEqual(dag_cfg.get("dag_id"), "dag_documents_qdrant")
        self.assertEqual(dag_cfg.get("schedule"), "*/10 * * * *")
        self.assertIs(dag_cfg.get("catchup"), False)
        self.assertEqual(dag_cfg.get("max_active_runs"), 1)
        self.assertIs(dag_cfg.get("is_paused_upon_creation"), False)

        by_id = {t["kwargs"]["task_id"]: t for t in tasks}
        self.assertEqual(
            list(by_id.keys()),
            ["docs_bronze", "docs_silver", "docs_contract", "docs_embed"],
        )
        self.assertEqual(by_id["docs_bronze"]["type"], "ShortCircuitOperator")
        self.assertEqual(by_id["docs_contract"]["kwargs"].get("retries"), 0)
        self.assertEqual(by_id["docs_bronze"]["node"].downstream, ["docs_silver"])
        self.assertEqual(by_id["docs_silver"]["node"].downstream, ["docs_contract"])
        self.assertEqual(by_id["docs_contract"]["node"].downstream, ["docs_embed"])

        with mock.patch.dict(os.environ, {"PIPELINE_TOKEN": "tok-docs-456"}):
            with mock.patch.object(
                mod.urllib.request,
                "urlopen",
                return_value=_FakeHTTPResponse(200, json.dumps({"changed": True, "rows": 42})),
            ):
                self.assertIs(mod.run_docs_bronze(run_id="docs__1"), True)

            def fake_422(req: Any, timeout: int = 180) -> _FakeHTTPResponse:
                raise urllib.error.HTTPError(
                    req.full_url, 422, "Unprocessable Entity", {}, io.BytesIO(b'{"failed":["min_role"]}')
                )

            with mock.patch.object(mod.urllib.request, "urlopen", side_effect=fake_422):
                with self.assertRaises(fake_fail_exc):
                    mod.run_docs_contract(run_id="docs__2")

    def test_03_compose_cp3_yaml_structure(self) -> None:
        compose_text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertNotIn("profiles:", compose_text, "docker-compose.yml must not use profiles yet")

        for svc in ("pipeline", "airflow-init", "airflow-webserver", "airflow-scheduler"):
            self.assertRegex(
                compose_text,
                rf"(?m)^  {re.escape(svc)}:\s*$",
                f"docker-compose.yml must define service {svc}",
            )

        self.assertIn("vin-day28-pipeline:latest", compose_text)
        self.assertIn("context: ./services/pipeline", compose_text)
        self.assertIn("apache/airflow:2.11.1-python3.11", compose_text)
        self.assertIn("127.0.0.1:28116:8000", compose_text)
        self.assertIn("127.0.0.1:28102:8080", compose_text)
        self.assertIn("./services/airflow/dags:/opt/airflow/dags:ro", compose_text)
        self.assertIn("airflow db migrate", compose_text)
        self.assertIn("airflow users create", compose_text)
        self.assertIn("airflow jobs check --job-type SchedulerJob --local", compose_text)
        self.assertIn("airflow.api.auth.backend.basic_auth", compose_text)

    def test_04_docker_compose_config_cp3(self) -> None:
        proc = subprocess.run(
            ["docker", "compose", "--env-file", ".env.example", "config", "--format", "json"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, f"docker compose config failed: {proc.stderr}")
        cfg = json.loads(proc.stdout)
        services = cfg.get("services", {})

        for svc_name in ("pipeline", "airflow-init", "airflow-webserver", "airflow-scheduler"):
            self.assertIn(svc_name, services)
            svc = services[svc_name]
            self.assertNotIn("profiles", svc, f"{svc_name} must not define profiles")
            mem = (
                svc.get("mem_limit")
                or svc.get("deploy", {}).get("resources", {}).get("limits", {}).get("memory")
            )
            self.assertIsNotNone(mem, f"{svc_name} must define mem_limit")
            for port in svc.get("ports", []):
                self.assertEqual(port.get("host_ip"), "127.0.0.1", f"{svc_name} ports must bind 127.0.0.1")

        # pipeline checks
        pipeline = services["pipeline"]
        self.assertEqual(pipeline.get("image"), "vin-day28-pipeline:latest")
        self.assertEqual(set(pipeline.get("networks", {}).keys()), {"core-net", "agents-net", "obs-net"})
        pipe_ports = {str(p.get("published")) for p in pipeline.get("ports", [])}
        self.assertEqual(pipe_ports, {"28116"})
        pipe_deps = pipeline.get("depends_on", {})
        for dep in ("postgres", "minio", "kafka", "litellm"):
            self.assertEqual(pipe_deps.get(dep, {}).get("condition"), "service_healthy")
        pipe_hc = " ".join(pipeline.get("healthcheck", {}).get("test", []))
        self.assertIn("http://127.0.0.1:8000/health", pipe_hc)

        # airflow-init checks
        af_init = services["airflow-init"]
        self.assertEqual(af_init.get("image"), "apache/airflow:2.11.1-python3.11")
        self.assertEqual(af_init.get("restart"), "no")
        self.assertFalse(af_init.get("ports"), "airflow-init must not publish host ports")
        self.assertEqual(set(af_init.get("networks", {}).keys()), {"core-net"})
        self.assertEqual(af_init.get("depends_on", {}).get("postgres", {}).get("condition"), "service_healthy")

        # airflow-webserver checks
        af_web = services["airflow-webserver"]
        self.assertEqual(af_web.get("image"), "apache/airflow:2.11.1-python3.11")
        self.assertEqual(set(af_web.get("networks", {}).keys()), {"core-net", "agents-net"})
        web_ports = {str(p.get("published")) for p in af_web.get("ports", [])}
        self.assertEqual(web_ports, {"28102"})
        web_deps = af_web.get("depends_on", {})
        self.assertEqual(web_deps.get("postgres", {}).get("condition"), "service_healthy")
        self.assertEqual(web_deps.get("airflow-init", {}).get("condition"), "service_completed_successfully")
        self.assertEqual(web_deps.get("pipeline", {}).get("condition"), "service_healthy")
        web_hc = " ".join(af_web.get("healthcheck", {}).get("test", []))
        self.assertIn("http://127.0.0.1:8080/health", web_hc)

        # airflow-scheduler checks
        af_sched = services["airflow-scheduler"]
        self.assertEqual(af_sched.get("image"), "apache/airflow:2.11.1-python3.11")
        self.assertEqual(set(af_sched.get("networks", {}).keys()), {"core-net", "agents-net"})
        self.assertFalse(af_sched.get("ports"), "airflow-scheduler must not publish host ports")
        sched_deps = af_sched.get("depends_on", {})
        self.assertEqual(sched_deps.get("postgres", {}).get("condition"), "service_healthy")
        self.assertEqual(sched_deps.get("airflow-init", {}).get("condition"), "service_completed_successfully")
        self.assertEqual(sched_deps.get("pipeline", {}).get("condition"), "service_healthy")
        sched_hc = " ".join(af_sched.get("healthcheck", {}).get("test", []))
        self.assertIn("airflow jobs check --job-type SchedulerJob --local", sched_hc)

    def test_05_wait_ready_cp3_services(self) -> None:
        self.assertIn("airflow-init", wait_ready_mod.ONE_SHOT_SERVICES)
        for svc in ("pipeline", "airflow-webserver", "airflow-scheduler"):
            self.assertIn(svc, wait_ready_mod.HEALTHCHECK_SERVICES)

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
            {"Service": "pipeline", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "airflow-init", "State": "exited", "Health": "", "ExitCode": 0},
            {"Service": "airflow-webserver", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "airflow-scheduler", "State": "running", "Health": "healthy", "ExitCode": 0},
        ]
        ready, pending, failed = wait_ready_mod.evaluate_compose_services(all_ready_stack)
        self.assertTrue(ready)
        self.assertEqual(pending, [])
        self.assertEqual(failed, [])

        failed_init = [
            {"Service": "airflow-init", "State": "exited", "Health": "", "ExitCode": 1},
        ]
        with self.assertRaises(RuntimeError) as ctx:
            wait_ready_mod.wait_until_ready(
                timeout=10,
                interval=1,
                qdrant_url=None,
                ps_fn=lambda: failed_init,
                logs_fn=lambda svc: f"db migrate failed in {svc}",
                sleep_fn=lambda _: None,
            )
        self.assertIn("airflow-init", str(ctx.exception))

    def test_06_makefile_cp3_default(self) -> None:
        text = (ROOT / "Makefile").read_text(encoding="utf-8")
        match = re.search(r"(?m)^CP\s*\?=\s*(\d+)\b", text)
        self.assertIsNotNone(match, "Makefile must define CP ?= <num>")
        self.assertGreaterEqual(int(match.group(1)), 3)  # type: ignore[union-attr]
        self.assertIn("--checkpoint $(CP)", text)

    def test_07_verify_checkpoint_cp3_helpers_and_parser(self) -> None:
        # CLI parser accepts checkpoint 3
        args_cp3 = verify_mod.build_parser().parse_args(["--checkpoint", "3"])
        self.assertEqual(args_cp3.checkpoint, 3)
        self.assertIsNone(args_cp3.evidence)
        self.assertEqual(verify_mod.DEFAULT_CP3_EVIDENCE_FILE, ROOT / "evidence" / "cp3-lakehouse.txt")

        # Basic auth header + redaction
        basic_hdr = verify_mod.build_basic_auth_header("admin", "super-secret-pw")
        self.assertTrue(basic_hdr["Authorization"].startswith("Basic "))
        redacted = verify_mod.redact_text(f"Header: {basic_hdr['Authorization']}", ["super-secret-pw"])
        self.assertEqual(redacted, "Header: Basic [REDACTED]")

        # Table row count extraction across shapes
        self.assertEqual(
            verify_mod.extract_table_row_count({"tables": {"bronze/cdc": {"version": 2, "rows": 2500}}}, "bronze/cdc"),
            2500,
        )
        self.assertEqual(
            verify_mod.extract_table_row_count({"tables": [{"name": "bronze/cdc", "row_count": 123}]}, "bronze/cdc"),
            123,
        )
        self.assertEqual(
            verify_mod.extract_table_row_count({"bronze/cdc": {"rows": 42}}, "bronze/cdc"),
            42,
        )

        # Fact credit_vnd extraction
        self.assertEqual(verify_mod.extract_fact_credit_vnd({"account_id": "C-1001", "credit_vnd": 300000000}), 300000000)
        self.assertEqual(verify_mod.extract_fact_credit_vnd({"fact": {"credit_vnd": "400000000"}}), 400000000)

        # Lineage extraction
        self.assertEqual(len(verify_mod.extract_lineage_events({"events": [{"eventType": "COMPLETE"}]})), 1)
        self.assertEqual(len(verify_mod.extract_lineage_events([{"eventType": "START"}])), 1)

        # MinIO ListObjectsV2 helper with mocked XML
        sample_xml = (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            "<Contents><Key>quarantine/20260418/bad.json</Key></Contents>"
            "</ListBucketResult>"
        )
        q_st, q_keys, _ = verify_mod.list_minio_objects(
            "http://127.0.0.1:28103",
            "lake",
            "quarantine/",
            "minio-secret",
            urlopen=lambda req, timeout=15.0: _FakeHTTPResponse(200, sample_xml),
        )
        self.assertEqual(q_st, 200)
        self.assertEqual(q_keys, ["quarantine/20260418/bad.json"])

        # Qdrant search helper (fallback from /points/search 404 to /points/query 200)
        def fake_qdrant_urlopen(req: Any, timeout: float = 30.0) -> _FakeHTTPResponse:
            if req.full_url.endswith("/points/search"):
                return _FakeHTTPResponse(404, "not found")
            return _FakeHTTPResponse(
                200,
                json.dumps(
                    {
                        "result": {
                            "points": [
                                {"id": 1, "score": 0.91, "payload": {"doc_id": "DOC-CREDIT-01", "category": "credit"}}
                            ]
                        }
                    }
                ),
            )

        s_st, s_hits, _ = verify_mod.qdrant_search_docs(
            "http://127.0.0.1:28107",
            "qdrant-key",
            [0.1] * 4,
            limit=3,
            urlopen=fake_qdrant_urlopen,
        )
        self.assertEqual(s_st, 200)
        self.assertEqual(len(s_hits), 1)
        self.assertEqual(s_hits[0]["payload"]["doc_id"], "DOC-CREDIT-01")

        # Idempotent bronze replay check with mocked HTTP calls
        bronze_calls = {"count": 0}

        def fake_idem_urlopen(req: Any, timeout: float = 60.0) -> _FakeHTTPResponse:
            if "/dagRuns" in req.full_url:
                return _FakeHTTPResponse(200, json.dumps({"dag_runs": []}))
            if req.full_url.endswith("/steps/bronze"):
                bronze_calls["count"] += 1
                changed = bronze_calls["count"] == 1
                return _FakeHTTPResponse(200, json.dumps({"changed": changed, "rows": 0}))
            if req.full_url.endswith("/tables"):
                return _FakeHTTPResponse(200, json.dumps({"tables": {"bronze/cdc": {"version": 1, "rows": 2500}}}))
            return _FakeHTTPResponse(404, "unexpected")

        res_idem = verify_mod.check_cp3_idempotent_bronze_replay(
            {"PIPELINE_TOKEN": "tok", "AIRFLOW_DB_PASSWORD": "pw"},
            urlopen=fake_idem_urlopen,
        )
        self.assertTrue(res_idem.passed, "\n".join(res_idem.details))


if __name__ == "__main__":
    unittest.main()

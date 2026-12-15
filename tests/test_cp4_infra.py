"""Offline infrastructure & unit tests for Checkpoint 4 (MCP servers, LiteLLM /mcp & A2A research-agent)."""

from __future__ import annotations

import ast
import asyncio
import base64
import importlib.util
import json
import os
import re
import subprocess
import sys
import types
import unittest
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = ROOT / "scripts"
RESEARCH_DIR = ROOT / "services" / "research-agent"


def _load_script_module(name: str, filename: str) -> ModuleType:
    path = SCRIPTS_DIR / filename
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


wait_ready_mod = _load_script_module("cp4_wait_ready_mod", "wait-ready.py")
verify_mod = _load_script_module("cp4_verify_mod", "verify-checkpoint.py")


class _FakeHTTPResponse:
    def __init__(self, status: int, body: str, headers: dict[str, str] | None = None) -> None:
        self.status = status
        self._body = body.encode("utf-8")
        self.headers = headers or {}

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> "_FakeHTTPResponse":
        return self

    def __exit__(self, *args: object) -> None:
        return None


def _load_research_agent_offline() -> tuple[ModuleType, dict[str, Any]]:
    """Load services/research-agent/app.py offline with lightweight FastAPI/httpx/prometheus stubs."""
    counter_values: dict[str, int] = {}

    class FakeCounterChild:
        def __init__(self, label_key: str) -> None:
            self._key = label_key
            counter_values.setdefault(label_key, 0)

        def inc(self, amount: int = 1) -> None:
            counter_values[self._key] = counter_values.get(self._key, 0) + amount

    class FakeCounter:
        def __init__(self, name: str, doc: str, labelnames: list[str]) -> None:
            self.name = name
            self.labelnames = labelnames

        def labels(self, **kwargs: str) -> FakeCounterChild:
            key = ",".join(f"{k}={v}" for k, v in sorted(kwargs.items()))
            return FakeCounterChild(key)

    class FakeResponse:
        def __init__(self, content: Any = b"", media_type: str = "text/plain", status_code: int = 200) -> None:
            self.content = content
            self.media_type = media_type
            self.status_code = status_code

    class FakeJSONResponse(FakeResponse):
        def __init__(self, content: Any, status_code: int = 200) -> None:
            super().__init__(content=content, media_type="application/json", status_code=status_code)

    class FakeFastAPI:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.routes: dict[tuple[str, str], Any] = {}

        def get(self, path: str) -> Any:
            def _dec(fn: Any) -> Any:
                self.routes[("GET", path)] = fn
                return fn

            return _dec

        def post(self, path: str) -> Any:
            def _dec(fn: Any) -> Any:
                self.routes[("POST", path)] = fn
                return fn

            return _dec

    fastapi_mod = types.ModuleType("fastapi")
    fastapi_mod.FastAPI = FakeFastAPI  # type: ignore[attr-defined]
    fastapi_mod.Request = object  # type: ignore[attr-defined]
    fastapi_mod.Response = FakeResponse  # type: ignore[attr-defined]

    fastapi_resp_mod = types.ModuleType("fastapi.responses")
    fastapi_resp_mod.JSONResponse = FakeJSONResponse  # type: ignore[attr-defined]

    prom_mod = types.ModuleType("prometheus_client")
    prom_mod.CONTENT_TYPE_LATEST = "text/plain; version=0.0.4; charset=utf-8"  # type: ignore[attr-defined]
    prom_mod.Counter = FakeCounter  # type: ignore[attr-defined]
    prom_mod.generate_latest = lambda: b"day28_a2a_tasks_total{outcome=\"completed\"} 1.0\n"  # type: ignore[attr-defined]

    httpx_mod = types.ModuleType("httpx")

    class FakeTimeout:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

    httpx_mod.Timeout = FakeTimeout  # type: ignore[attr-defined]
    httpx_mod.AsyncClient = object  # type: ignore[attr-defined]

    fake_modules: dict[str, Any] = {
        "fastapi": fastapi_mod,
        "fastapi.responses": fastapi_resp_mod,
        "prometheus_client": prom_mod,
        "httpx": httpx_mod,
    }

    # If services/shared/auth.py is not yet created by parallel worker, inject contract-compatible stub.
    shared_auth_path = ROOT / "services" / "shared" / "auth.py"
    if not shared_auth_path.is_file():
        shared_pkg = types.ModuleType("shared")
        shared_auth_mod = types.ModuleType("shared.auth")
        shared_auth_mod.issue_token = (  # type: ignore[attr-defined]
            lambda sub, role, secret, ttl_seconds=120: verify_mod.mint_jwt(sub, role, secret, ttl_seconds)
        )

        def _resolve_env(key_name: str, env_file_path: str, fallback_env: str = "") -> str:
            vals = verify_mod.parse_env_file(Path(env_file_path))
            if vals.get(key_name):
                return vals[key_name]
            if fallback_env and os.environ.get(fallback_env):
                return os.environ[fallback_env]
            return os.environ.get(key_name, "")

        shared_auth_mod.resolve_env_from_file = _resolve_env  # type: ignore[attr-defined]
        fake_modules["shared"] = shared_pkg
        fake_modules["shared.auth"] = shared_auth_mod

    with mock.patch.dict(sys.modules, fake_modules):
        spec = importlib.util.spec_from_file_location("cp4_research_agent_app", RESEARCH_DIR / "app.py")
        if spec is None or spec.loader is None:
            raise RuntimeError("Unable to load research-agent/app.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module, counter_values


class TestCheckpoint4Infra(unittest.TestCase):
    def test_01_research_agent_files_and_syntax(self) -> None:
        dockerfile = RESEARCH_DIR / "Dockerfile"
        reqs = RESEARCH_DIR / "requirements.txt"
        app_py = RESEARCH_DIR / "app.py"

        for path in (dockerfile, reqs, app_py):
            self.assertTrue(path.is_file(), f"Missing {path}")

        req_text = reqs.read_text(encoding="utf-8").lower()
        for pkg in ("fastapi", "uvicorn[standard]", "httpx", "prometheus-client", "a2a-sdk"):
            self.assertIn(pkg, req_text, f"research-agent requirements.txt missing {pkg}")

        df_text = dockerfile.read_text(encoding="utf-8")
        self.assertIn("FROM python:3.12-slim", df_text)
        self.assertIn("COPY research-agent/requirements.txt", df_text)
        self.assertIn("COPY shared ./shared", df_text)
        self.assertIn("COPY research-agent/app.py", df_text)
        self.assertIn("EXPOSE 8000", df_text)
        self.assertIn("uvicorn", df_text)

        # Syntax check via AST.
        ast.parse(app_py.read_text(encoding="utf-8"))

    def test_02_research_agent_unit_logic(self) -> None:
        mod, counters = _load_research_agent_offline()

        # Agent Card structure.
        card = mod.build_agent_card()
        self.assertEqual(card["name"], "vin-day28-research-agent")
        self.assertEqual(card["url"], "http://research-agent:8000")
        self.assertEqual(card["version"], "1.0.0")
        self.assertEqual(card["capabilities"], {"streaming": False, "pushNotifications": False})
        self.assertEqual(card["defaultInputModes"], ["text"])
        self.assertEqual(card["defaultOutputModes"], ["text"])
        self.assertEqual(card["skills"][0]["id"], "policy-research")

        # Constant-time bearer check.
        self.assertTrue(mod.verify_a2a_bearer("Bearer secret-a2a-123", "secret-a2a-123"))
        self.assertTrue(mod.verify_a2a_bearer("bearer secret-a2a-123", "secret-a2a-123"))
        self.assertFalse(mod.verify_a2a_bearer("Bearer wrong", "secret-a2a-123"))
        self.assertFalse(mod.verify_a2a_bearer(None, "secret-a2a-123"))
        self.assertFalse(mod.verify_a2a_bearer("Basic abc", "secret-a2a-123"))
        self.assertFalse(mod.verify_a2a_bearer("Bearer secret-a2a-123", ""))

        # Question extraction across A2A shapes.
        self.assertEqual(
            mod.extract_question({"message": {"parts": [{"kind": "text", "text": "Hạn mức SME?"}]}}),
            "Hạn mức SME?",
        )
        self.assertEqual(
            mod.extract_question({"message": {"parts": [{"type": "text", "text": "Hạn mức Mid?"}]}}),
            "Hạn mức Mid?",
        )
        self.assertEqual(mod.extract_question({"question": "Câu hỏi trực tiếp"}), "Câu hỏi trực tiếp")

        # SSE and JSON MCP parsing.
        sse_body = (
            "event: message\n"
            'data: {"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\\"documents\\":[{\\"doc_id\\":\\"DOC-CREDIT-01\\",\\"content\\":\\"400 trieu\\"}]}"}]}}\n\n'
        )
        parsed_sse = mod.parse_mcp_response(sse_body, "text/event-stream")
        docs = mod.extract_mcp_tool_documents(parsed_sse)
        self.assertEqual(len(docs), 1)
        self.assertEqual(docs[0]["doc_id"], "DOC-CREDIT-01")

        # Prompt framing includes untrusted data tag & citation rule.
        msgs = mod.build_synthesis_messages("Trần SME?", docs)
        self.assertIn("<untrusted_documents>", msgs[1]["content"])
        self.assertIn("[DOC-CREDIT-01]", msgs[1]["content"])
        self.assertIn("TUYỆT ĐỐI KHÔNG", msgs[0]["content"])

        # End-to-end execute_research_task with mocked AsyncClient (success + failure).
        class FakeAsyncResp:
            def __init__(self, status_code: int, text: str, headers: dict[str, str] | None = None) -> None:
                self.status_code = status_code
                self.text = text
                self.headers = headers or {"content-type": "application/json"}

            def json(self) -> Any:
                return json.loads(self.text)

        class FakeAsyncClient:
            def __init__(self, fail_llm: bool = False) -> None:
                self.fail_llm = fail_llm
                self.calls: list[tuple[str, dict[str, str], dict[str, Any]]] = []

            async def post(self, url: str, headers: dict[str, str], json: dict[str, Any]) -> FakeAsyncResp:
                self.calls.append((url, headers, json))
                if url.endswith("/mcp"):
                    return FakeAsyncResp(200, sse_body, {"content-type": "text/event-stream"})
                if self.fail_llm:
                    return FakeAsyncResp(503, "upstream down")
                return FakeAsyncResp(
                    200,
                    json_dumps(
                        {
                            "choices": [
                                {
                                    "message": {
                                        "content": "Trần SME là 400 triệu, Mid là 2 tỷ, Enterprise là 10 tỷ [DOC-CREDIT-01]."
                                    }
                                }
                            ]
                        }
                    ),
                )

        json_dumps = json.dumps

        with mock.patch.dict(
            os.environ,
            {
                "A2A_TOKEN": "tok-a2a-unit",
                "JWT_SECRET": "jwt-secret-unit-test-1234567890",
                "LITELLM_API_KEY": "sk-unit-research-key",
                "LITELLM_KEYS_FILE": "/nonexistent/litellm-keys.env",
            },
        ):
            ok_client = FakeAsyncClient(fail_llm=False)
            res_ok = asyncio.run(
                mod.execute_research_task(
                    "req-1",
                    {"id": "task-1", "message": {"parts": [{"kind": "text", "text": "Trần hạn mức?"}]}},
                    http_client=ok_client,
                )
            )
            self.assertEqual(res_ok["jsonrpc"], "2.0")
            self.assertEqual(res_ok["id"], "req-1")
            self.assertEqual(res_ok["result"]["id"], "task-1")
            self.assertEqual(res_ok["result"]["status"]["state"], "completed")
            self.assertEqual(res_ok["result"]["artifacts"][0]["name"], "answer")
            self.assertIn("[DOC-CREDIT-01]", res_ok["result"]["artifacts"][0]["parts"][0]["text"])
            self.assertEqual(res_ok["result"]["artifacts"][1]["parts"][0]["data"]["sources"], ["DOC-CREDIT-01"])
            self.assertEqual(counters.get("outcome=completed"), 1)

            # Verify minted research JWT has role="research" and short TTL.
            mcp_auth = ok_client.calls[0][1]["Authorization"]
            self.assertTrue(mcp_auth.startswith("Bearer "))
            jwt_payload_b64 = mcp_auth.split(" ", 1)[1].split(".")[1]
            padded = jwt_payload_b64 + "=" * (-len(jwt_payload_b64) % 4)
            claims = json.loads(base64.urlsafe_b64decode(padded).decode("utf-8"))
            self.assertEqual(claims["role"], "research")
            self.assertEqual(claims["iss"], "vin-day28")
            self.assertLessEqual(claims["exp"] - claims["iat"], 120)

            # Failure path returns valid failed task without hanging.
            fail_client = FakeAsyncClient(fail_llm=True)
            res_fail = asyncio.run(
                mod.execute_research_task(
                    "req-2",
                    {"message": {"parts": [{"kind": "text", "text": "Trần hạn mức?"}]}},
                    http_client=fail_client,
                )
            )
            self.assertEqual(res_fail["result"]["status"]["state"], "failed")
            self.assertEqual(counters.get("outcome=failed"), 1)

            # Unauthenticated POST / returns HTTP 401.
            class FakeReq:
                def __init__(self, headers: dict[str, str], body: dict[str, Any]) -> None:
                    self.headers = headers
                    self._body = body

                async def json(self) -> dict[str, Any]:
                    return self._body

            resp_401 = asyncio.run(mod.a2a_rpc(FakeReq({}, {"jsonrpc": "2.0", "id": 1, "method": "message/send"})))
            self.assertEqual(resp_401.status_code, 401)

    def test_03_litellm_config_mcp_servers(self) -> None:
        cfg_text = (ROOT / "infra" / "litellm" / "config.yaml").read_text(encoding="utf-8")
        self.assertIn("model_name: llm", cfg_text)
        self.assertIn("model_name: embed", cfg_text)
        self.assertIn("litellm_settings:", cfg_text)
        self.assertIn("general_settings:", cfg_text)
        self.assertRegex(cfg_text, r"(?m)^mcp_servers:\s*$")

        for alias, host in (
            ("mcp_data", "mcp-data"),
            ("mcp_knowledge", "mcp-knowledge"),
            ("mcp_actions", "mcp-actions"),
        ):
            self.assertRegex(cfg_text, rf"(?m)^  {alias}:\s*$")
            self.assertIn(f"url: http://{host}:8000/mcp", cfg_text)
            self.assertIn(f"alias: {alias}", cfg_text)

        self.assertEqual(cfg_text.count("transport: http"), 3)
        self.assertEqual(cfg_text.count("auth_type: authorization"), 3)
        self.assertEqual(cfg_text.count("allow_all_keys: true"), 3)

    def test_04_compose_cp4_yaml_structure(self) -> None:
        compose_text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertNotIn("profiles:", compose_text, "docker-compose.yml must not define profiles")

        for svc, port in (
            ("mcp-data", "28112"),
            ("mcp-knowledge", "28113"),
            ("mcp-actions", "28114"),
            ("research-agent", "28111"),
        ):
            self.assertRegex(compose_text, rf"(?m)^  {re.escape(svc)}:\s*$")
            self.assertIn(f"vin-day28-{svc}:latest", compose_text)
            self.assertIn(f"dockerfile: {svc}/Dockerfile", compose_text)
            self.assertIn(f"127.0.0.1:{port}:8000", compose_text)

        self.assertGreaterEqual(compose_text.count("context: ./services"), 4)
        self.assertGreaterEqual(compose_text.count("mem_limit: 384m"), 4)

    def test_05_docker_compose_config_cp4(self) -> None:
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

        expected_specs = {
            "mcp-data": ("28112", {"core-net", "agents-net", "obs-net"}, {"postgres", "pipeline"}),
            "mcp-knowledge": ("28113", {"core-net", "agents-net", "obs-net"}, {"litellm"}),
            "mcp-actions": ("28114", {"core-net", "agents-net", "obs-net"}, {"postgres"}),
            "research-agent": ("28111", {"agents-net", "obs-net"}, {"mcp-knowledge", "litellm"}),
        }
        for svc_name, (pub_port, expected_nets, expected_deps) in expected_specs.items():
            self.assertIn(svc_name, services)
            svc = services[svc_name]
            self.assertNotIn("profiles", svc)
            self.assertEqual(svc.get("image"), f"vin-day28-{svc_name}:latest")
            mem = (
                svc.get("mem_limit")
                or svc.get("deploy", {}).get("resources", {}).get("limits", {}).get("memory")
            )
            self.assertIsNotNone(mem, f"{svc_name} must define mem_limit")
            self.assertEqual(set(svc.get("networks", {}).keys()), expected_nets)
            ports = svc.get("ports", [])
            self.assertEqual(len(ports), 1)
            self.assertEqual(ports[0].get("host_ip"), "127.0.0.1")
            self.assertEqual(str(ports[0].get("published")), pub_port)
            self.assertEqual(str(ports[0].get("target")), "8000")
            deps = svc.get("depends_on", {})
            for dep in expected_deps:
                self.assertEqual(deps.get(dep, {}).get("condition"), "service_healthy")
            hc_cmd = " ".join(svc.get("healthcheck", {}).get("test", []))
            self.assertIn("http://127.0.0.1:8000/health", hc_cmd)

    def test_06_wait_ready_cp4_services_and_makefile(self) -> None:
        for svc in ("mcp-data", "mcp-knowledge", "mcp-actions", "research-agent"):
            self.assertIn(svc, wait_ready_mod.HEALTHCHECK_SERVICES)

        all_ready_cp4 = [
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
            {"Service": "mcp-data", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "mcp-knowledge", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "mcp-actions", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "research-agent", "State": "running", "Health": "healthy", "ExitCode": 0},
        ]
        ready, pending, failed = wait_ready_mod.evaluate_compose_services(all_ready_cp4)
        self.assertTrue(ready)
        self.assertEqual(pending, [])
        self.assertEqual(failed, [])

        starting_cp4 = [
            {"Service": "mcp-data", "State": "running", "Health": "healthy", "ExitCode": 0},
            {"Service": "research-agent", "State": "running", "Health": "starting", "ExitCode": 0},
        ]
        ready2, pending2, failed2 = wait_ready_mod.evaluate_compose_services(starting_cp4)
        self.assertFalse(ready2)
        self.assertEqual(failed2, [])
        self.assertIn("research-agent:running/starting", pending2)

        makefile_text = (ROOT / "Makefile").read_text(encoding="utf-8")
        match = re.search(r"(?m)^CP\s*\?=\s*(\d+)\b", makefile_text)
        self.assertIsNotNone(match)
        self.assertGreaterEqual(int(match.group(1)), 4)  # type: ignore[union-attr]
        self.assertIn("--checkpoint $(CP)", makefile_text)

    def test_07_verify_checkpoint_cp4_helpers_and_checks(self) -> None:
        # CLI parser accepts checkpoint 4.
        args_cp4 = verify_mod.build_parser().parse_args(["--checkpoint", "4"])
        self.assertEqual(args_cp4.checkpoint, 4)
        self.assertIsNone(args_cp4.evidence)
        self.assertEqual(verify_mod.DEFAULT_CP4_EVIDENCE_FILE, ROOT / "evidence" / "cp4-mcp-a2a.txt")

        # JWT minting + redaction.
        tok = verify_mod.mint_jwt("u1", "analyst", "test-secret-1234567890", ttl_seconds=60, now_ts=1700000000)
        parts = tok.split(".")
        self.assertEqual(len(parts), 3)
        payload = json.loads(base64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4)).decode("utf-8"))
        self.assertEqual(payload["iss"], "vin-day28")
        self.assertEqual(payload["sub"], "u1")
        self.assertEqual(payload["role"], "analyst")
        self.assertEqual(payload["exp"] - payload["iat"], 60)
        self.assertEqual(verify_mod.redact_text(f"token={tok}", []), "token=[REDACTED]")

        # SSE and JSON parsing.
        sse_sample = 'event: message\ndata: {"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"mcp_data-read_crm"}]}}\n\n'
        parsed = verify_mod.parse_mcp_sse_or_json(sse_sample)
        self.assertEqual(parsed["result"]["tools"][0]["name"], "mcp_data-read_crm")
        self.assertEqual(verify_mod.match_mcp_tool_name(["mcp_data-read_crm"], "read_crm"), "mcp_data-read_crm")
        self.assertEqual(verify_mod.match_mcp_tool_name(["read_crm"], "read_crm"), "read_crm")
        self.assertIsNone(verify_mod.match_mcp_tool_name(["other_tool"], "read_crm"))

        # Denial detection avoids false positives on generic 500 errors.
        self.assertTrue(verify_mod.is_mcp_denied(403, {}))
        self.assertTrue(
            verify_mod.is_mcp_denied(
                200,
                {"jsonrpc": "2.0", "id": 1, "result": {"isError": True, "content": [{"type": "text", "text": "FORBIDDEN: viewer cannot call read_erp"}]}},
            )
        )
        self.assertFalse(verify_mod.is_mcp_denied(500, {"error": {"code": -32000, "message": "connection refused"}}))

        env_vals = {
            "JWT_SECRET": "unit-jwt-secret-1234567890",
            "PG_ADMIN_PASSWORD": "unit-pg-password",
            "A2A_TOKEN": "unit-a2a-token-1234567890",
        }
        keys_vals = {"LITELLM_KEY_AGENT_API": "sk-unit-agent-api-key"}

        # Check 1 mocked.
        def fake_tools_list(req: Any, timeout: float = 30.0) -> _FakeHTTPResponse:
            tools = [{"name": f"mcp_srv-{t}"} for t in verify_mod.CP4_EXPECTED_TOOLS]
            return _FakeHTTPResponse(
                200,
                f"event: message\ndata: {json.dumps({'jsonrpc': '2.0', 'id': 1, 'result': {'tools': tools}})}\n\n",
            )

        res1 = verify_mod.check_cp4_litellm_mcp_tools_list(env_vals, keys_vals, urlopen=fake_tools_list)
        self.assertTrue(res1.passed, "\n".join(res1.details))

        # Check 2 mocked (direct + LiteLLM /mcp).
        def fake_rbac_urlopen(req: Any, timeout: float = 30.0) -> _FakeHTTPResponse:
            body = json.loads(req.data.decode("utf-8"))
            method = body.get("method")
            params = body.get("params") or {}
            if method == "tools/list":
                return _FakeHTTPResponse(
                    200,
                    json.dumps({"jsonrpc": "2.0", "id": 1, "result": {"tools": [{"name": "mcp_data-read_erp"}]}}),
                )
            tool_name = params.get("name", "")
            hdr_auth = req.get_header("X-mcp-mcp_data-authorization") or req.get_header("Authorization") or ""
            jwt_str = hdr_auth.split(" ", 1)[1] if " " in hdr_auth else ""
            role = json.loads(
                base64.urlsafe_b64decode(jwt_str.split(".")[1] + "==").decode("utf-8")
            )["role"]
            if tool_name.endswith("read_erp") and role == "viewer":
                return _FakeHTTPResponse(
                    200,
                    json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {"isError": True, "content": [{"type": "text", "text": "FORBIDDEN"}]},
                        }
                    ),
                )
            return _FakeHTTPResponse(
                200,
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": {
                            "isError": False,
                            "content": [{"type": "text", "text": json.dumps({"account_id": "C-1001", "rows": []})}],
                        },
                    }
                ),
            )

        res2 = verify_mod.check_cp4_two_layer_rbac(env_vals, keys_vals, urlopen=fake_rbac_urlopen)
        self.assertTrue(res2.passed, "\n".join(res2.details))

        # Check 3 mocked (Qdrant RBAC via mcp-knowledge).
        def fake_knowledge_urlopen(req: Any, timeout: float = 30.0) -> _FakeHTTPResponse:
            body = json.loads(req.data.decode("utf-8"))
            params = body.get("params") or {}
            tool_name = params.get("name")
            jwt_str = (req.get_header("Authorization") or "").split(" ", 1)[1]
            role = json.loads(base64.urlsafe_b64decode(jwt_str.split(".")[1] + "==").decode("utf-8"))["role"]
            if tool_name == "search_documents":
                if role == "viewer":
                    docs = [{"doc_id": "DOC-CREDIT-01", "min_role": "viewer", "title": "Public"}]
                else:
                    docs = [{"doc_id": "DOC-CREDIT-06", "min_role": "analyst", "title": "Analyst"}]
                return _FakeHTTPResponse(
                    200,
                    json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {"isError": False, "content": [{"type": "text", "text": json.dumps({"documents": docs})}]},
                        }
                    ),
                )
            if tool_name == "get_document":
                if role == "viewer":
                    return _FakeHTTPResponse(
                        200,
                        json.dumps(
                            {
                                "jsonrpc": "2.0",
                                "id": 1,
                                "result": {"isError": True, "content": [{"type": "text", "text": "FORBIDDEN: min_role=analyst"}]},
                            }
                        ),
                    )
                doc_id = params.get("arguments", {}).get("doc_id", "DOC-CREDIT-06")
                return _FakeHTTPResponse(
                    200,
                    json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {"isError": False, "content": [{"type": "text", "text": json.dumps({"doc_id": doc_id})}]},
                        }
                    ),
                )
            return _FakeHTTPResponse(404, "not found")

        res3 = verify_mod.check_cp4_qdrant_rbac_knowledge(env_vals, urlopen=fake_knowledge_urlopen)
        self.assertTrue(res3.passed, "\n".join(res3.details))

        # Check 4 mocked (idempotent create_credit_request + cleanup).
        seen_keys: set[str] = set()
        sql_log: list[str] = []

        def fake_actions_urlopen(req: Any, timeout: float = 30.0) -> _FakeHTTPResponse:
            body = json.loads(req.data.decode("utf-8"))
            args = body["params"]["arguments"]
            jwt_str = (req.get_header("Authorization") or "").split(" ", 1)[1]
            role = json.loads(base64.urlsafe_b64decode(jwt_str.split(".")[1] + "==").decode("utf-8"))["role"]
            if role == "viewer":
                return _FakeHTTPResponse(403, '{"error":"FORBIDDEN"}')
            key = args["idempotency_key"]
            is_new = key not in seen_keys
            seen_keys.add(key)
            resp_payload = {
                "request_id": "R-999001",
                "status": "submitted",
                "created": is_new,
                "idempotent_replay": not is_new,
            }
            return _FakeHTTPResponse(
                200,
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": {"isError": False, "content": [{"type": "text", "text": json.dumps(resp_payload)}]},
                    }
                ),
            )

        def fake_psql(user: str, password: str, db: str, sql: str, **kwargs: Any) -> subprocess.CompletedProcess[str]:
            sql_log.append(sql)
            out = "1\n" if sql.startswith("SELECT COUNT") else ""
            return subprocess.CompletedProcess(args=["psql"], returncode=0, stdout=out, stderr="")

        res4 = verify_mod.check_cp4_idempotent_credit_request(
            env_vals,
            urlopen=fake_actions_urlopen,
            psql_exec_fn=fake_psql,
        )
        self.assertTrue(res4.passed, "\n".join(res4.details))
        self.assertTrue(any(s.startswith("DELETE FROM erp.credit_requests") for s in sql_log))

        # Check 5 mocked (A2A research-agent).
        def fake_a2a_urlopen(req: Any, timeout: float = 60.0) -> _FakeHTTPResponse:
            if req.full_url.endswith("/.well-known/agent-card.json"):
                return _FakeHTTPResponse(
                    200,
                    json.dumps({"name": "vin-day28-research-agent", "skills": [{"id": "policy-research"}]}),
                )
            if req.full_url.endswith("/metrics"):
                return _FakeHTTPResponse(200, 'day28_a2a_tasks_total{outcome="completed"} 1.0\n')
            auth = req.get_header("Authorization")
            if auth != f"Bearer {env_vals['A2A_TOKEN']}":
                return _FakeHTTPResponse(401, '{"error":"unauthorized"}')
            return _FakeHTTPResponse(
                200,
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": "cp4-a2a-1",
                        "result": {
                            "id": "task-cp4",
                            "status": {"state": "completed"},
                            "artifacts": [
                                {
                                    "name": "answer",
                                    "parts": [
                                        {
                                            "kind": "text",
                                            "text": "Trần hạn mức: SME 400 triệu, Mid 2 tỷ, Enterprise 10 tỷ [DOC-CREDIT-01].",
                                        }
                                    ],
                                },
                                {
                                    "name": "sources",
                                    "parts": [{"kind": "data", "data": {"sources": ["DOC-CREDIT-01"]}}],
                                },
                            ],
                        },
                    }
                ),
            )

        res5 = verify_mod.check_cp4_research_agent_a2a(env_vals, urlopen=fake_a2a_urlopen)
        self.assertTrue(res5.passed, "\n".join(res5.details))


if __name__ == "__main__":
    unittest.main()

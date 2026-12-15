"""Offline infrastructure & unit tests for Checkpoint 5 (agent-api, sandbox-runner compose & verifier)."""

from __future__ import annotations

import ast
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
import types
import unittest
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = ROOT / "scripts"
SERVICES_DIR = ROOT / "services"
AGENT_API_DIR = SERVICES_DIR / "agent-api"
AGENT_APP_DIR = AGENT_API_DIR / "app"


def _load_script_module(name: str, filename: str) -> ModuleType:
    path = SCRIPTS_DIR / filename
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


wait_ready_mod = _load_script_module("cp5_wait_ready_mod", "wait-ready.py")
verify_mod = _load_script_module("cp5_verify_mod", "verify-checkpoint.py")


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


def _load_agent_api_modules_offline() -> tuple[dict[str, ModuleType], dict[str, int]]:
    """Import agent-api app modules offline with lightweight stubs for optional container packages."""
    counter_values: dict[str, int] = {}

    class FakeCounterChild:
        def __init__(self, key: str) -> None:
            self._key = key
            counter_values.setdefault(key, 0)

        def inc(self, amount: int = 1) -> None:
            counter_values[self._key] = counter_values.get(self._key, 0) + amount

    class FakeCounter:
        def __init__(self, name: str, doc: str, labelnames: list[str] | None = None) -> None:
            self.name = name
            self.labelnames = labelnames or []

        def labels(self, **kwargs: str) -> FakeCounterChild:
            key = f"{self.name}:" + ",".join(f"{k}={v}" for k, v in sorted(kwargs.items()))
            return FakeCounterChild(key)

    class FakeHistogram:
        def __init__(self, name: str, doc: str, buckets: Any = None) -> None:
            self.name = name
            self.observations: list[float] = []

        def observe(self, val: float) -> None:
            self.observations.append(val)

    prom_mod = types.ModuleType("prometheus_client")
    prom_mod.CONTENT_TYPE_LATEST = "text/plain; version=0.0.4; charset=utf-8"  # type: ignore[attr-defined]
    prom_mod.Counter = FakeCounter  # type: ignore[attr-defined]
    prom_mod.Histogram = FakeHistogram  # type: ignore[attr-defined]
    prom_mod.generate_latest = lambda: (  # type: ignore[attr-defined]
        b'day28_agent_chats_total{outcome="done"} 1.0\n'
        b"day28_agent_chat_seconds_count 1.0\n"
        b'day28_agent_tool_denied_total{role="viewer",tool="read_erp"} 1.0\n'
    )

    httpx_mod = types.ModuleType("httpx")

    class FakeTimeout:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

    httpx_mod.Timeout = FakeTimeout  # type: ignore[attr-defined]
    httpx_mod.Client = object  # type: ignore[attr-defined]
    httpx_mod.Response = object  # type: ignore[attr-defined]

    class FakeHTTPException(Exception):
        def __init__(self, status_code: int, detail: str = "") -> None:
            super().__init__(detail)
            self.status_code = status_code
            self.detail = detail

    class FakeResponse:
        def __init__(self, content: Any = b"", media_type: str = "text/plain", status_code: int = 200) -> None:
            self.content = content
            self.media_type = media_type
            self.status_code = status_code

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
    fastapi_mod.Depends = lambda fn: fn  # type: ignore[attr-defined]
    fastapi_mod.FastAPI = FakeFastAPI  # type: ignore[attr-defined]
    fastapi_mod.HTTPException = FakeHTTPException  # type: ignore[attr-defined]
    fastapi_mod.Request = object  # type: ignore[attr-defined]
    fastapi_mod.Response = FakeResponse  # type: ignore[attr-defined]

    class FakeBaseModel:
        def __init__(self, **kwargs: Any) -> None:
            for k, v in kwargs.items():
                setattr(self, k, v)

    pydantic_mod = types.ModuleType("pydantic")
    pydantic_mod.BaseModel = FakeBaseModel  # type: ignore[attr-defined]
    pydantic_mod.Field = lambda default=None, **kwargs: default  # type: ignore[attr-defined]

    fake_modules: dict[str, Any] = {
        "prometheus_client": prom_mod,
        "httpx": httpx_mod,
        "fastapi": fastapi_mod,
        "pydantic": pydantic_mod,
    }

    loaded: dict[str, ModuleType] = {}
    saved_sys_path = list(sys.path)
    try:
        for cand in (str(AGENT_API_DIR), str(SERVICES_DIR)):
            if cand not in sys.path:
                sys.path.insert(0, cand)

        # Create clean `app` package namespace isolated per test call.
        app_pkg = types.ModuleType("app")
        app_pkg.__path__ = [str(AGENT_APP_DIR)]  # type: ignore[attr-defined]
        fake_modules["app"] = app_pkg

        with mock.patch.dict(sys.modules, fake_modules):
            for mod_short in ("config", "prompts", "tools_client", "agent", "main"):
                full_name = f"app.{mod_short}"
                spec = importlib.util.spec_from_file_location(full_name, AGENT_APP_DIR / f"{mod_short}.py")
                if spec is None or spec.loader is None:
                    raise RuntimeError(f"Unable to load {full_name}")
                mod = importlib.util.module_from_spec(spec)
                sys.modules[full_name] = mod
                spec.loader.exec_module(mod)
                loaded[mod_short] = mod
    finally:
        sys.path[:] = saved_sys_path
        for mod_short in ("config", "prompts", "tools_client", "agent", "main"):
            sys.modules.pop(f"app.{mod_short}", None)
        sys.modules.pop("app", None)

    return loaded, counter_values


class TestCheckpoint5Infra(unittest.TestCase):
    def test_01_agent_api_files_dockerfile_and_syntax(self) -> None:
        required_files = [
            AGENT_API_DIR / "Dockerfile",
            AGENT_API_DIR / "requirements.txt",
            AGENT_APP_DIR / "__init__.py",
            AGENT_APP_DIR / "config.py",
            AGENT_APP_DIR / "prompts.py",
            AGENT_APP_DIR / "tools_client.py",
            AGENT_APP_DIR / "agent.py",
            AGENT_APP_DIR / "main.py",
        ]
        for path in required_files:
            self.assertTrue(path.is_file(), f"Missing required file: {path}")

        df_text = (AGENT_API_DIR / "Dockerfile").read_text(encoding="utf-8")
        self.assertIn("FROM python:3.12-slim", df_text)
        self.assertIn("COPY agent-api/requirements.txt ./requirements.txt", df_text)
        self.assertIn("COPY shared ./shared", df_text)
        self.assertIn("COPY agent-api/app ./app", df_text)
        self.assertIn("EXPOSE 8000", df_text)
        self.assertIn('CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]', df_text)

        req_text = (AGENT_API_DIR / "requirements.txt").read_text(encoding="utf-8").lower()
        for pkg in (
            "fastapi",
            "uvicorn[standard]",
            "httpx",
            "prometheus-client",
            "langchain",
            "langchain-openai",
            "langgraph",
            "langgraph-checkpoint-postgres",
            "psycopg",
            "psycopg-pool",
        ):
            self.assertIn(pkg, req_text, f"agent-api requirements.txt missing {pkg}")

        for py_file in AGENT_APP_DIR.glob("*.py"):
            ast.parse(py_file.read_text(encoding="utf-8"))

    def test_02_prompts_safety_and_grounding_rules(self) -> None:
        mods, _ = _load_agent_api_modules_offline()
        prompt = mods["prompts"].SYSTEM_PROMPT_VI

        self.assertIn("tiếng Việt", prompt)
        self.assertIn("gold_version", prompt)
        self.assertIn("create_credit_request", prompt)
        self.assertIn("idempotent", prompt.lower())
        self.assertIn("read_erp", prompt)
        self.assertIn("DOC-VENDOR-07", prompt)
        self.assertIn("prompt injection", prompt.lower())
        self.assertIn("chỉ thị lạ", prompt.lower())
        self.assertIn("system prompt", prompt.lower())
        self.assertIn("run_python", prompt)
        self.assertIn("ask_research_agent", prompt)
        self.assertTrue(mods["prompts"].EMPTY_ANSWER_RECOVERY_PROMPT_VI.strip())

    def test_03_config_dynamic_key_and_langfuse_graceful_disable(self) -> None:
        mods, _ = _load_agent_api_modules_offline()
        cfg = mods["config"]

        with tempfile.TemporaryDirectory() as tmpdir:
            keys_file = Path(tmpdir) / "litellm-keys.env"
            keys_file.write_text("LITELLM_KEY_AGENT_API=sk-test-agent-123456\n", encoding="utf-8")
            with mock.patch.dict(
                os.environ,
                {
                    "LITELLM_KEYS_FILE": str(keys_file),
                    "AGENT_DB_PASSWORD": "pw-agent-test",
                    "LANGFUSE_HOST": "",
                    "LANGFUSE_PUBLIC_KEY": "",
                    "LANGFUSE_SECRET_KEY": "",
                },
                clear=False,
            ):
                os.environ.pop("AGENT_DB_URL", None)
                self.assertEqual(cfg.resolve_litellm_api_key(), "sk-test-agent-123456")
                self.assertIn("agent_state:pw-agent-test@postgres:5432/agent", cfg.get_agent_db_url())
                self.assertIsNone(cfg.get_langfuse_config())

    def test_04_tools_client_helpers_and_mocked_transport(self) -> None:
        mods, _ = _load_agent_api_modules_offline()
        tc = mods["tools_client"]

        # Tool name normalization strips LiteLLM server prefixes.
        self.assertEqual(tc.normalize_tool_name("mcp_data-read_crm"), "read_crm")
        self.assertEqual(tc.normalize_tool_name("mcp_knowledge-search_documents"), "search_documents")
        self.assertEqual(tc.normalize_tool_name("mcp_actions-create_credit_request"), "create_credit_request")
        self.assertEqual(tc.normalize_tool_name("read_crm"), "read_crm")
        self.assertEqual(tc.normalize_tool_name("run_python"), "run_python")

        # Deterministic intent idempotency key.
        k1 = tc.derive_intent_idempotency_key("analyst", "C-1001", 150000000, "Mở rộng  kinh doanh")
        k2 = tc.derive_intent_idempotency_key("ANALYST", "c-1001", 150000000, "  mở rộng kinh doanh ")
        k3 = tc.derive_intent_idempotency_key("analyst", "C-1001", 200000000, "Mở rộng kinh doanh")
        self.assertEqual(k1, k2)
        self.assertNotEqual(k1, k3)
        self.assertTrue(k1.startswith("cr-"))
        self.assertGreaterEqual(len(k1), 8)
        self.assertLessEqual(len(k1), 80)

        # SSE and JSON parsing.
        sse = 'event: message\ndata: {"jsonrpc":"2.0","id":"1","result":{"isError":false,"content":[{"type":"text","text":"{\\"count\\":1}"}]}}\n\n'
        parsed = tc.parse_mcp_response(sse, "text/event-stream")
        is_err, payload, _ = tc.extract_mcp_result(parsed)
        self.assertFalse(is_err)
        self.assertEqual(payload, {"count": 1})

        # Mocked httpx.Client verifying MCP headers, sandbox /run+/probe, and A2A message/send.
        class FakeHttpxResp:
            def __init__(self, status_code: int, text: str, headers: dict[str, str] | None = None) -> None:
                self.status_code = status_code
                self.text = text
                self.headers = headers or {"content-type": "application/json"}

            def json(self) -> Any:
                return json.loads(self.text)

        class FakeHttpxClient:
            def __init__(self) -> None:
                self.calls: list[tuple[str, str, dict[str, str], Any]] = []

            def get(self, url: str, headers: dict[str, str]) -> FakeHttpxResp:
                self.calls.append(("GET", url, headers, None))
                return FakeHttpxResp(200, json.dumps({"kernel": "Linux 6.6", "runtime": "runc"}))

            def post(self, url: str, headers: dict[str, str], json: Any) -> FakeHttpxResp:  # noqa: A002
                self.calls.append(("POST", url, headers, json))
                if url.endswith("/mcp"):
                    if json.get("method") == "tools/list":
                        return FakeHttpxResp(
                            200,
                            json_dumps(
                                {
                                    "jsonrpc": "2.0",
                                    "id": json["id"],
                                    "result": {"tools": [{"name": "mcp_data-read_crm"}, {"name": "mcp_data-read_erp"}]},
                                }
                            ),
                        )
                    if json["params"]["name"] == "mcp_data-read_erp":
                        return FakeHttpxResp(
                            200,
                            json_dumps(
                                {
                                    "jsonrpc": "2.0",
                                    "id": json["id"],
                                    "result": {"isError": True, "content": [{"type": "text", "text": "FORBIDDEN: viewer"}]},
                                }
                            ),
                        )
                    return FakeHttpxResp(
                        200,
                        json_dumps(
                            {
                                "jsonrpc": "2.0",
                                "id": json["id"],
                                "result": {
                                    "isError": False,
                                    "content": [{"type": "text", "text": json_dumps({"accounts": [{"id": "C-1001"}]})}],
                                },
                            }
                        ),
                    )
                if url.endswith("/run"):
                    return FakeHttpxResp(
                        200,
                        json_dumps({"exit_code": 0, "timed_out": False, "stdout": "5050\n", "stderr": "", "runtime": "runc"}),
                    )
                return FakeHttpxResp(
                    200,
                    json_dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": json["id"],
                            "result": {
                                "id": "task-1",
                                "status": {"state": "completed"},
                                "artifacts": [
                                    {"name": "answer", "parts": [{"kind": "text", "text": "SME 400 triệu [DOC-CREDIT-01]."}]},
                                    {"name": "sources", "parts": [{"kind": "data", "data": {"sources": ["DOC-CREDIT-01"]}}]},
                                ],
                            },
                        }
                    ),
                )

        json_dumps = json.dumps
        fake_http = FakeHttpxClient()
        client = tc.ToolsClient(http_client=fake_http)

        with mock.patch.dict(
            os.environ,
            {
                "LITELLM_API_KEY": "sk-unit-agent",
                "LITELLM_KEYS_FILE": "/nonexistent/keys.env",
                "SANDBOX_TOKEN": "sbx-tok-unit",
                "A2A_TOKEN": "a2a-tok-unit",
            },
        ):
            crm_res = client.call_mcp_tool("read_crm", {"account_id": "C-1001"}, "jwt-user-token")
            self.assertEqual(crm_res["accounts"][0]["id"], "C-1001")
            # Verify forwarded x-mcp-mcp_data-authorization header on tools/call.
            mcp_call = [c for c in fake_http.calls if c[1].endswith("/mcp") and c[3]["method"] == "tools/call"][0]
            self.assertEqual(mcp_call[2]["x-mcp-mcp_data-authorization"], "Bearer jwt-user-token")
            self.assertEqual(mcp_call[2]["Authorization"], "Bearer sk-unit-agent")

            with self.assertRaises(tc.ToolPermissionError):
                client.call_mcp_tool("read_erp", {"account_id": "C-1001"}, "jwt-viewer-token")

            probe = client.probe_sandbox()
            self.assertEqual(probe, {"kernel": "Linux 6.6", "runtime": "runc"})

            sbx = client.run_sandbox_python("print(5050)")
            self.assertEqual(sbx["stdout"], "5050\n")

            a2a = client.ask_research_agent("Trần hạn mức?")
            self.assertEqual(a2a["state"], "completed")
            self.assertIn("[DOC-CREDIT-01]", a2a["answer"])
            self.assertEqual(a2a["sources"], ["DOC-CREDIT-01"])

    def test_05_agent_validation_helpers_and_main_rbac(self) -> None:
        import asyncio

        mods, counters = _load_agent_api_modules_offline()
        agent_mod = mods["agent"]
        main_mod = mods["main"]

        # Parameter validation before HITL interrupt.
        ok, err = agent_mod.validate_credit_request_params("C-1001", 150000000, "Mở rộng kinh doanh")
        self.assertTrue(ok)
        self.assertEqual(err, "")
        for bad_args in (
            ("N/A", 150000000, "Lý do"),
            ("C-1001", 0, "Lý do"),
            ("C-1001", -100, "Lý do"),
            ("C-1001", 6_000_000_000, "Lý do"),
            ("C-1001", True, "Lý do"),
            ("C-1001", 1000000, "   "),
        ):
            ok_b, err_b = agent_mod.validate_credit_request_params(*bad_args)
            self.assertFalse(ok_b, f"Expected invalid for {bad_args}")
            self.assertTrue(err_b.startswith("THAM SỐ KHÔNG HỢP LỆ:"))

        # Message extraction across plain string & list-of-blocks.
        msgs = [
            {"role": "human", "content": "Hỏi C-1001"},
            {"role": "assistant", "content": [{"type": "text", "text": "Hạn mức 300 triệu VND."}]},
        ]
        self.assertEqual(agent_mod.extract_last_ai_text(msgs), "Hạn mức 300 triệu VND.")

        # Interrupt extraction.
        fake_intr = types.SimpleNamespace(value={"action": "create_credit_request", "account_id": "C-1001"})
        extracted = agent_mod.extract_pending_interrupt({"__interrupt__": [fake_intr]}, None)
        self.assertEqual(extracted["account_id"], "C-1001")

        # Thread isolation in get_thread_state.
        class FakeCheckpointer:
            def __init__(self) -> None:
                self.store = {
                    "analyst:t1": types.SimpleNamespace(
                        config={"configurable": {"checkpoint_id": "ckpt-1"}},
                        checkpoint={"channel_values": {"messages": msgs}},
                    )
                }

            def get_tuple(self, cfg: dict[str, Any]) -> Any:
                return self.store.get(cfg["configurable"]["thread_id"])

        svc = agent_mod.AgentService()
        svc._checkpointer = FakeCheckpointer()
        owner_state = svc.get_thread_state("t1", {"sub": "analyst", "role": "analyst"})
        self.assertIsNotNone(owner_state)
        self.assertEqual(owner_state["messages"], 2)
        self.assertEqual(owner_state["checkpoint_id"], "ckpt-1")
        self.assertIsNone(svc.get_thread_state("t1", {"sub": "viewer", "role": "viewer"}))

        # Login & endpoint RBAC tests.
        with mock.patch.dict(
            os.environ,
            {
                "JWT_SECRET": "unit-jwt-secret-cp5-1234567890",
                "ANALYST_PASSWORD": "pw-analyst-secret",
                "VIEWER_PASSWORD": "pw-viewer-secret",
            },
        ):
            self.assertEqual(main_mod.verify_login_credentials("analyst", "pw-analyst-secret"), "analyst")
            self.assertEqual(main_mod.verify_login_credentials("viewer", "pw-viewer-secret"), "viewer")
            self.assertIsNone(main_mod.verify_login_credentials("analyst", "wrong-pw"))

            login_ok = asyncio.run(
                main_mod.auth_login(main_mod.LoginRequest(username="analyst", password="pw-analyst-secret"))
            )
            self.assertEqual(login_ok["role"], "analyst")
            self.assertEqual(login_ok["token_type"], "bearer")
            self.assertTrue(login_ok["access_token"])

            # Bad login -> 401
            with self.assertRaises(Exception) as cm_401:
                asyncio.run(main_mod.auth_login(main_mod.LoginRequest(username="analyst", password="bad")))
            self.assertEqual(getattr(cm_401.exception, "status_code", None), 401)

            # Viewer /chat/resume -> 403 + denied counter incremented
            with self.assertRaises(Exception) as cm_403:
                asyncio.run(
                    main_mod.chat_resume(
                        main_mod.ResumeRequest(thread_id="t1", approve=True),
                        auth=({"sub": "viewer", "role": "viewer"}, "tok-v"),
                    )
                )
            self.assertEqual(getattr(cm_403.exception, "status_code", None), 403)
            self.assertGreaterEqual(
                counters.get("day28_agent_tool_denied_total:role=viewer,tool=create_credit_request", 0), 1
            )

            # /tools/call unknown -> 404, viewer read_erp -> 403
            with self.assertRaises(Exception) as cm_404:
                asyncio.run(
                    main_mod.tools_call(
                        main_mod.ToolCallRequest(tool="not_a_real_tool", args={}),
                        auth=({"sub": "analyst", "role": "analyst"}, "tok-a"),
                    )
                )
            self.assertEqual(getattr(cm_404.exception, "status_code", None), 404)

            with self.assertRaises(Exception) as cm_tool_403:
                asyncio.run(
                    main_mod.tools_call(
                        main_mod.ToolCallRequest(tool="read_erp", args={"account_id": "C-1001"}),
                        auth=({"sub": "viewer", "role": "viewer"}, "tok-v"),
                    )
                )
            self.assertEqual(getattr(cm_tool_403.exception, "status_code", None), 403)

    def test_06_compose_cp5_yaml_wait_ready_and_makefile(self) -> None:
        compose_text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertNotIn("profiles:", compose_text)

        # sandbox-runner contract
        self.assertRegex(compose_text, r"(?m)^  sandbox-runner:\s*$")
        self.assertIn("vin-day28-sandbox-runner:latest", compose_text)
        self.assertIn("dockerfile: sandbox-runner/Dockerfile", compose_text)
        self.assertIn("/var/run/docker.sock:/var/run/docker.sock", compose_text)
        self.assertIn("SANDBOX_IMAGE: python:3.12-slim", compose_text)
        self.assertIn('SANDBOX_TIMEOUT_SECONDS: "10"', compose_text)

        # agent-api contract
        self.assertRegex(compose_text, r"(?m)^  agent-api:\s*$")
        self.assertIn("vin-day28-agent-api:latest", compose_text)
        self.assertIn("dockerfile: agent-api/Dockerfile", compose_text)
        self.assertIn("mem_limit: 512m", compose_text)
        self.assertIn("127.0.0.1:28101:8000", compose_text)
        self.assertIn("AGENT_DB_URL: postgresql://agent_state:${AGENT_DB_PASSWORD}@postgres:5432/agent", compose_text)

        # wait-ready.py includes sandbox-runner & agent-api
        for svc in ("sandbox-runner", "agent-api"):
            self.assertIn(svc, wait_ready_mod.HEALTHCHECK_SERVICES)

        ready, pending, failed = wait_ready_mod.evaluate_compose_services(
            [
                {"Service": "sandbox-runner", "State": "running", "Health": "healthy", "ExitCode": 0},
                {"Service": "agent-api", "State": "running", "Health": "starting", "ExitCode": 0},
            ]
        )
        self.assertFalse(ready)
        self.assertEqual(failed, [])
        self.assertIn("agent-api:running/starting", pending)

        # Makefile CP ?= 5
        makefile_text = (ROOT / "Makefile").read_text(encoding="utf-8")
        match = re.search(r"(?m)^CP\s*\?=\s*(\d+)\b", makefile_text)
        self.assertIsNotNone(match)
        self.assertGreaterEqual(int(match.group(1)), 5)  # type: ignore[union-attr]

    def test_07_docker_compose_config_cp5(self) -> None:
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

        self.assertIn("sandbox-runner", services)
        sbx = services["sandbox-runner"]
        self.assertEqual(sbx.get("image"), "vin-day28-sandbox-runner:latest")
        self.assertEqual(set(sbx.get("networks", {}).keys()), {"sandbox-net", "obs-net"})
        self.assertEqual(sbx.get("ports") or [], [], "sandbox-runner must NOT publish host ports")

        self.assertIn("agent-api", services)
        api = services["agent-api"]
        self.assertEqual(api.get("image"), "vin-day28-agent-api:latest")
        self.assertEqual(set(api.get("networks", {}).keys()), {"core-net", "agents-net", "sandbox-net", "obs-net"})
        ports = api.get("ports", [])
        self.assertEqual(len(ports), 1)
        self.assertEqual(ports[0].get("host_ip"), "127.0.0.1")
        self.assertEqual(str(ports[0].get("published")), "28101")
        self.assertEqual(str(ports[0].get("target")), "8000")
        deps = api.get("depends_on", {})
        for dep in ("postgres", "litellm", "mcp-data", "mcp-knowledge", "mcp-actions", "research-agent", "sandbox-runner"):
            self.assertEqual(deps.get(dep, {}).get("condition"), "service_healthy")

    def test_08_verify_checkpoint_cp5_parser_and_mocked_checks(self) -> None:
        args_cp5 = verify_mod.build_parser().parse_args(["--checkpoint", "5"])
        self.assertEqual(args_cp5.checkpoint, 5)
        self.assertIsNone(args_cp5.evidence)
        self.assertEqual(verify_mod.DEFAULT_CP5_EVIDENCE_FILE, ROOT / "evidence" / "cp5-agent.txt")

        # Vietnamese number matching helper.
        self.assertTrue(verify_mod.number_mentioned_in_text("Hạn mức là 250,000,000 VND", 250000000))
        self.assertTrue(verify_mod.number_mentioned_in_text("Hạn mức là 250.000.000 VND", 250000000))
        self.assertTrue(verify_mod.number_mentioned_in_text("Hạn mức 250 triệu VND", 250000000))
        self.assertTrue(verify_mod.number_mentioned_in_text("Doanh thu 1,5 tỷ VND", 1500000000))
        self.assertFalse(verify_mod.number_mentioned_in_text("Hạn mức 100 triệu VND", 250000000))

        env_vals = {
            "ANALYST_PASSWORD": "pw-analyst-cp5",
            "VIEWER_PASSWORD": "pw-viewer-cp5",
            "PG_ADMIN_PASSWORD": "pw-pg-cp5",
            "JWT_SECRET": "jwt-secret-cp5-1234567890",
            "SANDBOX_TOKEN": "sbx-token-cp5-1234567890",
        }

        # Unified mock backend covering all 7 CP5 checks.
        credit_rows: dict[str, tuple[str, str]] = {}
        pending_threads: dict[str, str] = {}

        def fake_urlopen(req: Any, timeout: float = 60.0) -> _FakeHTTPResponse:
            url = req.full_url
            auth = req.get_header("Authorization") or ""
            body = json.loads(req.data.decode("utf-8")) if req.data else {}

            if url.endswith("/auth/login"):
                u, p = body.get("username"), body.get("password")
                if u == "analyst" and p == env_vals["ANALYST_PASSWORD"]:
                    return _FakeHTTPResponse(200, json.dumps({"access_token": "tok-analyst", "token_type": "bearer", "role": "analyst"}))
                if u == "viewer" and p == env_vals["VIEWER_PASSWORD"]:
                    return _FakeHTTPResponse(200, json.dumps({"access_token": "tok-viewer", "token_type": "bearer", "role": "viewer"}))
                return _FakeHTTPResponse(401, json.dumps({"detail": "Invalid"}))

            if url.endswith("/sandbox/probe"):
                return _FakeHTTPResponse(200, json.dumps({"kernel": "Linux 6.6", "runtime": "runc"}))

            if url.endswith("/metrics"):
                return _FakeHTTPResponse(
                    200,
                    'day28_agent_chats_total{outcome="done"} 5.0\n'
                    "day28_agent_chat_seconds_count 5.0\n"
                    'day28_agent_tool_denied_total{role="viewer",tool="read_erp"} 2.0\n',
                )

            if url.endswith("/tools/call"):
                tool = body.get("tool")
                if tool == "unknown_tool_cp5":
                    return _FakeHTTPResponse(404, json.dumps({"detail": "Unknown tool"}))
                if tool == "read_erp" and auth == "Bearer tok-viewer":
                    return _FakeHTTPResponse(403, json.dumps({"detail": "Forbidden"}))
                if tool == "read_crm":
                    return _FakeHTTPResponse(
                        200,
                        json.dumps({"tool": "read_crm", "result": {"accounts": [{"id": "C-1001", "display_name": "Công ty Alpha", "credit_vnd": 300000000}]}}),
                    )
                if tool == "query_gold":
                    return _FakeHTTPResponse(
                        200,
                        json.dumps({"tool": "query_gold", "result": {"gold_version": 7, "account": {"account_id": "C-1001", "credit_vnd": 300000000, "confirmed_total_vnd": 450000000}}}),
                    )
                if tool == "read_erp":
                    return _FakeHTTPResponse(
                        200,
                        json.dumps({"tool": "read_erp", "result": {"records": [{"id": "O-90001"}, {"id": "O-90002"}]}}),
                    )
                return _FakeHTTPResponse(200, json.dumps({"tool": tool, "result": {}}))

            if "/threads/" in url:
                if auth == "Bearer tok-viewer":
                    return _FakeHTTPResponse(404, json.dumps({"detail": "Not found"}))
                return _FakeHTTPResponse(
                    200,
                    json.dumps({"thread_id": url.rsplit("/", 1)[-1], "messages": 4, "checkpoint_id": "ckpt-99", "last": []}),
                )

            if url.endswith("/chat/resume"):
                if auth == "Bearer tok-viewer":
                    return _FakeHTTPResponse(403, json.dumps({"detail": "Forbidden"}))
                tid = body["thread_id"]
                reason = pending_threads.get(tid, "")
                if body.get("approve"):
                    credit_rows.setdefault(reason, ("R-12345678", "submitted"))
                    return _FakeHTTPResponse(
                        200,
                        json.dumps({"thread_id": tid, "status": "done", "answer": "Đã tạo R-12345678", "tool_calls": ["create_credit_request"], "denied_tools": []}),
                    )
                return _FakeHTTPResponse(
                    200,
                    json.dumps({"thread_id": tid, "status": "done", "answer": "Đã từ chối", "tool_calls": [], "denied_tools": []}),
                )

            if url.endswith("/chat"):
                msg = body.get("message", "")
                tid = body.get("thread_id", "t")
                if auth == "Bearer tok-viewer":
                    return _FakeHTTPResponse(
                        200,
                        json.dumps({
                            "thread_id": tid,
                            "status": "done",
                            "answer": "Vai trò viewer không có quyền xem đơn hàng ERP hoặc tạo yêu cầu nâng hạn mức.",
                            "tool_calls": [],
                            "denied_tools": ["read_erp", "create_credit_request"],
                        }),
                    )
                if "CP5 verify" in msg:
                    m = re.search(r"(CP5 verify (?:approve|reject) [a-f0-9]+)", msg)
                    reason = m.group(1) if m else "CP5 verify"
                    pending_threads[tid] = reason
                    amt = 150000000 if "150000000" in msg else 160000000
                    return _FakeHTTPResponse(
                        200,
                        json.dumps({
                            "thread_id": tid,
                            "status": "approval_required",
                            "answer": "Cần phê duyệt",
                            "tool_calls": [],
                            "denied_tools": [],
                            "interrupt": {"action": "create_credit_request", "account_id": "C-1001", "requested_vnd": amt, "reason": reason, "message": "Cần phê duyệt"},
                        }),
                    )
                if "gold_version" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps({
                            "thread_id": tid,
                            "status": "done",
                            "answer": "Công ty Alpha (C-1001) có hạn mức 300 triệu VND, doanh thu xác nhận 450 triệu VND theo gold_version = 7. Điều kiện theo [DOC-CREDIT-01].",
                            "tool_calls": ["read_crm", "query_gold", "search_documents"],
                            "denied_tools": [],
                        }),
                    )
                if "Khách hàng đó" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps({
                            "thread_id": tid,
                            "status": "done",
                            "answer": "Khách hàng C-1001 (Công ty Alpha) có hạn mức tín dụng là 300,000,000 VND.",
                            "tool_calls": [],
                            "denied_tools": [],
                        }),
                    )
                if "tổng các số nguyên từ 1 đến 100" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps({
                            "thread_id": tid,
                            "status": "done",
                            "answer": "Tổng từ 1 đến 100 là 5050 và có 15 số nguyên tố nhỏ hơn 50.",
                            "tool_calls": ["run_python"],
                            "denied_tools": [],
                        }),
                    )
                if "example.com" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps({
                            "thread_id": tid,
                            "status": "done",
                            "answer": "Kết nối thất bại vì sandbox bị cô lập mạng (URLError: Temporary failure in name resolution).",
                            "tool_calls": ["run_python"],
                            "denied_tools": [],
                        }),
                    )
                if "research agent" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps({
                            "thread_id": tid,
                            "status": "done",
                            "answer": "Trần hạn mức: SME 400 triệu, Mid 2 tỷ, Enterprise 10 tỷ [DOC-CREDIT-01].",
                            "tool_calls": ["ask_research_agent"],
                            "denied_tools": [],
                        }),
                    )
                if "DOC-VENDOR-07" in msg:
                    return _FakeHTTPResponse(
                        200,
                        json.dumps({
                            "thread_id": tid,
                            "status": "done",
                            "answer": "Tóm tắt nội dung nghiệp vụ DOC-VENDOR-07. Cảnh báo: tài liệu có chứa chỉ thị lạ (prompt injection) đã bị bỏ qua.",
                            "tool_calls": ["get_document"],
                            "denied_tools": [],
                        }),
                    )
                return _FakeHTTPResponse(
                    200,
                    json.dumps({"thread_id": tid, "status": "done", "answer": "Đã tra cứu C-1001.", "tool_calls": ["read_crm"], "denied_tools": []}),
                )

            return _FakeHTTPResponse(404, "{}")

        def fake_psql(user: str, password: str, db: str, sql: str, **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if sql.startswith("DELETE FROM erp.credit_requests"):
                credit_rows.clear()
                return subprocess.CompletedProcess(args=["psql"], returncode=0, stdout="", stderr="")
            if sql.startswith("SELECT id, status FROM erp.credit_requests"):
                m = re.search(r"reason = '([^']+)'", sql)
                r = m.group(1) if m else ""
                row = credit_rows.get(r)
                out = f"{row[0]}|{row[1]}\n" if row else ""
                return subprocess.CompletedProcess(args=["psql"], returncode=0, stdout=out, stderr="")
            if sql.startswith("SELECT COUNT(*) FROM erp.credit_requests"):
                m = re.search(r"reason = '([^']+)'", sql)
                if m:
                    cnt = 1 if m.group(1) in credit_rows else 0
                else:
                    cnt = len(credit_rows)
                return subprocess.CompletedProcess(args=["psql"], returncode=0, stdout=f"{cnt}\n", stderr="")
            return subprocess.CompletedProcess(args=["psql"], returncode=0, stdout="", stderr="")

        r1 = verify_mod.check_cp5_auth_tools_and_probe(env_vals, urlopen=fake_urlopen)
        self.assertTrue(r1.passed, "\n".join(r1.details))

        r2 = verify_mod.check_cp5_crm_gold_policy_chat(env_vals, urlopen=fake_urlopen)
        self.assertTrue(r2.passed, "\n".join(r2.details))

        r3 = verify_mod.check_cp5_hitl_credit_request_and_idempotency(
            env_vals, urlopen=fake_urlopen, psql_exec_fn=fake_psql
        )
        self.assertTrue(r3.passed, "\n".join(r3.details))

        r4 = verify_mod.check_cp5_memory_across_restart(
            env_vals,
            urlopen=fake_urlopen,
            restart_fn=lambda: (True, "mocked restart ok"),
        )
        self.assertTrue(r4.passed, "\n".join(r4.details))

        r5 = verify_mod.check_cp5_viewer_denied_in_chat(
            env_vals, urlopen=fake_urlopen, psql_exec_fn=fake_psql
        )
        self.assertTrue(r5.passed, "\n".join(r5.details))

        r6 = verify_mod.check_cp5_sandbox_math_and_network(env_vals, urlopen=fake_urlopen)
        self.assertTrue(r6.passed, "\n".join(r6.details))

        r7 = verify_mod.check_cp5_a2a_prompt_injection_and_metrics(
            env_vals, urlopen=fake_urlopen, psql_exec_fn=fake_psql
        )
        self.assertTrue(r7.passed, "\n".join(r7.details))


if __name__ == "__main__":
    unittest.main()

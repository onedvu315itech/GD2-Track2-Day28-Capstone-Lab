"""Offline infrastructure & unit tests for Checkpoint 6 (Langfuse, Prometheus, Grafana, compose & verifier)."""

from __future__ import annotations

import ast
import contextlib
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


wait_ready_mod = _load_script_module("cp6_wait_ready_mod", "wait-ready.py")
verify_mod = _load_script_module("cp6_verify_mod", "verify-checkpoint.py")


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


def _load_agent_module_offline() -> ModuleType:
    """Import agent-api/app/agent.py offline with lightweight stubs for container-only packages."""
    prom_mod = types.ModuleType("prometheus_client")

    class _FakeChild:
        def inc(self, amount: int = 1) -> None:
            return None

    class _FakeCounter:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            return None

        def labels(self, **kwargs: str) -> _FakeChild:
            return _FakeChild()

    class _FakeHistogram:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            return None

        def observe(self, val: float) -> None:
            return None

    prom_mod.Counter = _FakeCounter  # type: ignore[attr-defined]
    prom_mod.Histogram = _FakeHistogram  # type: ignore[attr-defined]

    httpx_mod = types.ModuleType("httpx")
    httpx_mod.Timeout = lambda **kwargs: kwargs  # type: ignore[attr-defined]
    httpx_mod.Client = object  # type: ignore[attr-defined]
    httpx_mod.Response = object  # type: ignore[attr-defined]

    fake_modules: dict[str, Any] = {
        "prometheus_client": prom_mod,
        "httpx": httpx_mod,
    }

    saved_sys_path = list(sys.path)
    try:
        for cand in (str(AGENT_API_DIR), str(SERVICES_DIR)):
            if cand not in sys.path:
                sys.path.insert(0, cand)

        app_pkg = types.ModuleType("app")
        app_pkg.__path__ = [str(AGENT_APP_DIR)]  # type: ignore[attr-defined]
        fake_modules["app"] = app_pkg

        loaded: dict[str, ModuleType] = {}
        with mock.patch.dict(sys.modules, fake_modules):
            for mod_short in ("config", "prompts", "tools_client", "agent"):
                full_name = f"app.{mod_short}"
                spec = importlib.util.spec_from_file_location(full_name, AGENT_APP_DIR / f"{mod_short}.py")
                if spec is None or spec.loader is None:
                    raise RuntimeError(f"Unable to load {full_name}")
                mod = importlib.util.module_from_spec(spec)
                sys.modules[full_name] = mod
                spec.loader.exec_module(mod)
                loaded[mod_short] = mod
        return loaded["agent"]
    finally:
        sys.path[:] = saved_sys_path
        for mod_short in ("config", "prompts", "tools_client", "agent"):
            sys.modules.pop(f"app.{mod_short}", None)
        sys.modules.pop("app", None)


class TestCheckpoint6Infra(unittest.TestCase):
    def test_01_agent_langfuse_v3_trace_wrapper_and_flush(self) -> None:
        agent_path = AGENT_APP_DIR / "agent.py"
        ast.parse(agent_path.read_text(encoding="utf-8"))
        agent_mod = _load_agent_module_offline()

        events: list[tuple[str, Any]] = []

        class FakeSpan:
            def update(self, **kwargs: Any) -> None:
                events.append(("span_update", kwargs))

        class FakeLangfuseClient:
            @contextlib.contextmanager
            def start_as_current_span(self, name: str, input: Any = None):  # noqa: A002
                events.append(("start_span", {"name": name, "input": input}))
                yield FakeSpan()
                events.append(("end_span", name))

            def update_current_trace(self, **kwargs: Any) -> None:
                events.append(("update_trace", kwargs))

            def flush(self) -> None:
                events.append(("client_flush", True))

        class FakeV3CallbackHandler:
            def flush(self) -> None:
                events.append(("callback_flush", True))

        @contextlib.contextmanager
        def fake_propagate_attributes(**kwargs: Any):
            events.append(("propagate", kwargs))
            yield

        fake_client = FakeLangfuseClient()
        lf_mod = types.ModuleType("langfuse")
        lf_mod.get_client = lambda: fake_client  # type: ignore[attr-defined]
        lf_mod.propagate_attributes = fake_propagate_attributes  # type: ignore[attr-defined]
        lf_lc_mod = types.ModuleType("langfuse.langchain")
        lf_lc_mod.CallbackHandler = FakeV3CallbackHandler  # type: ignore[attr-defined]

        lc_messages_mod = types.ModuleType("langchain_core.messages")

        class FakeHumanMessage:
            def __init__(self, content: str) -> None:
                self.type = "human"
                self.content = content

        lc_messages_mod.HumanMessage = FakeHumanMessage  # type: ignore[attr-defined]

        lg_types_mod = types.ModuleType("langgraph.types")

        class FakeCommand:
            def __init__(self, resume: Any = None) -> None:
                self.resume = resume

        lg_types_mod.Command = FakeCommand  # type: ignore[attr-defined]

        lf_env = {
            "LANGFUSE_HOST": "http://langfuse-web:3000",
            "LANGFUSE_PUBLIC_KEY": "pk-lf-testkey123",
            "LANGFUSE_SECRET_KEY": "sk-lf-testsecret456",
        }

        with mock.patch.dict(os.environ, lf_env, clear=False), mock.patch.dict(
            sys.modules,
            {
                "langfuse": lf_mod,
                "langfuse.langchain": lf_lc_mod,
                "langchain_core": types.ModuleType("langchain_core"),
                "langchain_core.messages": lc_messages_mod,
                "langgraph": types.ModuleType("langgraph"),
                "langgraph.types": lg_types_mod,
            },
        ):
            svc = agent_mod.AgentService()
            cfg, cbs = svc._build_invoke_config("analyst:t-1", "analyst")
            self.assertEqual(cfg["run_name"], "agent-chat")
            self.assertEqual(
                cfg["metadata"],
                {"langfuse_session_id": "analyst:t-1", "langfuse_user_id": "analyst"},
            )
            self.assertEqual(len(cbs), 1)

            # run_chat wraps turn in root span 'agent-chat' and flushes both callback & client.
            class FakeGraph:
                def __init__(self) -> None:
                    self.invocations: list[tuple[Any, dict[str, Any]]] = []

                def invoke(self, inp: Any, config: dict[str, Any]) -> dict[str, Any]:
                    self.invocations.append((inp, config))
                    return {"messages": [{"role": "assistant", "content": "Hạn mức C-1001 là 300 triệu VND."}]}

                def get_state(self, config: dict[str, Any]) -> Any:
                    return types.SimpleNamespace(interrupts=(), tasks=(), values={})

            fake_graph = FakeGraph()
            svc._build_graph_for_user = lambda claims, jwt, tracker: fake_graph  # type: ignore[method-assign]
            secret_jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhbmFseXN0In0.SuperSecretJwtSignature12345"

            resp = svc.run_chat(
                message="Hạn mức tín dụng của C-1001 là bao nhiêu?",
                thread_id="t-1",
                user_claims={"sub": "analyst", "role": "analyst"},
                user_jwt=secret_jwt,
            )
            self.assertEqual(resp["status"], "done")
            self.assertEqual(fake_graph.invocations[0][1]["run_name"], "agent-chat")

            # Verify root span, session/user propagation, flush, and zero secret leakage.
            start_events = [e[1] for e in events if e[0] == "start_span"]
            self.assertEqual(len(start_events), 1)
            self.assertEqual(start_events[0]["name"], "agent-chat")
            self.assertNotIn(secret_jwt, json.dumps(events))
            self.assertIn(
                ("propagate", {"session_id": "analyst:t-1", "user_id": "analyst"}),
                events,
            )
            self.assertIn(
                ("update_trace", {"name": "agent-chat", "session_id": "analyst:t-1", "user_id": "analyst"}),
                events,
            )
            self.assertIn(("callback_flush", True), events)
            self.assertIn(("client_flush", True), events)

            # Verify resume_chat also wraps in 'agent-chat' and never records approver_jwt in trace input.
            events.clear()
            svc._checkpointer = types.SimpleNamespace(get_tuple=lambda cfg: object())

            class FakeResumeGraph(FakeGraph):
                def __init__(self) -> None:
                    super().__init__()
                    self._calls = 0

                def get_state(self, config: dict[str, Any]) -> Any:
                    self._calls += 1
                    if self._calls == 1:
                        return types.SimpleNamespace(
                            interrupts=(types.SimpleNamespace(value={"action": "create_credit_request"}),),
                            tasks=(),
                            values={},
                        )
                    return types.SimpleNamespace(interrupts=(), tasks=(), values={})

            svc._build_graph_for_user = lambda claims, jwt, tracker: FakeResumeGraph()  # type: ignore[method-assign]
            res_resp = svc.resume_chat(
                thread_id="t-1",
                approve=True,
                user_claims={"sub": "analyst", "role": "analyst"},
                user_jwt=secret_jwt,
            )
            self.assertEqual(res_resp["status"], "done")
            self.assertNotIn(secret_jwt, json.dumps(events))
            self.assertIn(("client_flush", True), events)

            # Exceptions from inside turn MUST propagate (never swallowed by Langfuse wrapper).
            with self.assertRaises(ValueError):
                with agent_mod._langfuse_turn_context("analyst:t-err", "analyst"):
                    raise ValueError("boom")

        # Graceful degradation when Langfuse is disabled.
        with mock.patch.dict(
            os.environ,
            {"LANGFUSE_HOST": "", "LANGFUSE_BASE_URL": "", "LANGFUSE_PUBLIC_KEY": "", "LANGFUSE_SECRET_KEY": ""},
            clear=False,
        ):
            with agent_mod._langfuse_turn_context("analyst:t-off", "analyst") as span:
                self.assertIsNone(span)

    def test_02_litellm_config_langfuse_and_prometheus(self) -> None:
        cfg_path = ROOT / "infra" / "litellm" / "config.yaml"
        text = cfg_path.read_text(encoding="utf-8")

        # CP1 invariants preserved
        self.assertIn("model_name: llm", text)
        self.assertIn("model_name: embed", text)
        self.assertIn("general_settings:", text)
        self.assertIn("mcp_servers:", text)
        self.assertIn("require_auth_for_metrics_endpoint: false", text)
        self.assertIn('callbacks: ["prometheus"]', text)

        # CP6 Langfuse callbacks enabled
        self.assertIn('success_callback: ["langfuse"]', text)
        self.assertIn('failure_callback: ["langfuse"]', text)

    def test_03_compose_cp6_yaml_volumes_networks_and_secrets(self) -> None:
        text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertNotIn("profiles:", text)

        # Volumes
        for vol in ("clickhouse_data:", "prometheus_data:", "grafana_data:"):
            self.assertIn(vol, text)

        # Qdrant on both core-net and obs-net
        qdrant_match = re.search(r"(?ms)^  qdrant:\n(.*?)(?=^  [a-z0-9-]+:|\Z)", text)
        self.assertIsNotNone(qdrant_match)
        qdrant_block = qdrant_match.group(1)  # type: ignore[union-attr]
        self.assertIn("- core-net", qdrant_block)
        self.assertIn("- obs-net", qdrant_block)

        # LiteLLM and agent-api both wired to Langfuse
        for svc_name in ("litellm", "agent-api"):
            m = re.search(rf"(?ms)^  {re.escape(svc_name)}:\n(.*?)(?=^  [a-z0-9-]+:|\Z)", text)
            self.assertIsNotNone(m, f"Missing service {svc_name}")
            block = m.group(1)  # type: ignore[union-attr]
            self.assertIn("LANGFUSE_HOST: http://langfuse-web:3000", block)
            self.assertIn("LANGFUSE_BASE_URL: http://langfuse-web:3000", block)
            self.assertIn("LANGFUSE_PUBLIC_KEY: pk-lf-${LANGFUSE_DB_PASSWORD}", block)
            self.assertIn("LANGFUSE_SECRET_KEY: sk-lf-${LANGFUSE_DB_PASSWORD}", block)

        # All 6 observability services declared with exact pinned images
        expected_images = {
            "clickhouse": "clickhouse/clickhouse-server:25.8.33.6-alpine",
            "redis": "redis:7.2.11-alpine",
            "langfuse-web": "langfuse/langfuse:3.227.1",
            "langfuse-worker": "langfuse/langfuse-worker:3.227.1",
            "prometheus": "prom/prometheus:v3.5.0",
            "grafana": "grafana/grafana:12.1.1",
        }
        for svc_name, image in expected_images.items():
            m = re.search(rf"(?ms)^  {re.escape(svc_name)}:\n(.*?)(?=^  [a-z0-9-]+:|\Z)", text)
            self.assertIsNotNone(m, f"Missing CP6 service: {svc_name}")
            block = m.group(1)  # type: ignore[union-attr]
            self.assertIn(f"image: {image}", block)
            self.assertIn("mem_limit:", block)

        # Deterministic 64-hex ENCRYPTION_KEY expression & escaped $$REDIS_AUTH in healthcheck
        self.assertIn("ENCRYPTION_KEY: ${LANGFUSE_DB_PASSWORD}${LANGFUSE_DB_PASSWORD}", text)
        self.assertIn("$$REDIS_AUTH", text)
        self.assertIn("LANGFUSE_INIT_PROJECT_PUBLIC_KEY: pk-lf-${LANGFUSE_DB_PASSWORD}", text)
        self.assertIn("LANGFUSE_INIT_PROJECT_SECRET_KEY: sk-lf-${LANGFUSE_DB_PASSWORD}", text)
        self.assertIn("GF_SECURITY_ADMIN_PASSWORD: ${ANALYST_PASSWORD}", text)

        # Published ports bound strictly to 127.0.0.1
        self.assertIn('"127.0.0.1:28109:3000"', text)
        self.assertIn('"127.0.0.1:28106:9090"', text)
        self.assertIn('"127.0.0.1:28105:3000"', text)

        # Simulated 32-hex LANGFUSE_DB_PASSWORD produces exact 64 lowercase hex chars for ENCRYPTION_KEY
        sample_pw = "a1b2c3d4e5f60718293a4b5c6d7e8f90"
        self.assertRegex(sample_pw + sample_pw, r"^[0-9a-f]{64}$")

    def test_04_docker_compose_config_cp6(self) -> None:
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
        volumes = cfg.get("volumes", {})

        for vol in ("clickhouse_data", "prometheus_data", "grafana_data"):
            self.assertIn(vol, volumes)

        self.assertEqual(set(services["qdrant"].get("networks", {}).keys()), {"core-net", "obs-net"})

        for svc_name in ("clickhouse", "redis", "langfuse-web", "langfuse-worker", "prometheus", "grafana"):
            self.assertIn(svc_name, services)
            svc = services[svc_name]
            self.assertNotIn("profiles", svc)
            mem = svc.get("mem_limit") or svc.get("deploy", {}).get("resources", {}).get("limits", {}).get("memory")
            self.assertIsNotNone(mem, f"{svc_name} must define mem_limit")
            for port in svc.get("ports", []):
                self.assertEqual(port.get("host_ip"), "127.0.0.1")

        for no_port_svc in ("clickhouse", "redis", "langfuse-worker"):
            self.assertEqual(services[no_port_svc].get("ports") or [], [])

        expected_ports = {
            "langfuse-web": {"28109"},
            "prometheus": {"28106"},
            "grafana": {"28105"},
        }
        for svc_name, want in expected_ports.items():
            got = {str(p.get("published")) for p in services[svc_name].get("ports", [])}
            self.assertEqual(got, want)

    def test_05_wait_ready_and_makefile_cp6(self) -> None:
        cp6_services = ("clickhouse", "redis", "langfuse-web", "langfuse-worker", "prometheus", "grafana")
        for svc in cp6_services:
            self.assertIn(svc, wait_ready_mod.HEALTHCHECK_SERVICES)

        ready, pending, failed = wait_ready_mod.evaluate_compose_services(
            [
                {"Service": "clickhouse", "State": "running", "Health": "healthy", "ExitCode": 0},
                {"Service": "redis", "State": "running", "Health": "healthy", "ExitCode": 0},
                {"Service": "langfuse-web", "State": "running", "Health": "starting", "ExitCode": 0},
                {"Service": "langfuse-worker", "State": "running", "Health": "healthy", "ExitCode": 0},
                {"Service": "prometheus", "State": "running", "Health": "healthy", "ExitCode": 0},
                {"Service": "grafana", "State": "running", "Health": "healthy", "ExitCode": 0},
            ]
        )
        self.assertFalse(ready)
        self.assertEqual(failed, [])
        self.assertIn("langfuse-web:running/starting", pending)

        makefile_text = (ROOT / "Makefile").read_text(encoding="utf-8")
        match = re.search(r"(?m)^CP\s*\?=\s*(\d+)\b", makefile_text)
        self.assertIsNotNone(match)
        self.assertGreaterEqual(int(match.group(1)), 6)  # type: ignore[union-attr]

    def test_06_verify_checkpoint_cp6_redaction_parser_and_mocked_checks(self) -> None:
        args_cp6 = verify_mod.build_parser().parse_args(["--checkpoint", "6"])
        self.assertEqual(args_cp6.checkpoint, 6)
        self.assertIsNone(args_cp6.evidence)
        self.assertEqual(verify_mod.DEFAULT_CP6_EVIDENCE_FILE, ROOT / "evidence" / "cp6-observability.txt")

        # pk-lf- and sk-lf- redaction
        sample = "keys: pk-lf-abcdef0123456789 and sk-lf-9876543210fedcba"
        redacted = verify_mod.redact_text(sample, ["abcdef0123456789"])
        self.assertNotIn("pk-lf-", redacted)
        self.assertNotIn("sk-lf-", redacted)
        self.assertNotIn("abcdef0123456789", redacted)
        self.assertNotIn("9876543210fedcba", redacted)
        verify_mod.assert_no_secrets_remain(redacted, ["abcdef0123456789", "pk-lf-abcdef0123456789", "sk-lf-9876543210fedcba"])

        # Check 1 mocked: all 10 Prometheus targets up
        def fake_targets_ok(req: Any, timeout: float = 15.0) -> _FakeHTTPResponse:
            targets = [{"labels": {"job": j}, "health": "up"} for j in verify_mod.CP6_EXPECTED_JOBS]
            return _FakeHTTPResponse(200, json.dumps({"status": "success", "data": {"activeTargets": targets}}))

        res1 = verify_mod.check_cp6_prometheus_targets(timeout=2.0, urlopen=fake_targets_ok, sleep_fn=lambda _: None)
        self.assertTrue(res1.passed, "\n".join(res1.details))

        # Check 2 mocked: all 5 alerts loaded and ScrapeDown inactive
        def fake_rules_ok(req: Any, timeout: float = 15.0) -> _FakeHTTPResponse:
            rules = [
                {"type": "recording", "name": "day28:agent_availability_1h"},
                *[{"type": "alerting", "name": a, "state": "inactive"} for a in verify_mod.CP6_EXPECTED_ALERTS],
            ]
            return _FakeHTTPResponse(200, json.dumps({"status": "success", "data": {"groups": [{"rules": rules}]}}))

        res2 = verify_mod.check_cp6_prometheus_rules(urlopen=fake_rules_ok)
        self.assertTrue(res2.passed, "\n".join(res2.details))

        # Check 3 mocked: stop pipeline -> ScrapeDown pending -> start pipeline -> health 200 -> alert clears
        pipeline_running = {"up": True}
        compose_calls: list[list[str]] = []

        def fake_compose(args: list[str]) -> subprocess.CompletedProcess[str]:
            compose_calls.append(list(args))
            if args == ["stop", "pipeline"]:
                pipeline_running["up"] = False
            elif args == ["start", "pipeline"]:
                pipeline_running["up"] = True
            return subprocess.CompletedProcess(args=["docker", "compose", *args], returncode=0, stdout="", stderr="")

        def fake_alert_urlopen(req: Any, timeout: float = 15.0) -> _FakeHTTPResponse:
            url = req.full_url
            if url.endswith("/api/v1/alerts"):
                alerts = (
                    []
                    if pipeline_running["up"]
                    else [{"labels": {"alertname": "ScrapeDown", "job": "pipeline"}, "state": "firing"}]
                )
                return _FakeHTTPResponse(200, json.dumps({"status": "success", "data": {"alerts": alerts}}))
            if url.endswith("/health"):
                return _FakeHTTPResponse(200 if pipeline_running["up"] else 503, '{"status":"ok"}')
            return _FakeHTTPResponse(404, "{}")

        res3 = verify_mod.check_cp6_alert_fire_and_recover(
            timeout=5.0,
            poll_interval=0.01,
            urlopen=fake_alert_urlopen,
            sleep_fn=lambda _: None,
            compose_cmd_fn=fake_compose,
        )
        self.assertTrue(res3.passed, "\n".join(res3.details))
        self.assertEqual(compose_calls, [["stop", "pipeline"], ["start", "pipeline"]])

        # Check 4 mocked: Grafana health, datasource, >=12-panel dashboard, proxy query sum(up)=10
        env_vals = {
            "ANALYST_PASSWORD": "pw-analyst-cp6",
            "LANGFUSE_DB_PASSWORD": "0123456789abcdef0123456789abcdef",
        }

        def fake_grafana_urlopen(req: Any, timeout: float = 15.0) -> _FakeHTTPResponse:
            url = req.full_url
            if url.endswith("/api/health"):
                return _FakeHTTPResponse(200, json.dumps({"database": "ok"}))
            if url.endswith("/api/datasources/uid/prometheus"):
                return _FakeHTTPResponse(200, json.dumps({"uid": "prometheus", "type": "prometheus", "url": "http://prometheus:9090"}))
            if url.endswith("/api/dashboards/uid/day28-overview"):
                panels = [{"id": i, "type": "timeseries", "title": f"Panel {i}"} for i in range(1, 13)]
                return _FakeHTTPResponse(200, json.dumps({"dashboard": {"uid": "day28-overview", "title": "Day 28", "panels": panels}}))
            if "/api/datasources/proxy/uid/prometheus/api/v1/query" in url:
                return _FakeHTTPResponse(200, json.dumps({"status": "success", "data": {"result": [{"value": [1700000000, "10"]}]}}))
            return _FakeHTTPResponse(404, "{}")

        res4 = verify_mod.check_cp6_grafana_dashboard_and_query(env_vals, urlopen=fake_grafana_urlopen)
        self.assertTrue(res4.passed, "\n".join(res4.details))

        # Check 5 mocked: agent-api chat + Langfuse agent-chat trace + tool span + LiteLLM trace
        def fake_langfuse_urlopen(req: Any, timeout: float = 60.0) -> _FakeHTTPResponse:
            url = req.full_url
            body = json.loads(req.data.decode("utf-8")) if req.data else {}
            if url.endswith("/auth/login"):
                return _FakeHTTPResponse(200, json.dumps({"access_token": "tok-a", "token_type": "bearer", "role": "analyst"}))
            if url.endswith("/chat"):
                return _FakeHTTPResponse(
                    200,
                    json.dumps({
                        "thread_id": body.get("thread_id"),
                        "status": "done",
                        "answer": "Hạn mức C-1001 là 300 triệu VND.",
                        "tool_calls": ["read_crm"],
                        "denied_tools": [],
                    }),
                )
            if "/api/public/traces?sessionId=" in url:
                return _FakeHTTPResponse(
                    200,
                    json.dumps({"data": [{"id": "trace-agent-1", "name": "agent-chat"}]}),
                )
            if url.endswith("/api/public/traces/trace-agent-1"):
                return _FakeHTTPResponse(
                    200,
                    json.dumps({
                        "id": "trace-agent-1",
                        "name": "agent-chat",
                        "observations": [
                            {"id": "obs-1", "name": "ChatOpenAI", "type": "GENERATION"},
                            {"id": "obs-2", "name": "read_crm", "type": "SPAN"},
                        ],
                    }),
                )
            if "/api/public/traces?limit=25" in url:
                return _FakeHTTPResponse(
                    200,
                    json.dumps({
                        "data": [
                            {"id": "trace-agent-1", "name": "agent-chat"},
                            {"id": "trace-llm-1", "name": "litellm-acompletion"},
                        ]
                    }),
                )
            return _FakeHTTPResponse(404, "{}")

        res5 = verify_mod.check_cp6_langfuse_traces(
            env_vals,
            timeout=5.0,
            poll_interval=0.01,
            urlopen=fake_langfuse_urlopen,
            sleep_fn=lambda _: None,
        )
        self.assertTrue(res5.passed, "\n".join(res5.details))


if __name__ == "__main__":
    unittest.main()

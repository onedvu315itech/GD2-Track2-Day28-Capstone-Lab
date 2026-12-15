"""Offline unit tests for Checkpoint 5: hardened sandbox-runner service.

Runs cleanly on Windows host using Python stdlib only (container-only packages
like fastapi, docker, and prometheus_client are stubbed cleanly during module load).
"""

from __future__ import annotations

import ast
import asyncio
import importlib.util
import os
import sys
import types
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
SANDBOX_DIR = REPO_ROOT / "services" / "sandbox-runner"
DOCKERFILE_PATH = SANDBOX_DIR / "Dockerfile"
REQUIREMENTS_PATH = SANDBOX_DIR / "requirements.txt"
APP_PATH = SANDBOX_DIR / "app.py"


class _StubCounterChild:
    def __init__(self, store: dict[tuple[tuple[str, Any], ...], float], key: tuple[tuple[str, Any], ...]) -> None:
        self._store = store
        self._key = key
        self._store.setdefault(self._key, 0.0)

    def inc(self, amount: float = 1.0) -> None:
        self._store[self._key] = self._store.get(self._key, 0.0) + amount

    def get_value(self) -> float:
        return self._store.get(self._key, 0.0)


class _StubCounter:
    def __init__(self, name: str, documentation: str, labelnames: list[str] | tuple[str, ...] = ()) -> None:
        self.name = name
        self.documentation = documentation
        self.labelnames = tuple(labelnames)
        self.values: dict[tuple[tuple[str, Any], ...], float] = {}

    def labels(self, **kwargs: Any) -> _StubCounterChild:
        key = tuple(sorted(kwargs.items()))
        return _StubCounterChild(self.values, key)

    def value_for(self, **kwargs: Any) -> float:
        key = tuple(sorted(kwargs.items()))
        return self.values.get(key, 0.0)


class _StubJSONResponse:
    def __init__(self, content: Any, status_code: int = 200) -> None:
        self.content = content
        self.status_code = status_code


class _StubResponse:
    def __init__(self, content: bytes | str = b"", media_type: str = "", status_code: int = 200) -> None:
        self.content = content
        self.media_type = media_type
        self.status_code = status_code


class _StubFastAPI:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.routes: dict[tuple[str, str], Any] = {}

    def get(self, path: str):
        def decorator(fn: Any) -> Any:
            self.routes[("GET", path)] = fn
            return fn

        return decorator

    def post(self, path: str):
        def decorator(fn: Any) -> Any:
            self.routes[("POST", path)] = fn
            return fn

        return decorator


class _FakeRequest:
    def __init__(
        self,
        headers: dict[str, str] | None = None,
        json_body: Any = None,
        json_error: Exception | None = None,
    ) -> None:
        self.headers = {k.lower(): v for k, v in (headers or {}).items()}
        self._json_body = json_body
        self._json_error = json_error

    async def json(self) -> Any:
        if self._json_error is not None:
            raise self._json_error
        return self._json_body


class _FakeContainer:
    def __init__(
        self,
        *,
        wait_result: Any = None,
        wait_exc: BaseException | None = None,
        start_exc: BaseException | None = None,
        kill_exc: BaseException | None = None,
        stdout: bytes = b"",
        stderr: bytes = b"",
        attrs: dict[str, Any] | None = None,
    ) -> None:
        self.wait_result = {"StatusCode": 0} if wait_result is None else wait_result
        self.wait_exc = wait_exc
        self.start_exc = start_exc
        self.kill_exc = kill_exc
        self._stdout = stdout
        self._stderr = stderr
        self.attrs = attrs if attrs is not None else {
            "State": {"OOMKilled": False},
            "HostConfig": {"Runtime": "runc"},
        }
        self.started = False
        self.wait_timeout: Any = None
        self.killed = False
        self.reloaded = False
        self.removed_force: list[bool] = []

    def start(self) -> None:
        self.started = True
        if self.start_exc is not None:
            raise self.start_exc

    def wait(self, timeout: Any = None) -> Any:
        self.wait_timeout = timeout
        if self.wait_exc is not None:
            raise self.wait_exc
        return self.wait_result

    def kill(self) -> None:
        self.killed = True
        if self.kill_exc is not None:
            raise self.kill_exc

    def logs(self, stdout: bool = True, stderr: bool = True) -> bytes:
        if stdout and not stderr:
            return self._stdout
        if stderr and not stdout:
            return self._stderr
        return self._stdout + self._stderr

    def reload(self) -> None:
        self.reloaded = True

    def remove(self, force: bool = False) -> None:
        self.removed_force.append(force)


class _FakeContainersManager:
    def __init__(self, container: _FakeContainer) -> None:
        self._container = container
        self.created_specs: list[dict[str, Any]] = []

    def create(self, **kwargs: Any) -> _FakeContainer:
        self.created_specs.append(dict(kwargs))
        return self._container


class _FakeDockerClient:
    def __init__(
        self,
        *,
        info_dict: dict[str, Any] | None = None,
        container: _FakeContainer | None = None,
    ) -> None:
        self._info = info_dict if info_dict is not None else {
            "Runtimes": {"runc": {"path": "runc"}},
            "KernelVersion": "6.6.0-fake-linux",
        }
        self.container = container if container is not None else _FakeContainer()
        self.containers = _FakeContainersManager(self.container)

    def info(self) -> dict[str, Any]:
        return self._info


def _load_sandbox_app() -> types.ModuleType:
    """Import services/sandbox-runner/app.py with deterministic offline stubs."""
    fastapi_mod = types.ModuleType("fastapi")
    fastapi_mod.FastAPI = _StubFastAPI  # type: ignore[attr-defined]
    fastapi_mod.Request = object  # type: ignore[attr-defined]
    fastapi_mod.Response = _StubResponse  # type: ignore[attr-defined]

    fastapi_resp_mod = types.ModuleType("fastapi.responses")
    fastapi_resp_mod.JSONResponse = _StubJSONResponse  # type: ignore[attr-defined]

    prom_mod = types.ModuleType("prometheus_client")
    prom_mod.CONTENT_TYPE_LATEST = "text/plain; version=0.0.4; charset=utf-8"  # type: ignore[attr-defined]
    prom_mod.Counter = _StubCounter  # type: ignore[attr-defined]
    prom_mod.generate_latest = lambda: b"day28_sandbox_runs_total{outcome=\"ok\"} 0.0\n"  # type: ignore[attr-defined]

    stub_modules = {
        "fastapi": fastapi_mod,
        "fastapi.responses": fastapi_resp_mod,
        "prometheus_client": prom_mod,
    }

    spec = importlib.util.spec_from_file_location("sandbox_runner_app_test", APP_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    with mock.patch.dict(sys.modules, stub_modules):
        spec.loader.exec_module(module)
    return module


class TestSandboxStaticArtifacts(unittest.TestCase):
    """Static checks on Dockerfile, requirements.txt, and app.py syntax/contracts."""

    def test_dockerfile_matches_build_context_contract(self) -> None:
        self.assertTrue(DOCKERFILE_PATH.is_file(), "Dockerfile must exist")
        content = DOCKERFILE_PATH.read_text(encoding="utf-8")
        self.assertIn("FROM python:3.12-slim", content)
        self.assertIn("COPY sandbox-runner/requirements.txt ./requirements.txt", content)
        self.assertIn("RUN pip install --no-cache-dir -r requirements.txt", content)
        self.assertIn("COPY sandbox-runner/app.py ./app.py", content)
        self.assertIn("EXPOSE 8000", content)
        self.assertIn('CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]', content)

    def test_requirements_contains_required_packages(self) -> None:
        self.assertTrue(REQUIREMENTS_PATH.is_file(), "requirements.txt must exist")
        lines = [
            line.strip().lower()
            for line in REQUIREMENTS_PATH.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.strip().startswith("#")
        ]
        joined = "\n".join(lines)
        for pkg in ("fastapi", "uvicorn[standard]", "docker", "prometheus-client"):
            self.assertIn(pkg, joined, f"Missing dependency: {pkg}")

    def test_app_py_ast_and_key_symbols(self) -> None:
        self.assertTrue(APP_PATH.is_file(), "app.py must exist")
        source = APP_PATH.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(APP_PATH))
        compile(tree, str(APP_PATH), "exec")
        self.assertIn("hmac.compare_digest", source)
        self.assertIn("day28_sandbox_runs_total", source)
        self.assertIn("no-new-privileges:true", source)
        self.assertIn("65534:65534", source)


class TestSandboxAuthAndValidation(unittest.TestCase):
    """Tests constant-time bearer auth and code length validation."""

    def setUp(self) -> None:
        self.mod = _load_sandbox_app()

    def test_verify_sandbox_bearer_constant_time(self) -> None:
        secret = "test-sandbox-secret-token-123"
        self.assertTrue(self.mod.verify_sandbox_bearer(f"Bearer {secret}", secret))
        self.assertTrue(self.mod.verify_sandbox_bearer(f"bearer {secret}", secret))
        self.assertFalse(self.mod.verify_sandbox_bearer(None, secret))
        self.assertFalse(self.mod.verify_sandbox_bearer("", secret))
        self.assertFalse(self.mod.verify_sandbox_bearer("Bearer ", secret))
        self.assertFalse(self.mod.verify_sandbox_bearer(f"Basic {secret}", secret))
        self.assertFalse(self.mod.verify_sandbox_bearer(f"Bearer {secret}x", secret))
        self.assertFalse(self.mod.verify_sandbox_bearer("Bearer wrong", secret))
        # Fail-closed when expected token is empty/unset
        self.assertFalse(self.mod.verify_sandbox_bearer("Bearer anything", ""))

    def test_validate_code_length_and_type(self) -> None:
        # Rejected inputs
        with self.assertRaises(ValueError):
            self.mod.validate_code("")
        with self.assertRaises(ValueError):
            self.mod.validate_code("a" * 8001)
        for bad_val in (None, 123, ["print(1)"], {"code": "1"}):
            with self.assertRaises(ValueError):
                self.mod.validate_code(bad_val)

        # Accepted boundary inputs
        self.assertEqual(self.mod.validate_code("1"), "1")
        max_code = "a" * 8000
        self.assertEqual(self.mod.validate_code(max_code), max_code)

    def test_endpoints_auth_and_validation_responses(self) -> None:
        # Public /health and /metrics
        self.assertEqual(self.mod.health(), {"status": "ok", "service": "sandbox-runner"})
        metrics_resp = self.mod.metrics()
        self.assertIn(b"day28_sandbox_runs_total", metrics_resp.content)

        with mock.patch.dict(os.environ, {"SANDBOX_TOKEN": "s3cr3t-token"}, clear=False):
            # Missing / wrong bearer on /probe -> 401
            resp = asyncio.run(self.mod.probe(_FakeRequest(headers={})))
            self.assertEqual(resp.status_code, 401)
            resp = asyncio.run(self.mod.probe(_FakeRequest(headers={"Authorization": "Bearer nope"})))
            self.assertEqual(resp.status_code, 401)

            # Missing / wrong bearer on /run -> 401
            resp = asyncio.run(self.mod.run_code(_FakeRequest(headers={}, json_body={"code": "print(1)"})))
            self.assertEqual(resp.status_code, 401)
            resp = asyncio.run(
                self.mod.run_code(_FakeRequest(headers={"Authorization": "Bearer wrong"}, json_body={"code": "print(1)"}))
            )
            self.assertEqual(resp.status_code, 401)

            # Validation errors -> 422
            auth_headers = {"Authorization": "Bearer s3cr3t-token"}
            for bad_body in ({"code": ""}, {"code": "x" * 8001}, {"code": 42}, {}, "not-a-dict"):
                resp = asyncio.run(self.mod.run_code(_FakeRequest(headers=auth_headers, json_body=bad_body)))
                self.assertEqual(resp.status_code, 422, f"Expected 422 for body={bad_body!r}")

            resp = asyncio.run(
                self.mod.run_code(_FakeRequest(headers=auth_headers, json_error=ValueError("bad json")))
            )
            self.assertEqual(resp.status_code, 422)


class TestContainerSpecHardening(unittest.TestCase):
    """Tests every security hardening flag in build_container_spec."""

    def setUp(self) -> None:
        self.mod = _load_sandbox_app()

    def test_build_container_spec_hardening_flags(self) -> None:
        code = "print(sum(range(10)))"
        spec = self.mod.build_container_spec(
            code=code,
            image="python:3.12-slim",
            runtime="runsc",
            mem_limit="128m",
            pids_limit=64,
            nano_cpus=500_000_000,
        )

        self.assertEqual(spec["image"], "python:3.12-slim")
        self.assertEqual(spec["command"], ["python", "-I", "-c", code])
        self.assertEqual(spec["network_mode"], "none")
        self.assertIs(spec["read_only"], True)
        self.assertEqual(spec["cap_drop"], ["ALL"])
        self.assertEqual(spec["security_opt"], ["no-new-privileges:true"])
        self.assertEqual(spec["user"], "65534:65534")
        self.assertEqual(spec["pids_limit"], 64)
        self.assertEqual(spec["mem_limit"], "128m")
        self.assertEqual(spec["memswap_limit"], spec["mem_limit"])
        self.assertEqual(spec["nano_cpus"], 500_000_000)
        self.assertIn("/tmp", spec["tmpfs"])
        self.assertIn("noexec", spec["tmpfs"]["/tmp"])
        self.assertIn("nosuid", spec["tmpfs"]["/tmp"])
        self.assertEqual(spec["tmpfs"]["/tmp"], "rw,noexec,nosuid,size=16m")
        self.assertIs(spec["detach"], True)
        self.assertIs(spec["stdin_open"], False)
        self.assertIs(spec["tty"], False)
        self.assertEqual(spec["runtime"], "runsc")
        self.assertEqual(
            spec["environment"],
            {
                "PYTHONDONTWRITEBYTECODE": "1",
                "PYTHONUNBUFFERED": "1",
                "HOME": "/tmp",
            },
        )
        # Ensure dangerous options are never present
        for forbidden in ("volumes", "mounts", "privileged", "ports"):
            self.assertNotIn(forbidden, spec)

    def test_build_container_spec_omits_empty_runtime(self) -> None:
        spec_none = self.mod.build_container_spec(code="print(1)", runtime=None)
        spec_empty = self.mod.build_container_spec(code="print(1)", runtime="")
        self.assertNotIn("runtime", spec_none)
        self.assertNotIn("runtime", spec_empty)


class TestRuntimeDetectionAndProbe(unittest.TestCase):
    """Tests runsc vs runc detection and /probe behavior."""

    def setUp(self) -> None:
        self.mod = _load_sandbox_app()

    def test_detect_runtime_prefers_runsc(self) -> None:
        client_gvisor = _FakeDockerClient(
            info_dict={"Runtimes": {"runc": {}, "runsc": {"path": "/usr/bin/runsc"}}}
        )
        self.assertEqual(self.mod.detect_runtime(client_gvisor), "runsc")

    def test_detect_runtime_falls_back_to_runc(self) -> None:
        client_runc = _FakeDockerClient(info_dict={"Runtimes": {"runc": {}}})
        self.assertEqual(self.mod.detect_runtime(client_runc), "runc")

        client_empty = _FakeDockerClient(info_dict={})
        self.assertEqual(self.mod.detect_runtime(client_empty), "runc")

    def test_probe_sandbox_runs_container_and_cleans_up(self) -> None:
        container = _FakeContainer(
            wait_result={"StatusCode": 0},
            stdout=b"4.4.0-gvisor\n",
            attrs={"State": {"OOMKilled": False}, "HostConfig": {"Runtime": "runsc"}},
        )
        client = _FakeDockerClient(
            info_dict={"Runtimes": {"runc": {}, "runsc": {}}, "KernelVersion": "6.6.0-host"},
            container=container,
        )

        res = self.mod.probe_sandbox(client)
        self.assertEqual(res, {"kernel": "4.4.0-gvisor", "runtime": "runsc"})
        self.assertEqual(container.removed_force, [True])
        # Probe should not pollute user run metrics
        self.assertEqual(self.mod.SANDBOX_RUNS_TOTAL.value_for(outcome="ok"), 0.0)


class TestSandboxExecutionPaths(unittest.TestCase):
    """Tests mocked normal, error, OOM, timeout, and caller-override-resistance execution paths."""

    def setUp(self) -> None:
        self.mod = _load_sandbox_app()

    def test_execute_ok_truncates_output_and_removes_container(self) -> None:
        long_stdout = ("A" * 5000).encode("utf-8")
        long_stderr = ("E" * 3000).encode("utf-8")
        container = _FakeContainer(
            wait_result={"StatusCode": 0},
            stdout=long_stdout,
            stderr=long_stderr,
            attrs={"State": {"OOMKilled": False}, "HostConfig": {"Runtime": "runc"}},
        )
        client = _FakeDockerClient(
            info_dict={"Runtimes": {"runc": {}}},
            container=container,
        )

        result = self.mod.execute_in_sandbox(client, "print('ok')")

        self.assertEqual(result["exit_code"], 0)
        self.assertIs(result["timed_out"], False)
        self.assertIs(result["oom_killed"], False)
        self.assertEqual(result["runtime"], "runc")
        self.assertEqual(len(result["stdout"]), 4000)
        self.assertEqual(len(result["stderr"]), 2000)
        self.assertIsInstance(result["seconds"], float)
        self.assertGreaterEqual(result["seconds"], 0.0)
        self.assertTrue(container.started)
        self.assertFalse(container.killed)
        self.assertTrue(container.reloaded)
        self.assertEqual(container.removed_force, [True])
        self.assertEqual(self.mod.SANDBOX_RUNS_TOTAL.value_for(outcome="ok"), 1.0)
        self.assertEqual(self.mod.SANDBOX_RUNS_TOTAL.value_for(outcome="error"), 0.0)
        self.assertEqual(self.mod.SANDBOX_RUNS_TOTAL.value_for(outcome="timeout"), 0.0)

    def test_execute_nonzero_exit_records_error_and_oom(self) -> None:
        container = _FakeContainer(
            wait_result={"StatusCode": 1},
            stdout=b"",
            stderr=b"OSError: Network is unreachable\n",
            attrs={"State": {"OOMKilled": True}, "HostConfig": {"Runtime": "runc"}},
        )
        client = _FakeDockerClient(container=container)

        result = self.mod.execute_in_sandbox(client, "raise SystemExit(1)")

        self.assertEqual(result["exit_code"], 1)
        self.assertIs(result["timed_out"], False)
        self.assertIs(result["oom_killed"], True)
        self.assertIn("Network is unreachable", result["stderr"])
        self.assertEqual(container.removed_force, [True])
        self.assertEqual(self.mod.SANDBOX_RUNS_TOTAL.value_for(outcome="error"), 1.0)
        self.assertEqual(self.mod.SANDBOX_RUNS_TOTAL.value_for(outcome="ok"), 0.0)

    def test_execute_timeout_kills_and_removes_container(self) -> None:
        class ReadTimeout(Exception):
            pass

        container = _FakeContainer(
            wait_exc=ReadTimeout("timed out waiting for container"),
            kill_exc=RuntimeError("already exited"),  # ignored gracefully
            stdout=b"partial output",
            stderr=b"",
            attrs={"State": {"OOMKilled": False}, "HostConfig": {"Runtime": "runsc"}},
        )
        client = _FakeDockerClient(
            info_dict={"Runtimes": {"runsc": {}, "runc": {}}},
            container=container,
        )

        result = self.mod.execute_in_sandbox(client, "while True: pass", timeout_seconds=2.0)

        self.assertEqual(result["exit_code"], 137)
        self.assertIs(result["timed_out"], True)
        self.assertEqual(result["stdout"], "partial output")
        self.assertEqual(result["runtime"], "runsc")
        self.assertEqual(container.wait_timeout, 2.0)
        self.assertTrue(container.killed)
        self.assertEqual(container.removed_force, [True])
        self.assertEqual(self.mod.SANDBOX_RUNS_TOTAL.value_for(outcome="timeout"), 1.0)

    def test_execute_timeout_with_stdlib_timeout_error(self) -> None:
        container = _FakeContainer(wait_exc=TimeoutError("deadline exceeded"))
        client = _FakeDockerClient(container=container)

        result = self.mod.execute_in_sandbox(client, "import time; time.sleep(99)")
        self.assertEqual(result["exit_code"], 137)
        self.assertIs(result["timed_out"], True)
        self.assertTrue(container.killed)
        self.assertEqual(container.removed_force, [True])
        self.assertEqual(self.mod.SANDBOX_RUNS_TOTAL.value_for(outcome="timeout"), 1.0)

    def test_container_removed_even_if_start_raises(self) -> None:
        container = _FakeContainer(start_exc=RuntimeError("docker daemon error"))
        client = _FakeDockerClient(container=container)

        with self.assertRaises(RuntimeError):
            self.mod.execute_in_sandbox(client, "print(1)")

        self.assertEqual(container.removed_force, [True])

    def test_run_endpoint_ignores_caller_image_mount_network_overrides(self) -> None:
        container = _FakeContainer(
            wait_result={"StatusCode": 0},
            stdout=b"42\n",
            attrs={"State": {"OOMKilled": False}, "HostConfig": {"Runtime": "runc"}},
        )
        client = _FakeDockerClient(container=container)

        env_patch = {
            "SANDBOX_TOKEN": "tok-123",
            "SANDBOX_IMAGE": "python:3.12-slim",
        }
        malicious_body = {
            "code": "print(42)",
            "image": "alpine:latest",
            "network_mode": "host",
            "mounts": ["/:/host"],
            "volumes": {"/": {"bind": "/host", "mode": "rw"}},
            "runtime": "privileged-rt",
        }
        req = _FakeRequest(
            headers={"Authorization": "Bearer tok-123"},
            json_body=malicious_body,
        )

        with mock.patch.dict(os.environ, env_patch, clear=False), mock.patch.object(
            self.mod, "get_docker_client", return_value=client
        ):
            result = asyncio.run(self.mod.run_code(req))

        self.assertEqual(result["exit_code"], 0)
        self.assertEqual(result["stdout"], "42\n")
        self.assertEqual(len(client.containers.created_specs), 1)
        created_spec = client.containers.created_specs[0]
        self.assertEqual(created_spec["image"], "python:3.12-slim")
        self.assertEqual(created_spec["network_mode"], "none")
        self.assertNotIn("mounts", created_spec)
        self.assertNotIn("volumes", created_spec)
        self.assertEqual(created_spec["runtime"], "runc")


if __name__ == "__main__":
    unittest.main()

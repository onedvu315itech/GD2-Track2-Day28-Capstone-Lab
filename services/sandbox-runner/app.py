"""Hardened ephemeral Python sandbox-runner service for Capstone Day 28 (vin-day28)."""

from __future__ import annotations

import asyncio
import hmac
import logging
import os
import platform
import time
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

try:  # Optional on Windows host when running offline unit tests
    import docker  # type: ignore[import-untyped]
except ImportError:  # pragma: no cover - installed in container image
    docker = None  # type: ignore[assignment]

try:  # Pulled in by docker SDK inside container image
    import requests  # type: ignore[import-untyped]

    _REQUESTS_TIMEOUT_EXCEPTIONS: tuple[type[BaseException], ...] = (
        requests.exceptions.ReadTimeout,
        requests.exceptions.ConnectionError,
    )
except ImportError:  # pragma: no cover - installed in container image
    _REQUESTS_TIMEOUT_EXCEPTIONS = ()

logger = logging.getLogger("sandbox-runner")

SERVICE_NAME = "sandbox-runner"
DEFAULT_SANDBOX_IMAGE = "python:3.12-slim"
DEFAULT_TIMEOUT_SECONDS = 10.0
DEFAULT_MEM_LIMIT = "128m"
DEFAULT_PIDS_LIMIT = 64
DEFAULT_NANO_CPUS = 500_000_000

MIN_CODE_LENGTH = 1
MAX_CODE_LENGTH = 8000
MAX_STDOUT_CHARS = 4000
MAX_STDERR_CHARS = 2000
TMPFS_MOUNT_OPTS = "rw,noexec,nosuid,size=16m"

_TIMEOUT_CLASS_NAMES = frozenset(
    {
        "TimeoutError",
        "ReadTimeout",
        "ReadTimeoutError",
        "ConnectTimeout",
        "ConnectionError",
    }
)

SANDBOX_RUNS_TOTAL = Counter(
    "day28_sandbox_runs_total",
    "Total sandbox-runner code executions by outcome",
    ["outcome"],
)
# Pre-initialize canonical labels so /metrics always exports the metric family.
SANDBOX_RUNS_TOTAL.labels(outcome="ok")
SANDBOX_RUNS_TOTAL.labels(outcome="error")
SANDBOX_RUNS_TOTAL.labels(outcome="timeout")


def get_sandbox_token() -> str:
    return os.environ.get("SANDBOX_TOKEN", "").strip()


def get_sandbox_image() -> str:
    return os.environ.get("SANDBOX_IMAGE", DEFAULT_SANDBOX_IMAGE).strip() or DEFAULT_SANDBOX_IMAGE


def get_sandbox_timeout_seconds() -> float:
    raw = os.environ.get("SANDBOX_TIMEOUT_SECONDS", str(int(DEFAULT_TIMEOUT_SECONDS))).strip()
    try:
        value = float(raw)
        return value if value > 0 else DEFAULT_TIMEOUT_SECONDS
    except ValueError:
        return DEFAULT_TIMEOUT_SECONDS


def get_sandbox_mem_limit() -> str:
    return os.environ.get("SANDBOX_MEM_LIMIT", DEFAULT_MEM_LIMIT).strip() or DEFAULT_MEM_LIMIT


def get_sandbox_pids_limit() -> int:
    raw = os.environ.get("SANDBOX_PIDS_LIMIT", str(DEFAULT_PIDS_LIMIT)).strip()
    try:
        value = int(raw)
        return value if value > 0 else DEFAULT_PIDS_LIMIT
    except ValueError:
        return DEFAULT_PIDS_LIMIT


def get_sandbox_nano_cpus() -> int:
    raw = os.environ.get("SANDBOX_NANO_CPUS", str(DEFAULT_NANO_CPUS)).strip()
    try:
        value = int(raw)
        return value if value > 0 else DEFAULT_NANO_CPUS
    except ValueError:
        return DEFAULT_NANO_CPUS


def verify_sandbox_bearer(auth_header: str | None, expected_token: str) -> bool:
    """Verify Authorization: Bearer <SANDBOX_TOKEN> with constant-time comparison."""
    if not expected_token or not auth_header:
        return False
    parts = auth_header.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return False
    provided = parts[1].strip()
    if not provided:
        return False
    return hmac.compare_digest(provided.encode("utf-8"), expected_token.encode("utf-8"))


def validate_code(code: Any) -> str:
    """Validate that `code` is a string with length in [1, 8000]."""
    if not isinstance(code, str):
        raise ValueError("Field 'code' must be a string.")
    if len(code) < MIN_CODE_LENGTH or len(code) > MAX_CODE_LENGTH:
        raise ValueError(
            f"Field 'code' length must be between {MIN_CODE_LENGTH} and {MAX_CODE_LENGTH} characters."
        )
    return code


def detect_runtime(client: Any) -> str:
    """Select gVisor (`runsc`) when advertised by Docker daemon, else `runc`."""
    info = client.info() or {}
    runtimes = info.get("Runtimes") or {}
    if isinstance(runtimes, dict) and "runsc" in runtimes:
        return "runsc"
    return "runc"


def build_container_spec(
    code: str,
    image: str = DEFAULT_SANDBOX_IMAGE,
    runtime: str | None = None,
    mem_limit: str = DEFAULT_MEM_LIMIT,
    pids_limit: int = DEFAULT_PIDS_LIMIT,
    nano_cpus: int = DEFAULT_NANO_CPUS,
) -> dict[str, Any]:
    """Build hardened Docker container creation kwargs (server-controlled only)."""
    spec: dict[str, Any] = {
        "image": image,
        "command": ["python", "-I", "-c", code],
        "network_mode": "none",
        "read_only": True,
        "cap_drop": ["ALL"],
        "security_opt": ["no-new-privileges:true"],
        "user": "65534:65534",
        "pids_limit": pids_limit,
        "mem_limit": mem_limit,
        "memswap_limit": mem_limit,
        "nano_cpus": nano_cpus,
        "tmpfs": {"/tmp": TMPFS_MOUNT_OPTS},
        "detach": True,
        "stdin_open": False,
        "tty": False,
        "environment": {
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONUNBUFFERED": "1",
            "HOME": "/tmp",
        },
    }
    if runtime and isinstance(runtime, str) and runtime.strip():
        spec["runtime"] = runtime.strip()
    return spec


def _is_timeout_exception(exc: BaseException) -> bool:
    if isinstance(exc, (TimeoutError, *_REQUESTS_TIMEOUT_EXCEPTIONS)):
        return True
    return exc.__class__.__name__ in _TIMEOUT_CLASS_NAMES


def _decode_and_truncate(raw: Any, limit: int) -> str:
    if raw is None:
        return ""
    if isinstance(raw, bytes):
        text = raw.decode("utf-8", errors="replace")
    else:
        text = str(raw)
    return text[:limit]


def _run_container(
    client: Any,
    code: str,
    *,
    image: str,
    timeout_seconds: float,
    mem_limit: str,
    pids_limit: int,
    nano_cpus: int,
    runtime: str,
) -> dict[str, Any]:
    """Execute code in a single hardened ephemeral container and always remove it."""
    spec = build_container_spec(
        code=code,
        image=image,
        runtime=runtime,
        mem_limit=mem_limit,
        pids_limit=pids_limit,
        nano_cpus=nano_cpus,
    )
    started = time.monotonic()
    container = client.containers.create(**spec)

    timed_out = False
    exit_code = -1
    stdout = ""
    stderr = ""
    oom_killed = False
    actual_runtime = runtime

    try:
        container.start()
        try:
            wait_result = container.wait(timeout=timeout_seconds)
            if isinstance(wait_result, dict):
                exit_code = int(wait_result.get("StatusCode", -1))
            else:
                exit_code = int(wait_result)
        except Exception as exc:
            if not _is_timeout_exception(exc):
                raise
            timed_out = True
            exit_code = 137
            try:
                container.kill()
            except Exception:
                # Container may have exited between timeout and kill().
                pass

        try:
            raw_stdout = container.logs(stdout=True, stderr=False)
            stdout = _decode_and_truncate(raw_stdout, MAX_STDOUT_CHARS)
        except Exception:
            stdout = ""

        try:
            raw_stderr = container.logs(stdout=False, stderr=True)
            stderr = _decode_and_truncate(raw_stderr, MAX_STDERR_CHARS)
        except Exception:
            stderr = ""

        try:
            container.reload()
        except Exception:
            pass

        attrs = getattr(container, "attrs", None) or {}
        if isinstance(attrs, dict):
            state = attrs.get("State") or {}
            host_config = attrs.get("HostConfig") or {}
            if isinstance(state, dict):
                oom_killed = bool(state.get("OOMKilled", False))
            if isinstance(host_config, dict):
                reported_rt = host_config.get("Runtime")
                if isinstance(reported_rt, str) and reported_rt.strip():
                    actual_runtime = reported_rt.strip()
    finally:
        try:
            container.remove(force=True)
        except Exception:
            logger.warning("Failed to remove sandbox container", exc_info=True)

    elapsed = max(0.0, time.monotonic() - started)
    return {
        "exit_code": exit_code,
        "timed_out": timed_out,
        "stdout": stdout,
        "stderr": stderr,
        "oom_killed": oom_killed,
        "runtime": actual_runtime,
        "seconds": round(elapsed, 3),
    }


def execute_in_sandbox(
    client: Any,
    code: str,
    *,
    image: str | None = None,
    timeout_seconds: float | None = None,
    mem_limit: str | None = None,
    pids_limit: int | None = None,
    nano_cpus: int | None = None,
    runtime: str | None = None,
) -> dict[str, Any]:
    """Validate, execute Python code in an ephemeral container, and record Prometheus metrics."""
    validated_code = validate_code(code)
    chosen_image = image if image is not None else get_sandbox_image()
    chosen_timeout = (
        timeout_seconds if timeout_seconds is not None else get_sandbox_timeout_seconds()
    )
    chosen_mem = mem_limit if mem_limit is not None else get_sandbox_mem_limit()
    chosen_pids = pids_limit if pids_limit is not None else get_sandbox_pids_limit()
    chosen_cpus = nano_cpus if nano_cpus is not None else get_sandbox_nano_cpus()
    chosen_runtime = runtime if runtime is not None else detect_runtime(client)

    result = _run_container(
        client,
        validated_code,
        image=chosen_image,
        timeout_seconds=chosen_timeout,
        mem_limit=chosen_mem,
        pids_limit=chosen_pids,
        nano_cpus=chosen_cpus,
        runtime=chosen_runtime,
    )
    outcome = "timeout" if result["timed_out"] else ("ok" if result["exit_code"] == 0 else "error")
    SANDBOX_RUNS_TOTAL.labels(outcome=outcome).inc()
    return result


def probe_sandbox(client: Any) -> dict[str, str]:
    """Detect sandbox runtime and kernel release (preferring a tiny sandbox container probe)."""
    runtime = detect_runtime(client)
    kernel = ""
    try:
        probe_res = _run_container(
            client,
            "import platform; print(platform.release())",
            image=get_sandbox_image(),
            timeout_seconds=min(get_sandbox_timeout_seconds(), 5.0),
            mem_limit=get_sandbox_mem_limit(),
            pids_limit=get_sandbox_pids_limit(),
            nano_cpus=get_sandbox_nano_cpus(),
            runtime=runtime,
        )
        if probe_res.get("exit_code") == 0 and probe_res.get("stdout", "").strip():
            kernel = probe_res["stdout"].strip().splitlines()[0].strip()
        if probe_res.get("runtime"):
            runtime = str(probe_res["runtime"])
    except Exception:
        kernel = ""

    if not kernel:
        try:
            info = client.info() or {}
            kernel = str(info.get("KernelVersion") or "").strip()
        except Exception:
            kernel = ""
    if not kernel:
        kernel = platform.release()

    return {"kernel": kernel, "runtime": runtime}


def get_docker_client() -> Any:
    """Create a Docker SDK client from the container environment."""
    if docker is None:
        raise RuntimeError("Docker SDK is not installed.")
    return docker.from_env()


def _require_bearer_auth(request: Request) -> JSONResponse | None:
    if not verify_sandbox_bearer(request.headers.get("authorization"), get_sandbox_token()):
        return JSONResponse(
            status_code=401,
            content={"detail": "Unauthorized: invalid or missing bearer token."},
        )
    return None


app = FastAPI(title="vin-day28 sandbox-runner", version="1.0.0")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": SERVICE_NAME}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe")
async def probe(request: Request) -> Any:
    auth_error = _require_bearer_auth(request)
    if auth_error is not None:
        return auth_error
    try:
        client = get_docker_client()
        return await asyncio.to_thread(probe_sandbox, client)
    except Exception as exc:
        logger.error("Sandbox probe failed: %s", exc)
        return JSONResponse(
            status_code=503,
            content={"detail": f"Sandbox daemon unavailable: {exc}"},
        )


@app.post("/run")
async def run_code(request: Request) -> Any:
    auth_error = _require_bearer_auth(request)
    if auth_error is not None:
        return auth_error

    try:
        payload = await request.json()
    except Exception:
        return JSONResponse(
            status_code=422,
            content={"detail": "Request body must be valid JSON."},
        )

    if not isinstance(payload, dict):
        return JSONResponse(
            status_code=422,
            content={"detail": "Request body must be a JSON object containing 'code'."},
        )

    try:
        code = validate_code(payload.get("code"))
    except ValueError as exc:
        return JSONResponse(status_code=422, content={"detail": str(exc)})

    try:
        client = get_docker_client()
        result = await asyncio.to_thread(execute_in_sandbox, client, code)
        return result
    except Exception as exc:
        logger.error("Sandbox execution failed: %s", exc)
        return JSONResponse(
            status_code=500,
            content={"detail": f"Sandbox execution error: {exc}"},
        )

#!/usr/bin/env python3
"""Wait for Docker Compose services (including one-shot init & external Qdrant probe)."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Callable, Iterable

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_TIMEOUT = 240.0
DEFAULT_INTERVAL = 3.0
DEFAULT_QDRANT_URL = "http://127.0.0.1:28107/readyz"
ONE_SHOT_SERVICES = frozenset({"minio-init", "register-cdc", "airflow-init"})
HEALTHCHECK_SERVICES = frozenset(
    {
        "postgres",
        "minio",
        "vllm-embedding",
        "litellm",
        "kafka",
        "connect",
        "pipeline",
        "airflow-webserver",
        "airflow-scheduler",
        "mcp-data",
        "mcp-knowledge",
        "mcp-actions",
        "research-agent",
        "sandbox-runner",
        "agent-api",
        "clickhouse",
        "redis",
        "langfuse-web",
        "langfuse-worker",
        "prometheus",
        "grafana",
    }
)


def parse_compose_ps(raw_output: str) -> list[dict[str, object]]:
    """Parse `docker compose ps --format json` output (NDJSON lines or JSON array)."""
    text = raw_output.strip()
    if not text:
        return []

    if text.startswith("["):
        parsed = json.loads(text)
        if not isinstance(parsed, list):
            raise ValueError("Expected JSON array from docker compose ps")
        return [item for item in parsed if isinstance(item, dict)]

    containers: list[dict[str, object]] = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        item = json.loads(stripped)
        if isinstance(item, dict):
            containers.append(item)
    return containers


def evaluate_compose_services(
    containers: list[dict[str, object]],
    one_shot_services: Iterable[str] = ONE_SHOT_SERVICES,
    healthcheck_services: Iterable[str] = HEALTHCHECK_SERVICES,
    expected_services: Iterable[str] | None = None,
) -> tuple[bool, list[str], list[tuple[str, str]]]:
    """Evaluate readiness of Compose containers.

    Returns (all_ready, pending_descriptions, failed_tuples).
    """
    one_shot_set = set(one_shot_services)
    health_set = set(healthcheck_services)

    by_service: dict[str, dict[str, object]] = {}
    for entry in containers:
        svc = str(entry.get("Service") or entry.get("Name") or "").strip()
        if svc:
            by_service[svc] = entry

    pending: list[str] = []
    failed: list[tuple[str, str]] = []

    if not by_service:
        if expected_services:
            pending.extend(f"{svc}:missing" for svc in expected_services)
        else:
            pending.append("compose:no-containers")
        return False, pending, failed

    if expected_services:
        for svc in expected_services:
            if svc not in by_service:
                pending.append(f"{svc}:missing")

    for svc, entry in by_service.items():
        state = str(entry.get("State") or "").strip().lower()
        health = str(entry.get("Health") or "").strip().lower()
        exit_code = entry.get("ExitCode")

        if svc in one_shot_set:
            if state == "exited":
                if exit_code == 0:
                    continue
                failed.append((svc, f"one-shot exited with ExitCode={exit_code}"))
            elif state in ("dead", "removing"):
                failed.append((svc, f"one-shot in unexpected state={state}"))
            else:
                pending.append(f"{svc}:{state or 'unknown'}")
            continue

        if state in ("exited", "dead"):
            failed.append((svc, f"service stopped unexpectedly (state={state}, ExitCode={exit_code})"))
            continue

        if svc in health_set or health != "":
            if state == "running" and health == "healthy":
                continue
            pending.append(f"{svc}:{state or 'unknown'}/{health or 'starting'}")
        else:
            if state == "running":
                continue
            pending.append(f"{svc}:{state or 'unknown'}")

    all_ready = (len(pending) == 0) and (len(failed) == 0)
    return all_ready, pending, failed


def probe_http_ready(
    url: str,
    timeout: float = 3.0,
    urlopen: Callable[..., object] = urllib.request.urlopen,
) -> bool:
    """Return True if GET url responds with HTTP 200."""
    req = urllib.request.Request(url, method="GET")
    try:
        with urlopen(req, timeout=timeout) as resp:  # type: ignore[attr-defined]
            status = getattr(resp, "status", None)
            if status is None and hasattr(resp, "getcode"):
                status = resp.getcode()
            return status == 200
    except (urllib.error.URLError, urllib.error.HTTPError, OSError, TimeoutError):
        return False


def _run_compose_ps(project_dir: Path, compose_file: Path | None = None) -> list[dict[str, object]]:
    cmd = ["docker", "compose"]
    if compose_file is not None:
        cmd.extend(["-f", str(compose_file)])
    cmd.extend(["ps", "-a", "--format", "json"])
    proc = subprocess.run(
        cmd,
        cwd=project_dir,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"docker compose ps failed ({proc.returncode}): {proc.stderr.strip()}")
    return parse_compose_ps(proc.stdout)


def _fetch_compose_logs(project_dir: Path, service: str, compose_file: Path | None = None) -> str:
    cmd = ["docker", "compose"]
    if compose_file is not None:
        cmd.extend(["-f", str(compose_file)])
    cmd.extend(["logs", "--tail", "50", service])
    proc = subprocess.run(
        cmd,
        cwd=project_dir,
        capture_output=True,
        text=True,
        check=False,
    )
    return (proc.stdout or proc.stderr or "").strip()


def wait_until_ready(
    timeout: float = DEFAULT_TIMEOUT,
    interval: float = DEFAULT_INTERVAL,
    qdrant_url: str | None = DEFAULT_QDRANT_URL,
    expected_services: Iterable[str] | None = None,
    ps_fn: Callable[[], list[dict[str, object]]] | None = None,
    logs_fn: Callable[[str], str] | None = None,
    probe_fn: Callable[[str], bool] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
    project_dir: Path = REPO_ROOT,
    compose_file: Path | None = None,
) -> dict[str, object]:
    """Poll until all services and Qdrant are ready, failing fast on crashed/failed containers."""
    if ps_fn is None:
        ps_fn = lambda: _run_compose_ps(project_dir, compose_file)
    if logs_fn is None:
        logs_fn = lambda svc: _fetch_compose_logs(project_dir, svc, compose_file)
    if probe_fn is None:
        probe_fn = lambda url: probe_http_ready(url, timeout=min(3.0, max(1.0, interval)))

    deadline = monotonic_fn() + timeout
    last_pending: list[str] = []

    while True:
        containers = ps_fn()
        all_ready, pending, failed = evaluate_compose_services(
            containers,
            expected_services=expected_services,
        )

        if failed:
            details: list[str] = []
            for svc, reason in failed:
                logs = logs_fn(svc)
                snippet = f"\n--- {svc} logs ---\n{logs}" if logs else ""
                details.append(f"{svc}: {reason}{snippet}")
            raise RuntimeError("Service failure detected:\n" + "\n".join(details))

        qdrant_ok = True
        if qdrant_url:
            qdrant_ok = probe_fn(qdrant_url)
            if not qdrant_ok:
                pending.append(f"qdrant:probe({qdrant_url})")

        if all_ready and qdrant_ok:
            return {
                "ready": True,
                "services": sorted(
                    str(c.get("Service") or c.get("Name") or "") for c in containers if c.get("Service") or c.get("Name")
                ),
                "qdrant_probed": bool(qdrant_url),
            }

        last_pending = pending
        now = monotonic_fn()
        if now >= deadline:
            raise TimeoutError(
                f"Timed out after {timeout:.0f}s waiting for services: {', '.join(last_pending)}"
            )

        sleep_fn(min(interval, max(0.0, deadline - now)))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Wait for Docker Compose CP1 services and Qdrant /readyz."
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help=f"Maximum wait time in seconds (default: {DEFAULT_TIMEOUT:.0f}).",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=DEFAULT_INTERVAL,
        help=f"Poll interval in seconds (default: {DEFAULT_INTERVAL:.0f}).",
    )
    parser.add_argument(
        "--qdrant-url",
        default=DEFAULT_QDRANT_URL,
        help=f"External Qdrant readiness URL (default: {DEFAULT_QDRANT_URL}).",
    )
    parser.add_argument(
        "--skip-qdrant-probe",
        action="store_true",
        help="Skip external Qdrant HTTP readiness probe.",
    )
    parser.add_argument(
        "--project-dir",
        type=Path,
        default=REPO_ROOT,
        help="Directory containing docker-compose.yml.",
    )
    parser.add_argument(
        "--compose-file",
        type=Path,
        default=None,
        help="Optional explicit path to docker-compose.yml.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    qdrant_url = None if args.skip_qdrant_probe else args.qdrant_url
    try:
        result = wait_until_ready(
            timeout=args.timeout,
            interval=args.interval,
            qdrant_url=qdrant_url,
            project_dir=args.project_dir,
            compose_file=args.compose_file,
        )
    except (RuntimeError, TimeoutError, ValueError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    services_str = ", ".join(result["services"]) if result["services"] else "none"
    print(f"All services ready ({services_str}).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

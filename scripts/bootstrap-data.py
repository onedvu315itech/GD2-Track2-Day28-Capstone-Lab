#!/usr/bin/env python3
"""Idempotent post-seed Lakehouse Gold & Qdrant Docs bootstrapper.

Runs at the end of `make up` right after `scripts/seed-db.py`.
Uses Python standard library only.

Checks:
1. GET http://127.0.0.1:28116/publication (Bearer PIPELINE_TOKEN) -> HTTP 200 with gold_version >= 1.
   If not yet populated, waits briefly for Debezium snapshot events to reach Kafka and
   triggers/waits for Airflow `dag_lakehouse_cdc` until Gold is published.
2. GET http://127.0.0.1:28107/collections/docs (api-key: QDRANT_API_KEY) -> HTTP 200 with points_count >= 40.
   If not yet populated, triggers/waits for Airflow `dag_documents_qdrant` until points_count >= 40.

If both are already populated, exits 0 immediately (< 1s, 100% idempotent).
"""

from __future__ import annotations

import argparse
import base64
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ENV_FILE = REPO_ROOT / ".env"
DEFAULT_PIPELINE_URL = "http://127.0.0.1:28116"
DEFAULT_AIRFLOW_URL = "http://127.0.0.1:28102"
DEFAULT_QDRANT_URL = "http://127.0.0.1:28107"
DEFAULT_MIN_DOCS = 40
DEFAULT_TIMEOUT = 300.0
DEFAULT_SNAPSHOT_WAIT = 5.0
DAG_CDC_ID = "dag_lakehouse_cdc"
DAG_DOCS_ID = "dag_documents_qdrant"


def parse_env_file(path: Path) -> dict[str, str]:
    """Parse KEY=VALUE pairs from an env file without printing secret values."""
    if not path.is_file():
        raise FileNotFoundError(f"Env file not found: {path}")
    values: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
            value = value[1:-1]
        if key:
            values[key] = value
    return values


def build_basic_auth_header(username: str, password: str) -> dict[str, str]:
    raw = f"{username}:{password}".encode("utf-8")
    encoded = base64.b64encode(raw).decode("ascii")
    return {"Authorization": f"Basic {encoded}"}


def sanitize_text(text: str, secrets: list[str]) -> str:
    cleaned = text
    for sec in sorted((s for s in secrets if s), key=len, reverse=True):
        cleaned = cleaned.replace(sec, "[REDACTED]")
    return cleaned


def http_request(
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
    json_body: dict[str, Any] | None = None,
    timeout: float = 30.0,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> tuple[int, str]:
    """Perform an HTTP request and return (status_code, body_text) without raising on 4xx/5xx."""
    req_headers = dict(headers or {})
    data: bytes | None = None
    if json_body is not None:
        req_headers.setdefault("Content-Type", "application/json")
        data = json.dumps(json_body).encode("utf-8")

    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urlopen(req, timeout=timeout) as resp:
            status = getattr(resp, "status", None)
            if status is None and hasattr(resp, "getcode"):
                status = resp.getcode()
            body = resp.read().decode("utf-8", errors="replace")
            return int(status), body
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        return int(exc.code), body


def _safe_json(body: str) -> dict[str, Any]:
    if not body.strip():
        return {}
    try:
        parsed = json.loads(body)
        return parsed if isinstance(parsed, dict) else {}
    except json.JSONDecodeError:
        return {}


def check_gold_publication(
    pipeline_url: str,
    pipeline_token: str,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> tuple[bool, int | None, str]:
    """Check GET /publication for HTTP 200 and gold_version >= 1."""
    url = f"{pipeline_url.rstrip('/')}/publication"
    headers = {"Authorization": f"Bearer {pipeline_token}"}
    status, body = http_request("GET", url, headers=headers, timeout=15.0, urlopen=urlopen)
    if status != 200:
        return False, None, f"HTTP {status}"
    data = _safe_json(body)
    raw_ver = data.get("gold_version")
    gold_ver: int | None = None
    if isinstance(raw_ver, int) and not isinstance(raw_ver, bool):
        gold_ver = raw_ver
    elif isinstance(raw_ver, str) and raw_ver.strip().isdigit():
        gold_ver = int(raw_ver.strip())
    if gold_ver is not None and gold_ver >= 1:
        return True, gold_ver, f"HTTP 200 gold_version={gold_ver}"
    return False, gold_ver, f"HTTP 200 invalid gold_version={raw_ver!r}"


def check_qdrant_docs(
    qdrant_url: str,
    qdrant_api_key: str,
    min_docs: int = DEFAULT_MIN_DOCS,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> tuple[bool, int, str]:
    """Check Qdrant GET /collections/docs for HTTP 200 and points_count >= min_docs."""
    url = f"{qdrant_url.rstrip('/')}/collections/docs"
    headers = {"api-key": qdrant_api_key}
    status, body = http_request("GET", url, headers=headers, timeout=15.0, urlopen=urlopen)
    if status != 200:
        return False, 0, f"HTTP {status}"
    data = _safe_json(body)
    result = data.get("result")
    count = 0
    if isinstance(result, dict):
        raw = result.get("points_count")
        if raw is None:
            raw = result.get("vectors_count")
        if isinstance(raw, int) and not isinstance(raw, bool):
            count = raw
        elif isinstance(raw, str) and raw.strip().isdigit():
            count = int(raw.strip())
    ok = count >= min_docs
    return ok, count, f"HTTP 200 points_count={count} (min={min_docs})"


def wait_for_dag_registered(
    airflow_url: str,
    af_headers: dict[str, str],
    dag_id: str,
    timeout: float = 60.0,
    poll_interval: float = 2.0,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> bool:
    """Wait until Airflow REST API reports dag_id exists (HTTP 200)."""
    base = airflow_url.rstrip("/")
    deadline = time.monotonic() + timeout
    while True:
        try:
            st, _ = http_request("GET", f"{base}/api/v1/dags/{dag_id}", headers=af_headers, timeout=15.0, urlopen=urlopen)
            if st == 200:
                return True
        except Exception:
            pass
        if time.monotonic() >= deadline:
            return False
        sleep_fn(poll_interval)


def airflow_wait_no_active_runs(
    airflow_url: str,
    af_headers: dict[str, str],
    dag_id: str,
    timeout: float = 180.0,
    poll_interval: float = 2.0,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> bool:
    """Wait until no queued/running runs exist for dag_id."""
    base = airflow_url.rstrip("/")
    url = f"{base}/api/v1/dags/{dag_id}/dagRuns?order_by=-execution_date&limit=5"
    deadline = time.monotonic() + timeout
    while True:
        try:
            st, body = http_request("GET", url, headers=af_headers, timeout=15.0, urlopen=urlopen)
            if st == 200:
                runs = _safe_json(body).get("dag_runs") or []
                active = [
                    r for r in runs
                    if isinstance(r, dict) and str(r.get("state") or "").lower() in ("queued", "running")
                ]
                if not active:
                    return True
        except Exception:
            pass
        if time.monotonic() >= deadline:
            return False
        sleep_fn(poll_interval)


def airflow_trigger_and_wait(
    airflow_url: str,
    af_headers: dict[str, str],
    dag_id: str,
    run_prefix: str = "bootstrap",
    timeout: float = DEFAULT_TIMEOUT,
    poll_interval: float = 2.0,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> tuple[str | None, str, str]:
    """Unpause DAG, trigger a manual run via Airflow REST API, and wait for terminal state."""
    base = airflow_url.rstrip("/")
    http_request(
        "PATCH",
        f"{base}/api/v1/dags/{dag_id}",
        headers=af_headers,
        json_body={"is_paused": False},
        timeout=15.0,
        urlopen=urlopen,
    )

    run_id = f"{run_prefix}_{int(time.time() * 1000)}"
    trig_st, trig_body = http_request(
        "POST",
        f"{base}/api/v1/dags/{dag_id}/dagRuns",
        headers=af_headers,
        json_body={"dag_run_id": run_id},
        timeout=15.0,
        urlopen=urlopen,
    )
    if trig_st not in (200, 201):
        return None, "trigger_error", f"POST dagRuns returned HTTP {trig_st}: {trig_body[:240]}"

    trig_json = _safe_json(trig_body)
    run_id = str(trig_json.get("dag_run_id") or run_id)
    encoded_run_id = urllib.parse.quote(run_id, safe="")

    deadline = time.monotonic() + timeout
    last_state = "queued"
    while True:
        st, body = http_request(
            "GET",
            f"{base}/api/v1/dags/{dag_id}/dagRuns/{encoded_run_id}",
            headers=af_headers,
            timeout=15.0,
            urlopen=urlopen,
        )
        if st == 200:
            last_state = str(_safe_json(body).get("state") or "").lower()
            if last_state in ("success", "failed"):
                return run_id, last_state, f"dag_run_id={run_id} state={last_state}"
        if time.monotonic() >= deadline:
            break
        sleep_fn(poll_interval)

    return run_id, "timeout", f"dag_run_id={run_id} timed out after {timeout:.0f}s (last_state={last_state})"


def bootstrap_data(
    env_vals: dict[str, str],
    pipeline_url: str = DEFAULT_PIPELINE_URL,
    airflow_url: str = DEFAULT_AIRFLOW_URL,
    qdrant_url: str = DEFAULT_QDRANT_URL,
    min_docs: int = DEFAULT_MIN_DOCS,
    timeout: float = DEFAULT_TIMEOUT,
    snapshot_wait: float = DEFAULT_SNAPSHOT_WAIT,
    poll_interval: float = 2.0,
    max_cdc_attempts: int = 3,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Idempotently ensure Gold publication and Qdrant `docs` collection are populated."""
    pipeline_token = env_vals.get("PIPELINE_TOKEN", "").strip()
    airflow_pw = env_vals.get("AIRFLOW_DB_PASSWORD", "").strip()
    qdrant_api_key = env_vals.get("QDRANT_API_KEY", "").strip()
    missing = [
        name
        for name, val in (
            ("PIPELINE_TOKEN", pipeline_token),
            ("AIRFLOW_DB_PASSWORD", airflow_pw),
            ("QDRANT_API_KEY", qdrant_api_key),
        )
        if not val
    ]
    if missing:
        raise ValueError(f"Missing required environment variable(s): {', '.join(missing)}")

    af_headers = build_basic_auth_header("admin", airflow_pw)

    # 1. Check Gold publication (fast path if already populated)
    gold_ok, gold_ver, gold_info = check_gold_publication(pipeline_url, pipeline_token, urlopen=urlopen)
    gold_triggered = False
    if not gold_ok:
        if snapshot_wait > 0:
            sleep_fn(snapshot_wait)
        if not wait_for_dag_registered(
            airflow_url, af_headers, DAG_CDC_ID, timeout=min(60.0, timeout), poll_interval=poll_interval,
            urlopen=urlopen, sleep_fn=sleep_fn,
        ):
            raise RuntimeError(f"Airflow DAG {DAG_CDC_ID!r} not registered within timeout")

        airflow_wait_no_active_runs(
            airflow_url, af_headers, DAG_CDC_ID, timeout=timeout, poll_interval=poll_interval,
            urlopen=urlopen, sleep_fn=sleep_fn,
        )
        gold_ok, gold_ver, gold_info = check_gold_publication(pipeline_url, pipeline_token, urlopen=urlopen)

        attempt = 0
        while not gold_ok and attempt < max_cdc_attempts:
            attempt += 1
            gold_triggered = True
            _, state, info = airflow_trigger_and_wait(
                airflow_url,
                af_headers,
                DAG_CDC_ID,
                run_prefix=f"bootstrap_cdc_{attempt}",
                timeout=timeout,
                poll_interval=poll_interval,
                urlopen=urlopen,
                sleep_fn=sleep_fn,
            )
            if state != "success":
                raise RuntimeError(f"Airflow {DAG_CDC_ID} failed during bootstrap: {info}")
            gold_ok, gold_ver, gold_info = check_gold_publication(pipeline_url, pipeline_token, urlopen=urlopen)
            if not gold_ok and attempt < max_cdc_attempts and snapshot_wait > 0:
                sleep_fn(snapshot_wait)

        if not gold_ok:
            raise RuntimeError(
                f"Gold publication still unavailable after {max_cdc_attempts} {DAG_CDC_ID} attempt(s): {gold_info}"
            )

    # 2. Check Qdrant `docs` collection (fast path if already populated)
    docs_ok, docs_count, docs_info = check_qdrant_docs(
        qdrant_url, qdrant_api_key, min_docs=min_docs, urlopen=urlopen
    )
    docs_triggered = False
    if not docs_ok:
        if not wait_for_dag_registered(
            airflow_url, af_headers, DAG_DOCS_ID, timeout=min(60.0, timeout), poll_interval=poll_interval,
            urlopen=urlopen, sleep_fn=sleep_fn,
        ):
            raise RuntimeError(f"Airflow DAG {DAG_DOCS_ID!r} not registered within timeout")

        airflow_wait_no_active_runs(
            airflow_url, af_headers, DAG_DOCS_ID, timeout=timeout, poll_interval=poll_interval,
            urlopen=urlopen, sleep_fn=sleep_fn,
        )
        docs_ok, docs_count, docs_info = check_qdrant_docs(
            qdrant_url, qdrant_api_key, min_docs=min_docs, urlopen=urlopen
        )

        if not docs_ok:
            docs_triggered = True
            _, state, info = airflow_trigger_and_wait(
                airflow_url,
                af_headers,
                DAG_DOCS_ID,
                run_prefix="bootstrap_docs",
                timeout=timeout,
                poll_interval=poll_interval,
                urlopen=urlopen,
                sleep_fn=sleep_fn,
            )
            if state != "success":
                raise RuntimeError(f"Airflow {DAG_DOCS_ID} failed during bootstrap: {info}")
            docs_ok, docs_count, docs_info = check_qdrant_docs(
                qdrant_url, qdrant_api_key, min_docs=min_docs, urlopen=urlopen
            )

        if not docs_ok:
            raise RuntimeError(f"Qdrant docs collection still below threshold after {DAG_DOCS_ID}: {docs_info}")

    return {
        "gold_version": gold_ver,
        "gold_triggered": gold_triggered,
        "docs_points_count": docs_count,
        "docs_triggered": docs_triggered,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Idempotently bootstrap Lakehouse Gold publication and Qdrant docs collection."
    )
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE, help="Path to .env file.")
    parser.add_argument("--pipeline-url", default=DEFAULT_PIPELINE_URL, help="Pipeline service base URL.")
    parser.add_argument("--airflow-url", default=DEFAULT_AIRFLOW_URL, help="Airflow webserver base URL.")
    parser.add_argument("--qdrant-url", default=DEFAULT_QDRANT_URL, help="Qdrant base URL.")
    parser.add_argument("--min-docs", type=int, default=DEFAULT_MIN_DOCS, help="Minimum Qdrant docs points count.")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help="Per-DAG wait timeout in seconds.")
    parser.add_argument(
        "--snapshot-wait",
        type=float,
        default=DEFAULT_SNAPSHOT_WAIT,
        help="Seconds to wait for Debezium snapshot to reach Kafka before triggering CDC DAG.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    t0 = time.monotonic()
    secrets: list[str] = []
    try:
        env_vals = parse_env_file(args.env_file)
        secrets = [
            env_vals.get("PIPELINE_TOKEN", ""),
            env_vals.get("AIRFLOW_DB_PASSWORD", ""),
            env_vals.get("QDRANT_API_KEY", ""),
        ]
        result = bootstrap_data(
            env_vals=env_vals,
            pipeline_url=args.pipeline_url,
            airflow_url=args.airflow_url,
            qdrant_url=args.qdrant_url,
            min_docs=args.min_docs,
            timeout=args.timeout,
            snapshot_wait=args.snapshot_wait,
        )
    except Exception as exc:
        safe_msg = sanitize_text(str(exc), secrets)
        print(f"ERROR: bootstrap-data failed: {safe_msg}", file=sys.stderr)
        return 1

    elapsed = time.monotonic() - t0
    gold_mode = "triggered" if result["gold_triggered"] else "already-ready"
    docs_mode = "triggered" if result["docs_triggered"] else "already-ready"
    print(
        f"Bootstrap data ready in {elapsed:.2f}s: "
        f"gold_version={result['gold_version']} ({gold_mode}), "
        f"qdrant.docs points_count={result['docs_points_count']} ({docs_mode})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

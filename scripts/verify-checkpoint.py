#!/usr/bin/env python3
"""Verify Checkpoint 1, 2 & 3 Infrastructure and write redacted evidence files."""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import hashlib
import hmac
import json
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ENV_FILE = REPO_ROOT / ".env"
DEFAULT_LLM_ENV_FILE = REPO_ROOT / ".llm.env"
DEFAULT_KEYS_FILE = REPO_ROOT / ".work" / "litellm-keys.env"
DEFAULT_EVIDENCE_FILE = REPO_ROOT / "evidence" / "cp1-core.txt"
DEFAULT_CP2_EVIDENCE_FILE = REPO_ROOT / "evidence" / "cp2-cdc.txt"
DEFAULT_CP3_EVIDENCE_FILE = REPO_ROOT / "evidence" / "cp3-lakehouse.txt"
DEFAULT_DOCS_FILE = REPO_ROOT / "data" / "documents.json"

MINIO_URL = "http://127.0.0.1:28103"
QDRANT_URL = "http://127.0.0.1:28107"
LITELLM_URL = "http://127.0.0.1:28108"
CONNECT_URL = "http://127.0.0.1:28115"
PIPELINE_URL = "http://127.0.0.1:28116"
AIRFLOW_URL = "http://127.0.0.1:28102"
CONNECTOR_NAME = "vin-day28-pg-cdc"
DAG_CDC_ID = "dag_lakehouse_cdc"
DAG_DOCS_ID = "dag_documents_qdrant"

EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()

REDACTION_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(Bearer\s+)[^\s\"']+"), r"\1[REDACTED]"),
    (re.compile(r"(Basic\s+)[A-Za-z0-9+/=]+"), r"\1[REDACTED]"),
    (re.compile(r"(api-key:\s*)[^\s\"']+", re.IGNORECASE), r"\1[REDACTED]"),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{8,}"), "[REDACTED]"),
    (re.compile(r"(postgresql://)[^:\s]+:[^@\s]+@"), r"\1[REDACTED]@"),
    (re.compile(r"(Credential=)[^/,\s]+"), r"\1[REDACTED]"),
    (re.compile(r"(Signature=)[0-9a-fA-F]+"), r"\1[REDACTED]"),
)


@dataclass
class CheckResult:
    name: str
    passed: bool
    details: list[str]


def parse_env_file(path: Path) -> dict[str, str]:
    """Parse KEY=VALUE entries from an env file."""
    if not path.is_file():
        return {}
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


def collect_secrets(
    env_files: tuple[Path, ...] = (DEFAULT_ENV_FILE, DEFAULT_LLM_ENV_FILE, DEFAULT_KEYS_FILE),
) -> list[str]:
    """Collect all non-empty values from secret env files, longest first."""
    secrets_set: set[str] = set()
    for path in env_files:
        for val in parse_env_file(path).values():
            cleaned = val.strip()
            if cleaned:
                secrets_set.add(cleaned)
    return sorted(secrets_set, key=len, reverse=True)


def redact_text(text: str, secret_literals: list[str]) -> str:
    """Replace all secret literals and credential patterns with [REDACTED]."""
    redacted = text
    for secret in secret_literals:
        if secret:
            redacted = redacted.replace(secret, "[REDACTED]")
    for pattern, replacement in REDACTION_PATTERNS:
        redacted = pattern.sub(replacement, redacted)
    return redacted


def assert_no_secrets_remain(text: str, secret_literals: list[str]) -> None:
    """Raise RuntimeError if any known secret literal still appears in text."""
    leaked_count = sum(1 for secret in secret_literals if secret and secret in text)
    if leaked_count > 0:
        raise RuntimeError(f"Secret redaction failed: {leaked_count} secret literal(s) remained in output")


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def build_s3_sigv4_headers(
    method: str,
    host: str,
    canonical_uri: str,
    access_key: str,
    secret_key: str,
    region: str = "us-east-1",
    service: str = "s3",
    now: dt.datetime | None = None,
    canonical_query: str = "",
) -> dict[str, str]:
    """Build AWS SigV4 authorization headers using Python stdlib only."""
    timestamp = now or dt.datetime.now(dt.timezone.utc)
    amz_date = timestamp.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = timestamp.strftime("%Y%m%d")

    canonical_headers = (
        f"host:{host}\n"
        f"x-amz-content-sha256:{EMPTY_SHA256}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join(
        [
            method.upper(),
            canonical_uri,
            canonical_query,
            canonical_headers,
            signed_headers,
            EMPTY_SHA256,
        ]
    )
    credential_scope = f"{date_stamp}/{region}/{service}/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )

    k_date = _hmac_sha256(f"AWS4{secret_key}".encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, service)
    k_signing = _hmac_sha256(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    authorization = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    return {
        "Host": host,
        "x-amz-content-sha256": EMPTY_SHA256,
        "x-amz-date": amz_date,
        "Authorization": authorization,
    }


def http_request(
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
    json_body: dict[str, Any] | None = None,
    timeout: float = 60.0,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> tuple[int, str]:
    """Perform an HTTP request and return (status_code, response_body_text) without raising on 4xx/5xx."""
    req_headers = dict(headers or {})
    data: bytes | None = None
    if json_body is not None:
        req_headers.setdefault("Content-Type", "application/json")
        data = json.dumps(json_body).encode("utf-8")

    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    attempts = 3 if method.upper() == "GET" else 1
    for attempt in range(attempts):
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
        except (OSError, urllib.error.URLError):
            if attempt + 1 >= attempts:
                raise
            time.sleep(1.0)
    raise RuntimeError("http_request exhausted retries")


def _run_compose_exec(
    args: list[str],
    env_vars: dict[str, str] | None = None,
    project_dir: Path = REPO_ROOT,
) -> subprocess.CompletedProcess[str]:
    cmd = ["docker", "compose", "exec", "-T"]
    for k, v in (env_vars or {}).items():
        cmd.extend(["-e", f"{k}={v}"])
    cmd.extend(args)
    return subprocess.run(
        cmd,
        cwd=project_dir,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )


def _psql_exec(
    user: str,
    password: str,
    database: str,
    sql: str,
    tuples_only: bool = True,
    host: str | None = "127.0.0.1",
) -> subprocess.CompletedProcess[str]:
    psql_args = ["postgres", "psql", "-v", "ON_ERROR_STOP=1"]
    if host:
        psql_args.extend(["-h", host])
    psql_args.extend(["-U", user, "-d", database])
    if tuples_only:
        psql_args.extend(["-At"])
    psql_args.extend(["-c", sql])
    return _run_compose_exec(psql_args, env_vars={"PGPASSWORD": password})


def check_postgres(env_vals: dict[str, str]) -> CheckResult:
    """Check 1: pg_isready, pgvector, wal_level, publication, tables, and RBAC grants."""
    details: list[str] = []
    ok = True

    pg_admin_pw = env_vals.get("PG_ADMIN_PASSWORD", "")
    cdc_pw = env_vals.get("CDC_PASSWORD", "")
    ingest_pw = env_vals.get("INGEST_DB_PASSWORD", "")
    app_pw = env_vals.get("APP_DB_PASSWORD", "")
    if not all([pg_admin_pw, cdc_pw, ingest_pw, app_pw]):
        return CheckResult(
            name="Check 1: Postgres health, schema, replication & RBAC",
            passed=False,
            details=["Missing Postgres passwords in .env"],
        )

    ready = _run_compose_exec(["postgres", "pg_isready", "-U", "postgres", "-d", "capstone"])
    details.append(f"pg_isready rc={ready.returncode}: {ready.stdout.strip() or ready.stderr.strip()}")
    if ready.returncode != 0:
        ok = False

    dx = _psql_exec("postgres", pg_admin_pw, "capstone", r"\dx", tuples_only=False)
    dx_out = dx.stdout.strip()
    has_vector = dx.returncode == 0 and "vector" in dx_out
    details.append(f"\\dx includes vector: {has_vector}")
    if not has_vector:
        ok = False
        details.append(f"\\dx output: {dx_out} {dx.stderr.strip()}")

    wal = _psql_exec("postgres", pg_admin_pw, "capstone", "SHOW wal_level;")
    wal_level = wal.stdout.strip()
    details.append(f"wal_level={wal_level}")
    if wal.returncode != 0 or wal_level != "logical":
        ok = False

    pub = _psql_exec(
        "postgres",
        pg_admin_pw,
        "capstone",
        "SELECT schemaname || '.' || tablename FROM pg_publication_tables "
        "WHERE pubname = 'day28_publication' ORDER BY schemaname, tablename;",
    )
    pub_tables = [line.strip() for line in pub.stdout.splitlines() if line.strip()]
    expected_pub = ["crm.accounts", "erp.credit_requests", "erp.orders"]
    details.append(f"day28_publication tables={pub_tables}")
    if pub.returncode != 0 or sorted(pub_tables) != sorted(expected_pub):
        ok = False

    serving_tbl = _psql_exec(
        "postgres",
        pg_admin_pw,
        "capstone",
        "SELECT to_regclass('serving.account_features');",
    )
    serving_exists = serving_tbl.returncode == 0 and serving_tbl.stdout.strip() == "serving.account_features"
    details.append(f"serving.account_features exists={serving_exists}")
    if not serving_exists:
        ok = False

    # Least-privilege RBAC tests over TCP (127.0.0.1) so scram-sha-256 passwords are verified.
    cdc_sel = _psql_exec("cdc", cdc_pw, "capstone", "SELECT COUNT(*) FROM crm.accounts;")
    cdc_ins = _psql_exec(
        "cdc",
        cdc_pw,
        "capstone",
        "INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd) "
        "VALUES ('rbac_probe', 'Probe', 'HN', 'sme', 'active', 0);",
    )
    cdc_ok = cdc_sel.returncode == 0 and cdc_ins.returncode != 0 and "permission denied" in cdc_ins.stderr.lower()
    details.append(
        f"RBAC cdc: select_crm_rc={cdc_sel.returncode} (count={cdc_sel.stdout.strip()}), "
        f"insert_crm_denied={cdc_ins.returncode != 0}"
    )
    if not cdc_ok:
        ok = False

    ingest_sel = _psql_exec("ingest", ingest_pw, "capstone", "SELECT COUNT(*) FROM serving.account_features;")
    ingest_wr = _psql_exec(
        "ingest",
        ingest_pw,
        "capstone",
        "BEGIN; INSERT INTO serving.account_features "
        "(account_id, display_name, region, segment, status, credit_vnd, gold_version) "
        "VALUES ('rbac_probe', 'Probe', 'HN', 'sme', 'active', 0, 1); ROLLBACK;",
    )
    ingest_crm = _psql_exec("ingest", ingest_pw, "capstone", "SELECT COUNT(*) FROM crm.accounts;")
    ingest_ok = (
        ingest_sel.returncode == 0
        and ingest_wr.returncode == 0
        and ingest_crm.returncode != 0
        and "permission denied" in ingest_crm.stderr.lower()
    )
    details.append(
        f"RBAC ingest: select_serving_rc={ingest_sel.returncode}, write_serving_rollback_rc={ingest_wr.returncode}, "
        f"select_crm_denied={ingest_crm.returncode != 0}"
    )
    if not ingest_ok:
        ok = False

    app_sel = _psql_exec(
        "agent_app",
        app_pw,
        "capstone",
        "SELECT (SELECT COUNT(*) FROM crm.accounts), "
        "(SELECT COUNT(*) FROM erp.orders), "
        "(SELECT COUNT(*) FROM serving.account_features);",
    )
    app_del = _psql_exec("agent_app", app_pw, "capstone", "DELETE FROM erp.credit_requests;")
    app_upd = _psql_exec("agent_app", app_pw, "capstone", "UPDATE erp.credit_requests SET reason = 'x';")
    app_privs = _psql_exec(
        "agent_app",
        app_pw,
        "capstone",
        "SELECT has_table_privilege('agent_app', 'erp.credit_requests', 'INSERT'), "
        "has_table_privilege('agent_app', 'erp.credit_requests', 'DELETE'), "
        "has_table_privilege('agent_app', 'crm.accounts', 'INSERT');",
    )
    app_ok = (
        app_sel.returncode == 0
        and app_del.returncode != 0
        and "permission denied" in app_del.stderr.lower()
        and app_upd.returncode != 0
        and "permission denied" in app_upd.stderr.lower()
        and app_privs.returncode == 0
        and app_privs.stdout.strip() == "t|f|f"
    )
    details.append(
        f"RBAC agent_app: select_all_rc={app_sel.returncode}, delete_credit_req_denied={app_del.returncode != 0}, "
        f"update_credit_req_denied={app_upd.returncode != 0}, privs(ins_cr,del_cr,ins_crm)={app_privs.stdout.strip()}"
    )
    if not app_ok:
        ok = False

    return CheckResult(
        name="Check 1: Postgres health, schema, replication & RBAC",
        passed=ok,
        details=details,
    )


def check_minio(env_vals: dict[str, str], minio_url: str = MINIO_URL) -> CheckResult:
    """Check 2: MinIO buckets lake, artifacts, langfuse exist via S3 SigV4 GET /."""
    secret_key = env_vals.get("MINIO_ROOT_PASSWORD", "")
    if not secret_key:
        return CheckResult(
            name="Check 2: MinIO buckets (lake, artifacts, langfuse)",
            passed=False,
            details=["Missing MINIO_ROOT_PASSWORD in .env"],
        )

    host = minio_url.replace("http://", "").replace("https://", "").split("/", 1)[0]
    headers = build_s3_sigv4_headers(
        method="GET",
        host=host,
        canonical_uri="/",
        access_key="minioadmin",
        secret_key=secret_key,
    )
    status, body = http_request("GET", f"{minio_url.rstrip('/')}/", headers=headers, timeout=15.0)
    if status != 200:
        return CheckResult(
            name="Check 2: MinIO buckets (lake, artifacts, langfuse)",
            passed=False,
            details=[f"GET {minio_url}/ returned HTTP {status}: {body[:300]}"],
        )

    root = ET.fromstring(body)
    buckets = sorted(elem.text.strip() for elem in root.findall(".//{*}Bucket/{*}Name") if elem.text)
    required = ["artifacts", "lake", "langfuse"]
    missing = [b for b in required if b not in buckets]
    passed = len(missing) == 0
    return CheckResult(
        name="Check 2: MinIO buckets (lake, artifacts, langfuse)",
        passed=passed,
        details=[f"HTTP 200; buckets={buckets}; missing={missing}"],
    )


def check_qdrant(env_vals: dict[str, str], qdrant_url: str = QDRANT_URL) -> CheckResult:
    """Check 3: Qdrant /collections returns 401 without api-key and 200 with api-key."""
    api_key = env_vals.get("QDRANT_API_KEY", "")
    if not api_key:
        return CheckResult(
            name="Check 3: Qdrant API key authentication",
            passed=False,
            details=["Missing QDRANT_API_KEY in .env"],
        )

    unauth_status, unauth_body = http_request("GET", f"{qdrant_url.rstrip('/')}/collections", timeout=15.0)
    auth_status, auth_body = http_request(
        "GET",
        f"{qdrant_url.rstrip('/')}/collections",
        headers={"api-key": api_key},
        timeout=15.0,
    )
    passed = unauth_status == 401 and auth_status == 200
    return CheckResult(
        name="Check 3: Qdrant API key authentication",
        passed=passed,
        details=[
            f"GET /collections without api-key -> HTTP {unauth_status} ({unauth_body[:120].strip()})",
            f"GET /collections with api-key -> HTTP {auth_status} ({auth_body[:200].strip()})",
        ],
    )


def check_litellm_auth(litellm_url: str = LITELLM_URL) -> CheckResult:
    """Check 4: LiteLLM /health/liveliness returns 200 and invalid bearer key returns 401."""
    live_status, live_body = http_request("GET", f"{litellm_url.rstrip('/')}/health/liveliness", timeout=15.0)
    invalid_status, invalid_body = http_request(
        "GET",
        f"{litellm_url.rstrip('/')}/v1/models",
        headers={"Authorization": "Bearer invalid-test-key"},
        timeout=15.0,
    )
    passed = live_status == 200 and invalid_status == 401
    return CheckResult(
        name="Check 4: LiteLLM liveliness & invalid-key rejection",
        passed=passed,
        details=[
            f"GET /health/liveliness -> HTTP {live_status} ({live_body[:120].strip()})",
            f"GET /v1/models (invalid key) -> HTTP {invalid_status} ({invalid_body[:160].strip()})",
        ],
    )


def check_litellm_chat(keys_vals: dict[str, str], litellm_url: str = LITELLM_URL) -> CheckResult:
    """Check 5: POST /v1/chat/completions with model=llm returns valid Vietnamese response."""
    api_key = keys_vals.get("LITELLM_KEY_AGENT_API", "")
    if not api_key:
        return CheckResult(
            name="Check 5: LiteLLM llm Vietnamese chat completion",
            passed=False,
            details=["Missing LITELLM_KEY_AGENT_API in .work/litellm-keys.env"],
        )

    prompt = "Hãy giải thích ngắn gọn bằng tiếng Việt (1 câu): hạn mức tín dụng doanh nghiệp là gì?"
    status, body = http_request(
        "POST",
        f"{litellm_url.rstrip('/')}/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json_body={
            "model": "llm",
            "messages": [{"role": "user", "content": prompt}],
            "max_tokens": 256,
        },
        timeout=60.0,
    )
    content = ""
    if status == 200:
        parsed = json.loads(body)
        choices = parsed.get("choices") or []
        if choices and isinstance(choices[0], dict):
            msg = choices[0].get("message") or {}
            content = str(msg.get("content") or "").strip()

    passed = status == 200 and len(content) > 0
    return CheckResult(
        name="Check 5: LiteLLM llm Vietnamese chat completion",
        passed=passed,
        details=[
            f"POST /v1/chat/completions (model=llm, max_tokens=256) -> HTTP {status}",
            f"Prompt: {prompt}",
            f"Response content: {content or body[:300]}",
        ],
    )


def check_litellm_embed(keys_vals: dict[str, str], litellm_url: str = LITELLM_URL) -> CheckResult:
    """Check 6: POST /v1/embeddings with model=embed returns a 384-dim vector."""
    api_key = keys_vals.get("LITELLM_KEY_PIPELINE") or keys_vals.get("LITELLM_KEY_AGENT_API", "")
    if not api_key:
        return CheckResult(
            name="Check 6: LiteLLM embed 384-dim vector",
            passed=False,
            details=["Missing LITELLM_KEY_PIPELINE / LITELLM_KEY_AGENT_API in .work/litellm-keys.env"],
        )

    text_input = "Chính sách hạn mức tín dụng doanh nghiệp"
    status, body = http_request(
        "POST",
        f"{litellm_url.rstrip('/')}/v1/embeddings",
        headers={"Authorization": f"Bearer {api_key}"},
        json_body={"model": "embed", "input": text_input},
        timeout=60.0,
    )
    dim = 0
    sample_vals: list[float] = []
    if status == 200:
        parsed = json.loads(body)
        data = parsed.get("data") or []
        if data and isinstance(data[0], dict):
            emb = data[0].get("embedding") or []
            if isinstance(emb, list):
                dim = len(emb)
                sample_vals = [round(float(x), 6) for x in emb[:4]]

    passed = status == 200 and dim == 384
    return CheckResult(
        name="Check 6: LiteLLM embed 384-dim vector",
        passed=passed,
        details=[
            f"POST /v1/embeddings (model=embed) -> HTTP {status}",
            f"Input: {text_input}",
            f"Embedding dimension: {dim} (expected 384), first4={sample_vals}",
        ],
    )


def check_litellm_metrics(litellm_url: str = LITELLM_URL) -> CheckResult:
    """Check 7: GET /metrics/ returns 200 and contains litellm_ Prometheus metrics."""
    status, body = http_request("GET", f"{litellm_url.rstrip('/')}/metrics/", timeout=15.0)
    litellm_lines = [line for line in body.splitlines() if line.startswith("litellm_")]
    passed = status == 200 and "litellm_" in body
    return CheckResult(
        name="Check 7: LiteLLM Prometheus /metrics/",
        passed=passed,
        details=[
            f"GET /metrics/ -> HTTP {status}",
            f"Found {len(litellm_lines)} litellm_* metric sample lines; sample={litellm_lines[:3]}",
        ],
    )


def sha256_file(path: Path) -> str:
    """Compute hex SHA-256 checksum of a file."""
    hasher = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def parse_kafka_offsets(raw_output: str) -> dict[int, int]:
    """Parse `kafka-get-offsets.sh` output lines of form `topic:partition:offset`."""
    offsets: dict[int, int] = {}
    for raw_line in raw_output.splitlines():
        line = raw_line.strip()
        if not line or line.count(":") < 2:
            continue
        parts = line.rsplit(":", 2)
        if len(parts) != 3:
            continue
        _, part_str, off_str = parts
        if part_str.isdigit() and off_str.isdigit():
            offsets[int(part_str)] = int(off_str)
    return offsets


def parse_debezium_event(raw_line: str) -> dict[str, Any] | None:
    """Parse a JSON Debezium message line, unwrapping `payload` envelope if present."""
    text = raw_line.strip()
    if not text or not text.startswith("{"):
        return None
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict):
        return None
    if "op" not in parsed and isinstance(parsed.get("payload"), dict):
        return parsed["payload"]
    return parsed


def check_cp2_deterministic_generation(
    generate_script: Path = REPO_ROOT / "scripts" / "generate-data.py",
    seed: int = 42,
) -> CheckResult:
    """CP2 Check 1: Run generate-data.py --seed 42 twice and verify identical SHA-256 checksums."""
    name = "Check 1: Deterministic seed data generation (--seed 42)"
    if not generate_script.is_file():
        return CheckResult(name=name, passed=False, details=[f"Missing script: {generate_script}"])

    required_files = ("accounts.csv", "orders.csv", "credit_requests.csv", "documents.json")
    details: list[str] = []
    ok = True

    with tempfile.TemporaryDirectory(prefix="cp2-det-a-") as dir_a_str, tempfile.TemporaryDirectory(
        prefix="cp2-det-b-"
    ) as dir_b_str:
        dir_a = Path(dir_a_str)
        dir_b = Path(dir_b_str)

        for label, out_dir in (("run1", dir_a), ("run2", dir_b)):
            proc = subprocess.run(
                [
                    sys.executable,
                    str(generate_script),
                    "--seed",
                    str(seed),
                    "--output-dir",
                    str(out_dir),
                    "--docs-file",
                    str(out_dir / "documents.json"),
                ],
                cwd=REPO_ROOT,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                check=False,
            )
            if proc.returncode != 0:
                ok = False
                details.append(
                    f"{label} failed (rc={proc.returncode}): {(proc.stderr or proc.stdout).strip()[:300]}"
                )

        if ok:
            for fname in required_files:
                file_a = dir_a / fname
                file_b = dir_b / fname
                if not file_a.is_file() or not file_b.is_file():
                    ok = False
                    details.append(f"{fname}: missing in run1={file_a.is_file()} run2={file_b.is_file()}")
                    continue
                size_a = file_a.stat().st_size
                size_b = file_b.stat().st_size
                sha_a = sha256_file(file_a)
                sha_b = sha256_file(file_b)
                matched = size_a > 0 and sha_a == sha_b
                if not matched:
                    ok = False
                details.append(
                    f"{fname}: bytes={size_a}/{size_b} sha256={sha_a} match={matched}"
                )

    return CheckResult(name=name, passed=ok, details=details)


def check_cp2_postgres_and_docs(
    env_vals: dict[str, str],
    docs_file: Path = DEFAULT_DOCS_FILE,
) -> CheckResult:
    """CP2 Check 2: Verify Postgres seeded row counts and data/documents.json invariants."""
    name = "Check 2: Postgres seeded row counts & documents.json"
    details: list[str] = []
    ok = True

    pg_admin_pw = env_vals.get("PG_ADMIN_PASSWORD", "")
    if not pg_admin_pw:
        return CheckResult(name=name, passed=False, details=["Missing PG_ADMIN_PASSWORD in .env"])

    counts_proc = _psql_exec(
        "postgres",
        pg_admin_pw,
        "capstone",
        "SELECT (SELECT COUNT(*) FROM crm.accounts), "
        "(SELECT COUNT(*) FROM erp.orders), "
        "(SELECT COUNT(*) FROM erp.credit_requests);",
    )
    if counts_proc.returncode != 0:
        ok = False
        details.append(f"Postgres count query failed: {counts_proc.stderr.strip()[:250]}")
    else:
        parts = [p.strip() for p in counts_proc.stdout.strip().split("|")]
        if len(parts) != 3 or not all(p.isdigit() for p in parts):
            ok = False
            details.append(f"Unexpected count query output: {counts_proc.stdout.strip()!r}")
        else:
            accounts_cnt, orders_cnt, cr_cnt = (int(p) for p in parts)
            pg_ok = accounts_cnt >= 200 and orders_cnt >= 2000 and cr_cnt >= 300
            if not pg_ok:
                ok = False
            details.append(
                f"Postgres counts: crm.accounts={accounts_cnt} (>=200), "
                f"erp.orders={orders_cnt} (>=2000), erp.credit_requests={cr_cnt} (>=300)"
            )

    if not docs_file.is_file():
        ok = False
        details.append(f"Missing documents file: {docs_file}")
    else:
        try:
            parsed_docs = json.loads(docs_file.read_text(encoding="utf-8"))
            if isinstance(parsed_docs, list):
                docs = parsed_docs
            elif isinstance(parsed_docs, dict) and isinstance(parsed_docs.get("documents"), list):
                docs = parsed_docs["documents"]
            else:
                docs = []
                ok = False
                details.append("documents.json has unexpected JSON structure")

            doc_ids = {str(d.get("id", "")) for d in docs if isinstance(d, dict)}
            min_roles = {str(d.get("min_role", "")) for d in docs if isinstance(d, dict)}
            has_vendor_07 = "DOC-VENDOR-07" in doc_ids
            has_analyst = "analyst" in min_roles
            docs_ok = len(docs) >= 40 and has_vendor_07 and has_analyst
            if not docs_ok:
                ok = False
            details.append(
                f"documents.json: count={len(docs)} (>=40), "
                f"has_DOC-VENDOR-07={has_vendor_07}, has_min_role_analyst={has_analyst}, "
                f"roles={sorted(min_roles)}"
            )
        except Exception as exc:
            ok = False
            details.append(f"Failed to parse {docs_file}: {exc}")

    return CheckResult(name=name, passed=ok, details=details)


def check_cp2_debezium_status(
    connect_url: str = CONNECT_URL,
    connector_name: str = CONNECTOR_NAME,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> CheckResult:
    """CP2 Check 3: Verify Debezium connector and task 0 are RUNNING."""
    name = f"Check 3: Debezium connector ({connector_name}) RUNNING"
    url = f"{connect_url.rstrip('/')}/connectors/{connector_name}/status"
    try:
        status_code, body = http_request("GET", url, timeout=15.0, urlopen=urlopen)
    except Exception as exc:
        return CheckResult(name=name, passed=False, details=[f"GET {url} failed: {exc}"])

    if status_code != 200:
        return CheckResult(
            name=name,
            passed=False,
            details=[f"GET {url} returned HTTP {status_code}: {body[:250]}"],
        )

    try:
        data = json.loads(body)
    except json.JSONDecodeError as exc:
        return CheckResult(name=name, passed=False, details=[f"Invalid JSON from {url}: {exc}"])

    connector_state = str((data.get("connector") or {}).get("state") or "")
    tasks = data.get("tasks") or []
    task_states = [
        (t.get("id"), str(t.get("state") or ""))
        for t in tasks
        if isinstance(t, dict)
    ]
    running_tasks = [t for t in task_states if t[1] == "RUNNING"]
    passed = (
        connector_state == "RUNNING"
        and len(running_tasks) >= 1
        and len(running_tasks) == len(task_states)
    )
    return CheckResult(
        name=name,
        passed=passed,
        details=[
            f"GET /connectors/{connector_name}/status -> HTTP {status_code}",
            f"connector.state={connector_state}, tasks={task_states}",
        ],
    )


def check_cp2_kafka_topics_and_offsets() -> CheckResult:
    """CP2 Check 4: Verify Kafka vin.* topics exist with full snapshot message counts."""
    name = "Check 4: Kafka vin.* topics & initial snapshot offsets"
    details: list[str] = []
    ok = True

    topics_proc = _run_compose_exec(
        ["kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--list"]
    )
    if topics_proc.returncode != 0:
        return CheckResult(
            name=name,
            passed=False,
            details=[f"kafka-topics.sh --list failed: {(topics_proc.stderr or topics_proc.stdout).strip()[:250]}"],
        )

    all_topics = {line.strip() for line in topics_proc.stdout.splitlines() if line.strip()}
    expected_topics = (
        ("vin.crm.accounts", 200),
        ("vin.erp.orders", 2000),
        ("vin.erp.credit_requests", 300),
    )
    vin_topics = sorted(t for t in all_topics if t.startswith("vin."))
    details.append(f"Listed vin.* topics: {vin_topics}")

    for topic, min_count in expected_topics:
        if topic not in all_topics:
            ok = False
            details.append(f"{topic}: MISSING from Kafka topic list")
            continue
        off_proc = _run_compose_exec(
            [
                "kafka",
                "/opt/kafka/bin/kafka-get-offsets.sh",
                "--bootstrap-server",
                "localhost:9092",
                "--topic",
                topic,
                "--time",
                "-1",
            ]
        )
        if off_proc.returncode != 0:
            ok = False
            details.append(
                f"{topic}: kafka-get-offsets.sh failed: {(off_proc.stderr or off_proc.stdout).strip()[:200]}"
            )
            continue
        part_offsets = parse_kafka_offsets(off_proc.stdout)
        total_msgs = sum(part_offsets.values())
        topic_ok = bool(part_offsets) and total_msgs >= min_count
        if not topic_ok:
            ok = False
        details.append(f"{topic}: partitions={part_offsets}, total_messages={total_msgs} (>={min_count})")

    return CheckResult(name=name, passed=ok, details=details)


def check_cp2_live_cdc_update(
    env_vals: dict[str, str],
    account_id: str = "C-1001",
    delta_vnd: int = 1_000_000,
) -> CheckResult:
    """CP2 Check 5: Update crm.accounts C-1001, verify op='u' CDC event in Kafka, and restore."""
    name = f"Check 5: Live CDC update stream ({account_id})"
    details: list[str] = []

    pg_admin_pw = env_vals.get("PG_ADMIN_PASSWORD", "")
    if not pg_admin_pw:
        return CheckResult(name=name, passed=False, details=["Missing PG_ADMIN_PASSWORD in .env"])

    read_proc = _psql_exec(
        "postgres",
        pg_admin_pw,
        "capstone",
        f"SELECT credit_vnd FROM crm.accounts WHERE id = '{account_id}';",
    )
    if read_proc.returncode != 0 or not read_proc.stdout.strip().isdigit():
        return CheckResult(
            name=name,
            passed=False,
            details=[
                f"Failed to read original credit_vnd for {account_id}: "
                f"stdout={read_proc.stdout.strip()!r} stderr={read_proc.stderr.strip()[:200]!r}"
            ],
        )

    orig_credit = int(read_proc.stdout.strip())
    expected_credit = orig_credit + delta_vnd
    details.append(f"Original {account_id}.credit_vnd={orig_credit}, target={expected_credit}")

    off_proc = _run_compose_exec(
        [
            "kafka",
            "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--topic",
            "vin.crm.accounts",
            "--time",
            "-1",
        ]
    )
    if off_proc.returncode != 0:
        return CheckResult(
            name=name,
            passed=False,
            details=[f"Failed to read vin.crm.accounts offsets: {off_proc.stderr.strip()[:200]}"],
        )
    start_offsets = parse_kafka_offsets(off_proc.stdout)
    if not start_offsets:
        return CheckResult(
            name=name,
            passed=False,
            details=[f"No partition offsets found for vin.crm.accounts: {off_proc.stdout.strip()!r}"],
        )
    details.append(f"Captured pre-update offsets on vin.crm.accounts: {start_offsets}")

    matched_event = False
    restore_ok = False
    update_executed = False
    t0 = time.monotonic()

    try:
        upd_proc = _psql_exec(
            "postgres",
            pg_admin_pw,
            "capstone",
            f"UPDATE crm.accounts SET credit_vnd = credit_vnd + {delta_vnd} WHERE id = '{account_id}';",
        )
        if upd_proc.returncode != 0:
            details.append(f"UPDATE failed: {upd_proc.stderr.strip()[:200]}")
            return CheckResult(name=name, passed=False, details=details)
        update_executed = True

        # Poll from pre-update offset(s) until matching op=='u' event for account_id arrives.
        deadline = time.monotonic() + 25.0
        next_offsets = dict(start_offsets)
        while time.monotonic() < deadline and not matched_event:
            for part, cur_offset in sorted(next_offsets.items()):
                remaining_ms = max(2000, int((deadline - time.monotonic()) * 1000))
                timeout_ms = min(10000, remaining_ms)
                cons_proc = _run_compose_exec(
                    [
                        "kafka",
                        "/opt/kafka/bin/kafka-console-consumer.sh",
                        "--bootstrap-server",
                        "localhost:9092",
                        "--topic",
                        "vin.crm.accounts",
                        "--partition",
                        str(part),
                        "--offset",
                        str(cur_offset),
                        "--max-messages",
                        "1",
                        "--timeout-ms",
                        str(timeout_ms),
                    ]
                )
                for line in cons_proc.stdout.splitlines():
                    event = parse_debezium_event(line)
                    if event is None:
                        continue
                    next_offsets[part] = cur_offset + 1
                    op = event.get("op")
                    after = event.get("after") or {}
                    after_id = str(after.get("id") or "")
                    raw_credit = after.get("credit_vnd")
                    try:
                        after_credit = int(raw_credit) if raw_credit is not None else None
                    except (TypeError, ValueError):
                        after_credit = None
                    if op == "u" and after_id == account_id and after_credit == expected_credit:
                        elapsed = time.monotonic() - t0
                        matched_event = True
                        before = event.get("before") or {}
                        details.append(
                            f"Received CDC event in {elapsed:.2f}s (partition={part}, offset={cur_offset}): "
                            f"op={op!r}, id={after_id}, before.credit_vnd={before.get('credit_vnd')}, "
                            f"after.credit_vnd={after_credit}"
                        )
                        break
                if matched_event:
                    break
            if not matched_event:
                time.sleep(0.5)

        if not matched_event:
            details.append(
                f"Did not observe op='u' event for {account_id} with credit_vnd={expected_credit} before timeout"
            )
    finally:
        if update_executed:
            rest_proc = _psql_exec(
                "postgres",
                pg_admin_pw,
                "capstone",
                f"UPDATE crm.accounts SET credit_vnd = {orig_credit} WHERE id = '{account_id}';",
            )
            verify_proc = _psql_exec(
                "postgres",
                pg_admin_pw,
                "capstone",
                f"SELECT credit_vnd FROM crm.accounts WHERE id = '{account_id}';",
            )
            restored_val = verify_proc.stdout.strip()
            restore_ok = rest_proc.returncode == 0 and verify_proc.returncode == 0 and restored_val == str(orig_credit)
            details.append(
                f"Restored {account_id}.credit_vnd={restored_val} (expected {orig_credit}, ok={restore_ok})"
            )

    return CheckResult(name=name, passed=matched_event and restore_ok, details=details)


def build_basic_auth_header(username: str, password: str) -> dict[str, str]:
    """Build an HTTP Basic Authorization header dict."""
    raw = f"{username}:{password}".encode("utf-8")
    encoded = base64.b64encode(raw).decode("ascii")
    return {"Authorization": f"Basic {encoded}"}


def list_minio_objects(
    minio_url: str,
    bucket: str,
    prefix: str,
    secret_key: str,
    access_key: str = "minioadmin",
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> tuple[int, list[str], str]:
    """List object keys in a MinIO S3 bucket under prefix via ListObjectsV2."""
    host = minio_url.replace("http://", "").replace("https://", "").split("/", 1)[0]
    canonical_uri = f"/{bucket}"
    encoded_prefix = urllib.parse.quote(prefix, safe="")
    canonical_query = f"list-type=2&prefix={encoded_prefix}"
    headers = build_s3_sigv4_headers(
        method="GET",
        host=host,
        canonical_uri=canonical_uri,
        access_key=access_key,
        secret_key=secret_key,
        canonical_query=canonical_query,
    )
    url = f"{minio_url.rstrip('/')}{canonical_uri}?{canonical_query}"
    status, body = http_request("GET", url, headers=headers, timeout=15.0, urlopen=urlopen)
    if status != 200:
        return status, [], body
    try:
        root = ET.fromstring(body)
    except ET.ParseError:
        return status, [], body
    keys = sorted(elem.text.strip() for elem in root.findall(".//{*}Contents/{*}Key") if elem.text)
    return status, keys, body


def extract_table_row_count(tables_payload: Any, table_name: str) -> int | None:
    """Extract row count for `table_name` from GET /tables JSON response."""
    if not isinstance(tables_payload, dict):
        return None

    def _rows_from_entry(entry: Any) -> int | None:
        if not isinstance(entry, dict):
            return None
        for key in ("rows", "row_count", "count"):
            val = entry.get(key)
            if isinstance(val, int) and not isinstance(val, bool):
                return val
        return None

    tables_obj = tables_payload.get("tables")
    if isinstance(tables_obj, dict) and table_name in tables_obj:
        return _rows_from_entry(tables_obj[table_name])
    if isinstance(tables_obj, list):
        for item in tables_obj:
            if isinstance(item, dict) and str(item.get("name") or item.get("table") or "") == table_name:
                return _rows_from_entry(item)
    if table_name in tables_payload:
        return _rows_from_entry(tables_payload[table_name])
    return None


def extract_fact_credit_vnd(fact_payload: Any) -> int | None:
    """Extract integer credit_vnd from GET /facts/{account_id} JSON payload."""
    if not isinstance(fact_payload, dict):
        return None
    candidates: list[Any] = [fact_payload]
    for nested_key in ("fact", "data", "account"):
        nested = fact_payload.get(nested_key)
        if isinstance(nested, dict):
            candidates.append(nested)
    for obj in candidates:
        raw = obj.get("credit_vnd")
        if isinstance(raw, (int, float)) and not isinstance(raw, bool):
            return int(raw)
        if isinstance(raw, str) and raw.strip().lstrip("-").isdigit():
            return int(raw.strip())
    return None


def extract_lineage_events(lineage_payload: Any) -> list[dict[str, Any]]:
    """Extract list of OpenLineage event dicts from GET /lineage/events response."""
    if isinstance(lineage_payload, list):
        return [item for item in lineage_payload if isinstance(item, dict)]
    if isinstance(lineage_payload, dict):
        for key in ("events", "items", "lineage"):
            val = lineage_payload.get(key)
            if isinstance(val, list):
                return [item for item in val if isinstance(item, dict)]
    return []


def parse_iso_utc(ts: str | None) -> dt.datetime | None:
    """Parse an ISO-8601 timestamp string into a timezone-aware UTC datetime."""
    if not ts:
        return None
    cleaned = ts.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        parsed = dt.datetime.fromisoformat(cleaned)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def airflow_list_dag_runs(
    airflow_url: str,
    auth_headers: dict[str, str],
    dag_id: str,
    limit: int = 10,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> list[dict[str, Any]]:
    """Fetch recent DAG runs for dag_id ordered newest-first."""
    url = f"{airflow_url.rstrip('/')}/api/v1/dags/{dag_id}/dagRuns?order_by=-execution_date&limit={limit}"
    status, body = http_request("GET", url, headers=auth_headers, timeout=15.0, urlopen=urlopen)
    if status != 200:
        return []
    try:
        data = json.loads(body)
    except json.JSONDecodeError:
        return []
    runs = data.get("dag_runs") or []
    return [r for r in runs if isinstance(r, dict)]


def airflow_wait_no_active_runs(
    airflow_url: str,
    auth_headers: dict[str, str],
    dag_id: str,
    timeout: float = 120.0,
    poll_interval: float = 2.0,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> bool:
    """Wait until no queued/running DAG runs exist for dag_id."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        runs = airflow_list_dag_runs(airflow_url, auth_headers, dag_id, limit=5, urlopen=urlopen)
        active = [r for r in runs if str(r.get("state") or "").lower() in ("queued", "running")]
        if not active:
            return True
        sleep_fn(poll_interval)
    return False


def airflow_trigger_and_wait(
    airflow_url: str,
    auth_headers: dict[str, str],
    dag_id: str,
    run_prefix: str = "verify_cp3",
    timeout: float = 180.0,
    poll_interval: float = 2.0,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> tuple[str | None, str, str]:
    """Ensure DAG is unpaused, trigger a manual run, and poll until terminal state.

    Returns (dag_run_id, final_state, error_or_info).
    """
    base = airflow_url.rstrip("/")
    # Best-effort unpause so manual trigger executes immediately.
    http_request(
        "PATCH",
        f"{base}/api/v1/dags/{dag_id}",
        headers=auth_headers,
        json_body={"is_paused": False},
        timeout=15.0,
        urlopen=urlopen,
    )

    run_id = f"{run_prefix}_{int(time.time() * 1000)}"
    trig_status, trig_body = http_request(
        "POST",
        f"{base}/api/v1/dags/{dag_id}/dagRuns",
        headers=auth_headers,
        json_body={"dag_run_id": run_id},
        timeout=15.0,
        urlopen=urlopen,
    )
    if trig_status not in (200, 201):
        return None, "trigger_error", f"POST dagRuns returned HTTP {trig_status}: {trig_body[:250]}"

    try:
        trig_data = json.loads(trig_body)
        run_id = str(trig_data.get("dag_run_id") or run_id)
    except json.JSONDecodeError:
        pass

    encoded_run_id = urllib.parse.quote(run_id, safe="")
    deadline = time.monotonic() + timeout
    last_state = "queued"
    while time.monotonic() < deadline:
        st_code, st_body = http_request(
            "GET",
            f"{base}/api/v1/dags/{dag_id}/dagRuns/{encoded_run_id}",
            headers=auth_headers,
            timeout=15.0,
            urlopen=urlopen,
        )
        if st_code == 200:
            try:
                run_data = json.loads(st_body)
                last_state = str(run_data.get("state") or "").lower()
            except json.JSONDecodeError:
                pass
            if last_state in ("success", "failed"):
                return run_id, last_state, f"dag_run_id={run_id} state={last_state}"
        sleep_fn(poll_interval)

    return run_id, "timeout", f"dag_run_id={run_id} timed out after {timeout:.0f}s (last_state={last_state})"


def airflow_get_task_states(
    airflow_url: str,
    auth_headers: dict[str, str],
    dag_id: str,
    dag_run_id: str,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> dict[str, dict[str, Any]]:
    """Fetch task instances for a DAG run keyed by task_id."""
    encoded_run_id = urllib.parse.quote(dag_run_id, safe="")
    url = f"{airflow_url.rstrip('/')}/api/v1/dags/{dag_id}/dagRuns/{encoded_run_id}/taskInstances"
    status, body = http_request("GET", url, headers=auth_headers, timeout=15.0, urlopen=urlopen)
    if status != 200:
        return {}
    try:
        data = json.loads(body)
    except json.JSONDecodeError:
        return {}
    tasks: dict[str, dict[str, Any]] = {}
    for ti in data.get("task_instances") or []:
        if isinstance(ti, dict) and ti.get("task_id"):
            tasks[str(ti["task_id"])] = ti
    return tasks


def qdrant_search_docs(
    qdrant_url: str,
    api_key: str,
    vector: list[float],
    limit: int = 3,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> tuple[int, list[dict[str, Any]], str]:
    """Search Qdrant `docs` collection, supporting both /points/search and /points/query."""
    base = qdrant_url.rstrip("/")
    headers = {"api-key": api_key}

    st, body = http_request(
        "POST",
        f"{base}/collections/docs/points/search",
        headers=headers,
        json_body={"vector": vector, "limit": limit, "with_payload": True},
        timeout=30.0,
        urlopen=urlopen,
    )
    if st == 404:
        st, body = http_request(
            "POST",
            f"{base}/collections/docs/points/query",
            headers=headers,
            json_body={"query": vector, "limit": limit, "with_payload": True},
            timeout=30.0,
            urlopen=urlopen,
        )
    if st != 200:
        return st, [], body

    try:
        parsed = json.loads(body)
    except json.JSONDecodeError:
        return st, [], body

    result = parsed.get("result")
    if isinstance(result, list):
        return st, [item for item in result if isinstance(item, dict)], body
    if isinstance(result, dict) and isinstance(result.get("points"), list):
        return st, [item for item in result["points"] if isinstance(item, dict)], body
    return st, [], body


def _pipeline_get_json(
    pipeline_url: str,
    pipeline_headers: dict[str, str],
    path: str,
    timeout: float = 30.0,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> tuple[int, Any, str]:
    url = f"{pipeline_url.rstrip('/')}{path}"
    status, body = http_request("GET", url, headers=pipeline_headers, timeout=timeout, urlopen=urlopen)
    if not body.strip():
        return status, None, body
    try:
        return status, json.loads(body), body
    except json.JSONDecodeError:
        return status, None, body


def _extract_gold_version(pub_data: Any) -> int | None:
    if not isinstance(pub_data, dict):
        return None
    val = pub_data.get("gold_version")
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    if isinstance(val, str) and val.strip().isdigit():
        return int(val.strip())
    return None


def check_cp3_cdc_to_gold_serving(
    env_vals: dict[str, str],
    pipeline_url: str = PIPELINE_URL,
    airflow_url: str = AIRFLOW_URL,
    account_id: str = "C-1001",
    delta_vnd: int = 1_000_000,
) -> CheckResult:
    """CP3 Check 1: End-to-end CDC -> Bronze -> Silver -> Gold -> Serving update + restore."""
    name = f"Check 1: CDC -> Gold -> Serving end-to-end ({account_id})"
    details: list[str] = []

    pg_admin_pw = env_vals.get("PG_ADMIN_PASSWORD", "")
    pipeline_token = env_vals.get("PIPELINE_TOKEN", "")
    airflow_pw = env_vals.get("AIRFLOW_DB_PASSWORD", "")
    if not all([pg_admin_pw, pipeline_token, airflow_pw]):
        return CheckResult(
            name=name,
            passed=False,
            details=["Missing PG_ADMIN_PASSWORD, PIPELINE_TOKEN, or AIRFLOW_DB_PASSWORD in .env"],
        )

    pipe_headers = {"Authorization": f"Bearer {pipeline_token}"}
    af_headers = build_basic_auth_header("admin", airflow_pw)

    airflow_wait_no_active_runs(airflow_url, af_headers, DAG_CDC_ID, timeout=120.0)

    # Ensure initial Gold publication exists.
    pub_status, pub_data, pub_body = _pipeline_get_json(pipeline_url, pipe_headers, "/publication")
    gold_before = _extract_gold_version(pub_data)
    if pub_status != 200 or gold_before is None:
        details.append(f"Initial /publication status={pub_status}; triggering initial {DAG_CDC_ID} run")
        run_id, run_state, info = airflow_trigger_and_wait(
            airflow_url, af_headers, DAG_CDC_ID, run_prefix="verify_cp3_init", timeout=180.0
        )
        details.append(f"Initial DAG run: {info}")
        if run_state != "success":
            return CheckResult(name=name, passed=False, details=details)
        pub_status, pub_data, pub_body = _pipeline_get_json(pipeline_url, pipe_headers, "/publication")
        gold_before = _extract_gold_version(pub_data)

    if pub_status != 200 or gold_before is None:
        details.append(f"Unable to obtain initial gold_version: HTTP {pub_status} {pub_body[:200]}")
        return CheckResult(name=name, passed=False, details=details)

    fact_before_st, fact_before_data, fact_before_body = _pipeline_get_json(
        pipeline_url, pipe_headers, f"/facts/{account_id}"
    )
    details.append(
        f"Before update: gold_version={gold_before}, GET /facts/{account_id} HTTP {fact_before_st}, "
        f"credit_vnd={extract_fact_credit_vnd(fact_before_data)}"
    )
    if fact_before_st != 200:
        details.append(f"Initial GET /facts/{account_id} failed: {fact_before_body[:200]}")
        return CheckResult(name=name, passed=False, details=details)

    # Read original credit_vnd and segment from Postgres to stay within segment cap.
    pg_row = _psql_exec(
        "postgres",
        pg_admin_pw,
        "capstone",
        f"SELECT credit_vnd, segment FROM crm.accounts WHERE id = '{account_id}';",
    )
    row_parts = [p.strip() for p in pg_row.stdout.strip().split("|")]
    if pg_row.returncode != 0 or len(row_parts) != 2 or not row_parts[0].isdigit():
        details.append(f"Failed to read {account_id} from Postgres: {pg_row.stdout!r} {pg_row.stderr[:200]!r}")
        return CheckResult(name=name, passed=False, details=details)

    orig_credit = int(row_parts[0])
    segment = row_parts[1]
    caps = {"sme": 400_000_000, "mid": 2_000_000_000, "enterprise": 10_000_000_000}
    cap = caps.get(segment, 400_000_000)
    effective_delta = delta_vnd if (orig_credit + delta_vnd) <= cap else -delta_vnd
    target_credit = orig_credit + effective_delta
    details.append(
        f"Postgres {account_id}: segment={segment}, orig_credit={orig_credit}, target_credit={target_credit}"
    )

    updated = False
    check_ok = False
    restore_ok = False
    try:
        upd = _psql_exec(
            "postgres",
            pg_admin_pw,
            "capstone",
            f"UPDATE crm.accounts SET credit_vnd = {target_credit} WHERE id = '{account_id}';",
        )
        if upd.returncode != 0:
            details.append(f"Postgres UPDATE failed: {upd.stderr.strip()[:200]}")
            return CheckResult(name=name, passed=False, details=details)
        updated = True

        time.sleep(3.0)
        airflow_wait_no_active_runs(airflow_url, af_headers, DAG_CDC_ID, timeout=120.0)
        run_id, run_state, info = airflow_trigger_and_wait(
            airflow_url, af_headers, DAG_CDC_ID, run_prefix="verify_cp3_upd", timeout=180.0
        )
        details.append(f"Post-update DAG run: {info}")

        pub_after_st, pub_after_data, _ = _pipeline_get_json(pipeline_url, pipe_headers, "/publication")
        gold_after = _extract_gold_version(pub_after_data)
        fact_after_st, fact_after_data, _ = _pipeline_get_json(
            pipeline_url, pipe_headers, f"/facts/{account_id}"
        )
        fact_after_credit = extract_fact_credit_vnd(fact_after_data)

        serving_proc = _psql_exec(
            "postgres",
            pg_admin_pw,
            "capstone",
            f"SELECT credit_vnd, gold_version FROM serving.account_features WHERE account_id = '{account_id}';",
        )
        srv_parts = [p.strip() for p in serving_proc.stdout.strip().split("|")]
        srv_credit = int(srv_parts[0]) if len(srv_parts) == 2 and srv_parts[0].isdigit() else None
        srv_gold = int(srv_parts[1]) if len(srv_parts) == 2 and srv_parts[1].isdigit() else None

        details.append(
            f"After update: gold_version={gold_after} (was {gold_before}), "
            f"GET /facts/{account_id} HTTP {fact_after_st} credit_vnd={fact_after_credit}, "
            f"serving.account_features=(credit_vnd={srv_credit}, gold_version={srv_gold})"
        )
        check_ok = (
            run_state == "success"
            and pub_after_st == 200
            and gold_after is not None
            and gold_after > gold_before
            and fact_after_st == 200
            and fact_after_credit == target_credit
            and srv_credit == target_credit
            and srv_gold == gold_after
        )
    finally:
        if updated:
            rest = _psql_exec(
                "postgres",
                pg_admin_pw,
                "capstone",
                f"UPDATE crm.accounts SET credit_vnd = {orig_credit} WHERE id = '{account_id}';",
            )
            time.sleep(3.0)
            airflow_wait_no_active_runs(airflow_url, af_headers, DAG_CDC_ID, timeout=120.0)
            _, rest_state, rest_info = airflow_trigger_and_wait(
                airflow_url, af_headers, DAG_CDC_ID, run_prefix="verify_cp3_restore", timeout=180.0
            )
            _, fact_rest_data, _ = _pipeline_get_json(pipeline_url, pipe_headers, f"/facts/{account_id}")
            restored_credit = extract_fact_credit_vnd(fact_rest_data)
            restore_ok = rest.returncode == 0 and rest_state == "success" and restored_credit == orig_credit
            details.append(
                f"Restore {account_id}: {rest_info}, /facts credit_vnd={restored_credit} "
                f"(expected {orig_credit}, ok={restore_ok})"
            )

    return CheckResult(name=name, passed=check_ok and restore_ok, details=details)


def check_cp3_contract_gate_and_quarantine(
    env_vals: dict[str, str],
    pipeline_url: str = PIPELINE_URL,
    airflow_url: str = AIRFLOW_URL,
    minio_url: str = MINIO_URL,
    account_id: str = "C-1002",
    bad_credit_vnd: int = 99_000_000_000,
) -> CheckResult:
    """CP3 Check 2: Contract violation blocks Gold publish, creates quarantine, then recovers."""
    name = f"Check 2: Contract gate blocks Gold + quarantine + recovery ({account_id})"
    details: list[str] = []

    pg_admin_pw = env_vals.get("PG_ADMIN_PASSWORD", "")
    pipeline_token = env_vals.get("PIPELINE_TOKEN", "")
    airflow_pw = env_vals.get("AIRFLOW_DB_PASSWORD", "")
    minio_secret = env_vals.get("MINIO_ROOT_PASSWORD", "")
    if not all([pg_admin_pw, pipeline_token, airflow_pw, minio_secret]):
        return CheckResult(
            name=name,
            passed=False,
            details=["Missing PG_ADMIN_PASSWORD, PIPELINE_TOKEN, AIRFLOW_DB_PASSWORD, or MINIO_ROOT_PASSWORD in .env"],
        )

    pipe_headers = {"Authorization": f"Bearer {pipeline_token}"}
    af_headers = build_basic_auth_header("admin", airflow_pw)

    read_proc = _psql_exec(
        "postgres",
        pg_admin_pw,
        "capstone",
        f"SELECT credit_vnd FROM crm.accounts WHERE id = '{account_id}';",
    )
    if read_proc.returncode != 0 or not read_proc.stdout.strip().isdigit():
        return CheckResult(
            name=name,
            passed=False,
            details=[f"Failed to read original credit_vnd for {account_id}: {read_proc.stdout!r}"],
        )
    orig_credit = int(read_proc.stdout.strip())

    airflow_wait_no_active_runs(airflow_url, af_headers, DAG_CDC_ID, timeout=120.0)
    pub_st, pub_data, _ = _pipeline_get_json(pipeline_url, pipe_headers, "/publication")
    gold_before = _extract_gold_version(pub_data)
    if pub_st != 200 or gold_before is None:
        return CheckResult(
            name=name,
            passed=False,
            details=[f"Failed to read gold_version before contract test (HTTP {pub_st})"],
        )
    details.append(f"Before violation: {account_id}.credit_vnd={orig_credit}, gold_version={gold_before}")

    since_ts = dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=2)
    mutated = False
    gate_ok = False
    recovery_ok = False

    try:
        upd = _psql_exec(
            "postgres",
            pg_admin_pw,
            "capstone",
            f"UPDATE crm.accounts SET credit_vnd = {bad_credit_vnd} WHERE id = '{account_id}';",
        )
        if upd.returncode != 0:
            details.append(f"Failed to inject invalid credit_vnd: {upd.stderr.strip()[:200]}")
            return CheckResult(name=name, passed=False, details=details)
        mutated = True

        time.sleep(3.0)
        airflow_wait_no_active_runs(airflow_url, af_headers, DAG_CDC_ID, timeout=120.0)
        trig_run_id, trig_state, trig_info = airflow_trigger_and_wait(
            airflow_url, af_headers, DAG_CDC_ID, run_prefix="verify_cp3_bad", timeout=180.0
        )
        details.append(f"Triggered violation run: {trig_info}")

        # Handle possible race where scheduled 1-min run consumed the bad CDC event just before manual trigger.
        failed_run_id: str | None = trig_run_id if trig_state == "failed" else None
        if failed_run_id is None:
            recent_runs = airflow_list_dag_runs(airflow_url, af_headers, DAG_CDC_ID, limit=10)
            for run in recent_runs:
                if str(run.get("state") or "").lower() != "failed":
                    continue
                start_dt = parse_iso_utc(run.get("start_date") or run.get("execution_date"))
                if start_dt is not None and start_dt >= since_ts:
                    failed_run_id = str(run.get("dag_run_id"))
                    details.append(f"Detected concurrent scheduled failed run: {failed_run_id}")
                    break

        contract_state = ""
        contract_try = -1
        gold_task_state = ""
        publish_task_state = ""
        if failed_run_id:
            tasks = airflow_get_task_states(airflow_url, af_headers, DAG_CDC_ID, failed_run_id)
            contract_ti = tasks.get("contract_check") or {}
            gold_ti = tasks.get("silver_to_gold") or {}
            pub_ti = tasks.get("publish") or {}
            contract_state = str(contract_ti.get("state") or "").lower()
            contract_try = int(contract_ti.get("try_number") or 0)
            gold_task_state = str(gold_ti.get("state") or "").lower()
            publish_task_state = str(pub_ti.get("state") or "").lower()

        _, pub_during, _ = _pipeline_get_json(pipeline_url, pipe_headers, "/publication")
        gold_during = _extract_gold_version(pub_during)

        q_status, q_keys, _ = list_minio_objects(minio_url, "lake", "quarantine/", minio_secret)
        details.append(
            f"Violation inspection: failed_run_id={failed_run_id}, contract_check={contract_state} (try={contract_try}), "
            f"silver_to_gold={gold_task_state}, publish={publish_task_state}, "
            f"gold_version={gold_during} (expected unchanged {gold_before}), "
            f"MinIO quarantine HTTP {q_status} count={len(q_keys)} sample={q_keys[-3:]}"
        )

        gate_ok = (
            failed_run_id is not None
            and contract_state == "failed"
            and gold_task_state == "upstream_failed"
            and gold_during == gold_before
            and q_status == 200
            and len(q_keys) >= 1
        )
    finally:
        if mutated:
            rest = _psql_exec(
                "postgres",
                pg_admin_pw,
                "capstone",
                f"UPDATE crm.accounts SET credit_vnd = {orig_credit} WHERE id = '{account_id}';",
            )
            time.sleep(3.0)
            airflow_wait_no_active_runs(airflow_url, af_headers, DAG_CDC_ID, timeout=120.0)
            _, rec_state, rec_info = airflow_trigger_and_wait(
                airflow_url, af_headers, DAG_CDC_ID, run_prefix="verify_cp3_recover", timeout=180.0
            )
            _, pub_after, _ = _pipeline_get_json(pipeline_url, pipe_headers, "/publication")
            gold_after = _extract_gold_version(pub_after)
            recovery_ok = (
                rest.returncode == 0
                and rec_state == "success"
                and gold_after is not None
                and gold_after > gold_before
            )
            details.append(
                f"Recovery after restore ({account_id}.credit_vnd={orig_credit}): "
                f"{rec_info}, gold_version={gold_after} (was {gold_before}, ok={recovery_ok})"
            )

    return CheckResult(name=name, passed=gate_ok and recovery_ok, details=details)


def check_cp3_delete_propagation(
    env_vals: dict[str, str],
    pipeline_url: str = PIPELINE_URL,
    airflow_url: str = AIRFLOW_URL,
    test_account_id: str = "C-9999",
) -> CheckResult:
    """CP3 Check 3: Insert temporary account C-9999 -> verify 200 -> delete -> verify 404 & 0 serving rows."""
    name = f"Check 3: Delete propagation ({test_account_id})"
    details: list[str] = []

    pg_admin_pw = env_vals.get("PG_ADMIN_PASSWORD", "")
    pipeline_token = env_vals.get("PIPELINE_TOKEN", "")
    airflow_pw = env_vals.get("AIRFLOW_DB_PASSWORD", "")
    if not all([pg_admin_pw, pipeline_token, airflow_pw]):
        return CheckResult(
            name=name,
            passed=False,
            details=["Missing PG_ADMIN_PASSWORD, PIPELINE_TOKEN, or AIRFLOW_DB_PASSWORD in .env"],
        )

    pipe_headers = {"Authorization": f"Bearer {pipeline_token}"}
    af_headers = build_basic_auth_header("admin", airflow_pw)

    insert_ok = False
    delete_ok = False
    try:
        ins = _psql_exec(
            "postgres",
            pg_admin_pw,
            "capstone",
            f"INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd) "
            f"VALUES ('{test_account_id}', 'Cong ty Test Xoa CP3', 'HN', 'sme', 'active', 100000000) "
            f"ON CONFLICT (id) DO UPDATE SET display_name = EXCLUDED.display_name, credit_vnd = EXCLUDED.credit_vnd;",
        )
        if ins.returncode != 0:
            details.append(f"Failed to insert {test_account_id}: {ins.stderr.strip()[:200]}")
            return CheckResult(name=name, passed=False, details=details)

        time.sleep(3.0)
        airflow_wait_no_active_runs(airflow_url, af_headers, DAG_CDC_ID, timeout=120.0)
        _, ins_state, ins_info = airflow_trigger_and_wait(
            airflow_url, af_headers, DAG_CDC_ID, run_prefix="verify_cp3_ins", timeout=180.0
        )
        fact_ins_st, _, _ = _pipeline_get_json(pipeline_url, pipe_headers, f"/facts/{test_account_id}")
        insert_ok = ins_state == "success" and fact_ins_st == 200
        details.append(
            f"After INSERT {test_account_id}: {ins_info}, GET /facts/{test_account_id} -> HTTP {fact_ins_st}"
        )

        dele = _psql_exec(
            "postgres",
            pg_admin_pw,
            "capstone",
            f"DELETE FROM crm.accounts WHERE id = '{test_account_id}';",
        )
        if dele.returncode != 0:
            details.append(f"Failed to delete {test_account_id}: {dele.stderr.strip()[:200]}")
            return CheckResult(name=name, passed=False, details=details)

        time.sleep(3.0)
        airflow_wait_no_active_runs(airflow_url, af_headers, DAG_CDC_ID, timeout=120.0)
        _, del_state, del_info = airflow_trigger_and_wait(
            airflow_url, af_headers, DAG_CDC_ID, run_prefix="verify_cp3_del", timeout=180.0
        )
        fact_del_st, _, _ = _pipeline_get_json(pipeline_url, pipe_headers, f"/facts/{test_account_id}")
        srv_cnt_proc = _psql_exec(
            "postgres",
            pg_admin_pw,
            "capstone",
            f"SELECT COUNT(*) FROM serving.account_features WHERE account_id = '{test_account_id}';",
        )
        srv_cnt = int(srv_cnt_proc.stdout.strip()) if srv_cnt_proc.stdout.strip().isdigit() else -1
        delete_ok = del_state == "success" and fact_del_st == 404 and srv_cnt == 0
        details.append(
            f"After DELETE {test_account_id}: {del_info}, GET /facts/{test_account_id} -> HTTP {fact_del_st}, "
            f"serving.account_features count={srv_cnt}"
        )
    finally:
        _psql_exec(
            "postgres",
            pg_admin_pw,
            "capstone",
            f"DELETE FROM crm.accounts WHERE id = '{test_account_id}';",
        )

    return CheckResult(name=name, passed=insert_ok and delete_ok, details=details)


def check_cp3_idempotent_bronze_replay(
    env_vals: dict[str, str],
    pipeline_url: str = PIPELINE_URL,
    airflow_url: str = AIRFLOW_URL,
    urlopen: Callable[..., Any] = urllib.request.urlopen,
) -> CheckResult:
    """CP3 Check 4: Back-to-back POST /steps/bronze returns changed=false and unchanged row count."""
    name = "Check 4: Idempotent bronze replay"
    details: list[str] = []

    pipeline_token = env_vals.get("PIPELINE_TOKEN", "")
    airflow_pw = env_vals.get("AIRFLOW_DB_PASSWORD", "")
    if not pipeline_token:
        return CheckResult(name=name, passed=False, details=["Missing PIPELINE_TOKEN in .env"])

    pipe_headers = {"Authorization": f"Bearer {pipeline_token}"}
    if airflow_pw:
        af_headers = build_basic_auth_header("admin", airflow_pw)
        airflow_wait_no_active_runs(airflow_url, af_headers, DAG_CDC_ID, timeout=60.0, urlopen=urlopen)

    url = f"{pipeline_url.rstrip('/')}/steps/bronze"
    st1, body1 = http_request(
        "POST",
        url,
        headers=pipe_headers,
        json_body={"airflow_run_id": f"verify_cp3_idem_1_{int(time.time())}"},
        timeout=60.0,
        urlopen=urlopen,
    )
    tbl1_st, tbl1_data, _ = _pipeline_get_json(pipeline_url, pipe_headers, "/tables", urlopen=urlopen)
    rows_before = extract_table_row_count(tbl1_data, "bronze/cdc")

    st2, body2 = http_request(
        "POST",
        url,
        headers=pipe_headers,
        json_body={"airflow_run_id": f"verify_cp3_idem_2_{int(time.time())}"},
        timeout=60.0,
        urlopen=urlopen,
    )
    tbl2_st, tbl2_data, _ = _pipeline_get_json(pipeline_url, pipe_headers, "/tables", urlopen=urlopen)
    rows_after = extract_table_row_count(tbl2_data, "bronze/cdc")

    changed2: Any = None
    if st2 == 200 and body2.strip():
        try:
            changed2 = json.loads(body2).get("changed")
        except json.JSONDecodeError:
            changed2 = None

    passed = (
        st1 == 200
        and st2 == 200
        and changed2 is False
        and tbl1_st == 200
        and tbl2_st == 200
        and rows_before is not None
        and rows_after == rows_before
    )
    details.append(f"Call 1 POST /steps/bronze -> HTTP {st1}: {body1[:180].strip()}")
    details.append(f"Call 2 POST /steps/bronze -> HTTP {st2}: {body2[:180].strip()} (changed={changed2})")
    details.append(f"bronze/cdc row count: before_call2={rows_before}, after_call2={rows_after}")
    return CheckResult(name=name, passed=passed, details=details)


def check_cp3_documents_qdrant_lineage_metrics(
    env_vals: dict[str, str],
    keys_vals: dict[str, str],
    pipeline_url: str = PIPELINE_URL,
    airflow_url: str = AIRFLOW_URL,
    qdrant_url: str = QDRANT_URL,
    litellm_url: str = LITELLM_URL,
) -> CheckResult:
    """CP3 Check 5: Documents -> Qdrant semantic search + OpenLineage events + Prometheus metrics."""
    name = "Check 5: Documents -> Qdrant semantic search, lineage & metrics"
    details: list[str] = []

    pipeline_token = env_vals.get("PIPELINE_TOKEN", "")
    airflow_pw = env_vals.get("AIRFLOW_DB_PASSWORD", "")
    qdrant_key = env_vals.get("QDRANT_API_KEY", "")
    embed_key = keys_vals.get("LITELLM_KEY_PIPELINE") or keys_vals.get("LITELLM_KEY_AGENT_API", "")
    if not all([pipeline_token, airflow_pw, qdrant_key, embed_key]):
        return CheckResult(
            name=name,
            passed=False,
            details=["Missing PIPELINE_TOKEN, AIRFLOW_DB_PASSWORD, QDRANT_API_KEY, or LiteLLM key"],
        )

    pipe_headers = {"Authorization": f"Bearer {pipeline_token}"}
    af_headers = build_basic_auth_header("admin", airflow_pw)

    def _get_docs_point_count() -> int:
        st, body = http_request(
            "GET",
            f"{qdrant_url.rstrip('/')}/collections/docs",
            headers={"api-key": qdrant_key},
            timeout=15.0,
        )
        if st != 200:
            return 0
        try:
            res = json.loads(body).get("result") or {}
            cnt = res.get("points_count")
            if cnt is None:
                cnt = res.get("vectors_count")
            return int(cnt or 0)
        except (json.JSONDecodeError, TypeError, ValueError):
            return 0

    points_count = _get_docs_point_count()
    if points_count < 40:
        details.append(f"Qdrant `docs` points_count={points_count} (<40); triggering {DAG_DOCS_ID}")
        airflow_wait_no_active_runs(airflow_url, af_headers, DAG_DOCS_ID, timeout=120.0)
        _, docs_state, docs_info = airflow_trigger_and_wait(
            airflow_url, af_headers, DAG_DOCS_ID, run_prefix="verify_cp3_docs", timeout=240.0
        )
        details.append(f"Triggered {DAG_DOCS_ID}: {docs_info}")
        points_count = _get_docs_point_count()
        if docs_state != "success":
            return CheckResult(name=name, passed=False, details=details)

    details.append(f"Qdrant collection `docs` points_count={points_count} (>=40)")

    # Embed query via LiteLLM embed alias.
    query_text = "Ai được phê duyệt hạn mức tín dụng?"
    emb_st, emb_body = http_request(
        "POST",
        f"{litellm_url.rstrip('/')}/v1/embeddings",
        headers={"Authorization": f"Bearer {embed_key}"},
        json_body={"model": "embed", "input": query_text},
        timeout=60.0,
    )
    vector: list[float] = []
    if emb_st == 200:
        try:
            emb_data = json.loads(emb_body).get("data") or []
            if emb_data and isinstance(emb_data[0], dict):
                raw_vec = emb_data[0].get("embedding") or []
                if isinstance(raw_vec, list):
                    vector = [float(x) for x in raw_vec]
        except (json.JSONDecodeError, TypeError, ValueError):
            vector = []

    details.append(f"LiteLLM embed query HTTP {emb_st}, dim={len(vector)}")
    if emb_st != 200 or len(vector) != 384:
        return CheckResult(name=name, passed=False, details=details)

    search_st, hits, search_raw = qdrant_search_docs(qdrant_url, qdrant_key, vector, limit=3)
    hit_summaries: list[str] = []
    credit_hit_ok = False
    for hit in hits:
        payload = hit.get("payload") or {}
        doc_id = str(payload.get("doc_id") or payload.get("id") or "")
        cat = str(payload.get("category") or "").lower()
        title = str(payload.get("title") or "")
        content = str(payload.get("content") or "")
        score = hit.get("score")
        hit_summaries.append(f"{doc_id}(cat={cat}, score={score}, title={title[:50]!r})")
        combined_lower = f"{title} {content}".lower()
        if cat == "credit" and any(
            kw in combined_lower for kw in ("phê duyệt", "phe duyet", "hạn mức", "han muc", "tín dụng", "tin dung")
        ):
            credit_hit_ok = True

    details.append(f"Qdrant search HTTP {search_st}, top3={hit_summaries}")
    if search_st != 200:
        details.append(f"Qdrant search raw: {search_raw[:200]}")

    # Check OpenLineage events.
    lin_st, lin_data, _ = _pipeline_get_json(pipeline_url, pipe_headers, "/lineage/events?limit=20")
    lin_events = extract_lineage_events(lin_data)
    lineage_ok = lin_st == 200 and len(lin_events) > 0
    details.append(f"GET /lineage/events?limit=20 -> HTTP {lin_st}, events_count={len(lin_events)}")

    # Check Prometheus /metrics.
    met_st, met_body = http_request("GET", f"{pipeline_url.rstrip('/')}/metrics", timeout=15.0)
    has_steps_metric = "day28_pipeline_steps_total" in met_body
    has_gold_metric = "day28_pipeline_gold_version" in met_body
    metrics_ok = met_st == 200 and has_steps_metric and has_gold_metric
    details.append(
        f"GET /metrics -> HTTP {met_st}, day28_pipeline_steps_total={has_steps_metric}, "
        f"day28_pipeline_gold_version={has_gold_metric}"
    )

    passed = points_count >= 40 and search_st == 200 and credit_hit_ok and lineage_ok and metrics_ok
    return CheckResult(name=name, passed=passed, details=details)


def format_report(
    results: list[CheckResult],
    compose_ps_output: str,
    timestamp: str,
    checkpoint: int = 1,
) -> str:
    """Format verification results into a human-readable report."""
    lines: list[str] = [
        f"=== Checkpoint {checkpoint} Verification Report ===",
        f"Timestamp (UTC): {timestamp}",
        "",
        "--- Docker Compose Status ---",
        compose_ps_output.strip() or "(unavailable)",
        "",
        f"--- Verification Checks ({len(results)}/{len(results)}) ---",
    ]
    for idx, res in enumerate(results, start=1):
        status = "PASS" if res.passed else "FAIL"
        lines.append(f"[{status}] {idx}. {res.name}")
        for detail in res.details:
            lines.append(f"  - {detail}")
    passed_count = sum(1 for r in results if r.passed)
    lines.extend(["", f"Summary: {passed_count}/{len(results)} checks passed."])
    return "\n".join(lines) + "\n"


def _write_redacted_evidence(
    results: list[CheckResult],
    compose_ps_output: str,
    evidence_file: Path,
    secrets: list[str],
    checkpoint: int,
) -> tuple[bool, str]:
    timestamp = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    raw_report = format_report(results, compose_ps_output, timestamp, checkpoint=checkpoint)
    redacted_report = redact_text(raw_report, secrets)
    assert_no_secrets_remain(redacted_report, secrets)

    evidence_file.parent.mkdir(parents=True, exist_ok=True)
    evidence_file.write_text(redacted_report, encoding="utf-8", newline="\n")

    written = evidence_file.read_text(encoding="utf-8")
    assert_no_secrets_remain(written, secrets)

    all_passed = all(r.passed for r in results)
    return all_passed, redacted_report


def run_checkpoint_1(
    evidence_file: Path = DEFAULT_EVIDENCE_FILE,
    env_file: Path = DEFAULT_ENV_FILE,
    llm_env_file: Path = DEFAULT_LLM_ENV_FILE,
    keys_file: Path = DEFAULT_KEYS_FILE,
) -> tuple[bool, str]:
    """Run all 7 Checkpoint 1 checks, redact secrets, write evidence, and verify zero leaks."""
    env_vals = parse_env_file(env_file)
    keys_vals = parse_env_file(keys_file)
    secrets = collect_secrets((env_file, llm_env_file, keys_file))

    ps_proc = subprocess.run(
        ["docker", "compose", "ps", "-a"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    compose_ps_output = ps_proc.stdout or ps_proc.stderr

    results = [
        check_postgres(env_vals),
        check_minio(env_vals),
        check_qdrant(env_vals),
        check_litellm_auth(),
        check_litellm_chat(keys_vals),
        check_litellm_embed(keys_vals),
        check_litellm_metrics(),
    ]

    return _write_redacted_evidence(
        results=results,
        compose_ps_output=compose_ps_output,
        evidence_file=evidence_file,
        secrets=secrets,
        checkpoint=1,
    )


def run_checkpoint_2(
    evidence_file: Path = DEFAULT_CP2_EVIDENCE_FILE,
    env_file: Path = DEFAULT_ENV_FILE,
    llm_env_file: Path = DEFAULT_LLM_ENV_FILE,
    keys_file: Path = DEFAULT_KEYS_FILE,
    docs_file: Path = DEFAULT_DOCS_FILE,
) -> tuple[bool, str]:
    """Run all 5 Checkpoint 2 checks, redact secrets, write evidence, and verify zero leaks."""
    env_vals = parse_env_file(env_file)
    secrets = collect_secrets((env_file, llm_env_file, keys_file))

    ps_proc = subprocess.run(
        ["docker", "compose", "ps", "-a"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    compose_ps_output = ps_proc.stdout or ps_proc.stderr

    results = [
        check_cp2_deterministic_generation(),
        check_cp2_postgres_and_docs(env_vals, docs_file=docs_file),
        check_cp2_debezium_status(),
        check_cp2_kafka_topics_and_offsets(),
        check_cp2_live_cdc_update(env_vals),
    ]

    return _write_redacted_evidence(
        results=results,
        compose_ps_output=compose_ps_output,
        evidence_file=evidence_file,
        secrets=secrets,
        checkpoint=2,
    )


def run_checkpoint_3(
    evidence_file: Path = DEFAULT_CP3_EVIDENCE_FILE,
    env_file: Path = DEFAULT_ENV_FILE,
    llm_env_file: Path = DEFAULT_LLM_ENV_FILE,
    keys_file: Path = DEFAULT_KEYS_FILE,
) -> tuple[bool, str]:
    """Run all 5 Checkpoint 3 checks, redact secrets, write evidence, and verify zero leaks."""
    env_vals = parse_env_file(env_file)
    keys_vals = parse_env_file(keys_file)
    secrets = collect_secrets((env_file, llm_env_file, keys_file))

    ps_proc = subprocess.run(
        ["docker", "compose", "ps", "-a"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    compose_ps_output = ps_proc.stdout or ps_proc.stderr

    results = [
        check_cp3_cdc_to_gold_serving(env_vals),
        check_cp3_contract_gate_and_quarantine(env_vals),
        check_cp3_delete_propagation(env_vals),
        check_cp3_idempotent_bronze_replay(env_vals),
        check_cp3_documents_qdrant_lineage_metrics(env_vals, keys_vals),
    ]

    return _write_redacted_evidence(
        results=results,
        compose_ps_output=compose_ps_output,
        evidence_file=evidence_file,
        secrets=secrets,
        checkpoint=3,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Verify live Checkpoint infrastructure and write redacted evidence."
    )
    parser.add_argument(
        "--checkpoint",
        type=int,
        default=1,
        help="Checkpoint number to verify (1, 2, or 3; default: 1).",
    )
    parser.add_argument(
        "--evidence",
        type=Path,
        default=None,
        help=(
            "Output evidence file path (default: evidence/cp1-core.txt for CP1, "
            "evidence/cp2-cdc.txt for CP2, evidence/cp3-lakehouse.txt for CP3)."
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.checkpoint not in (1, 2, 3):
        print(
            f"ERROR: Unsupported checkpoint {args.checkpoint}; supported checkpoints are 1, 2, and 3.",
            file=sys.stderr,
        )
        return 2

    default_evidence_by_cp = {
        1: DEFAULT_EVIDENCE_FILE,
        2: DEFAULT_CP2_EVIDENCE_FILE,
        3: DEFAULT_CP3_EVIDENCE_FILE,
    }
    if args.evidence is None:
        evidence_path = default_evidence_by_cp[args.checkpoint]
    else:
        evidence_path = args.evidence
        if not evidence_path.is_absolute():
            evidence_path = (REPO_ROOT / evidence_path).resolve()

    try:
        if args.checkpoint == 1:
            all_passed, report = run_checkpoint_1(evidence_file=evidence_path)
        elif args.checkpoint == 2:
            all_passed, report = run_checkpoint_2(evidence_file=evidence_path)
        else:
            all_passed, report = run_checkpoint_3(evidence_file=evidence_path)
    except Exception as exc:
        print(f"ERROR: Verification aborted: {exc}", file=sys.stderr)
        return 1

    print(report, end="")
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())

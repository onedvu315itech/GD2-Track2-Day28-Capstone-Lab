#!/usr/bin/env python3
"""Idempotently seed Postgres capstone tables (crm.accounts, erp.orders, erp.credit_requests).

Uses Python standard library only. Loads CSV files via staging TEMP tables and
COPY ... FROM STDIN WITH (FORMAT csv, HEADER true) followed by
INSERT INTO ... SELECT ... ON CONFLICT (id) DO NOTHING in a single transaction.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path
from typing import Callable

REPO_ROOT = Path(__file__).resolve().parent.parent

TABLE_SPECS: tuple[dict[str, object], ...] = (
    {
        "filename": "accounts.csv",
        "stage_table": "stage_accounts",
        "target_table": "crm.accounts",
        "columns": (
            ("id", "text"),
            ("display_name", "text"),
            ("region", "text"),
            ("segment", "text"),
            ("status", "text"),
            ("credit_vnd", "bigint"),
            ("updated_at", "timestamptz"),
        ),
    },
    {
        "filename": "orders.csv",
        "stage_table": "stage_orders",
        "target_table": "erp.orders",
        "columns": (
            ("id", "text"),
            ("account_id", "text"),
            ("amount_vnd", "bigint"),
            ("status", "text"),
            ("updated_at", "timestamptz"),
        ),
    },
    {
        "filename": "credit_requests.csv",
        "stage_table": "stage_credit_requests",
        "target_table": "erp.credit_requests",
        "columns": (
            ("id", "text"),
            ("account_id", "text"),
            ("requested_vnd", "bigint"),
            ("reason", "text"),
            ("status", "text"),
            ("idempotency_key", "text"),
            ("updated_at", "timestamptz"),
        ),
    },
)

COUNT_LINE_RE = re.compile(
    r"(crm\.accounts|erp\.orders|erp\.credit_requests)\s*\|\s*(\d+)"
)


def parse_env_file(env_path: Path) -> dict[str, str]:
    """Parse KEY=VALUE pairs from an env file without printing secret values."""
    if not env_path.is_file():
        raise FileNotFoundError(f"Env file not found: {env_path}")

    values: dict[str, str] = {}
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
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


def read_pg_admin_password(env_path: Path) -> str:
    """Read PG_ADMIN_PASSWORD from env file; raise ValueError if missing or empty."""
    values = parse_env_file(env_path)
    password = values.get("PG_ADMIN_PASSWORD", "").strip()
    if not password:
        raise ValueError(
            f"PG_ADMIN_PASSWORD is missing or empty in {env_path}. "
            "Run scripts/init-env.py first."
        )
    return password


def _read_csv_payload(csv_path: Path) -> str:
    if not csv_path.is_file():
        raise FileNotFoundError(f"Seed CSV file not found: {csv_path}")

    text = csv_path.read_text(encoding="utf-8").replace("\r\n", "\n").replace("\r", "\n")
    if not text.strip():
        raise ValueError(f"Seed CSV file is empty: {csv_path}")

    for line_no, line in enumerate(text.split("\n"), start=1):
        if line == r"\.":
            raise ValueError(
                f"CSV file {csv_path} contains reserved psql COPY terminator '\\.' on line {line_no}"
            )

    if not text.endswith("\n"):
        text += "\n"
    return text


def build_seed_sql(seed_dir: Path) -> str:
    """Build single-transaction idempotent Postgres COPY + ON CONFLICT SQL script."""
    parts: list[str] = ["BEGIN;\n"]

    for spec in TABLE_SPECS:
        filename = str(spec["filename"])
        stage_table = str(spec["stage_table"])
        target_table = str(spec["target_table"])
        columns: tuple[tuple[str, str], ...] = spec["columns"]  # type: ignore[assignment]

        csv_payload = _read_csv_payload(seed_dir / filename)
        col_defs = ",\n  ".join(f"{name} {dtype}" for name, dtype in columns)
        col_names = ", ".join(name for name, _ in columns)

        parts.append(
            f"\nCREATE TEMP TABLE {stage_table} (\n"
            f"  {col_defs}\n"
            f") ON COMMIT DROP;\n\n"
            f"COPY {stage_table} ({col_names})\n"
            f"FROM STDIN WITH (FORMAT csv, HEADER true);\n"
            f"{csv_payload}"
            f"\\.\n\n"
            f"INSERT INTO {target_table} ({col_names})\n"
            f"SELECT {col_names}\n"
            f"FROM {stage_table}\n"
            f"ON CONFLICT (id) DO NOTHING;\n"
        )

    parts.append(
        "\nCOMMIT;\n\n"
        "SELECT 'crm.accounts' AS table_name, COUNT(*) AS row_count FROM crm.accounts\n"
        "UNION ALL\n"
        "SELECT 'erp.orders' AS table_name, COUNT(*) AS row_count FROM erp.orders\n"
        "UNION ALL\n"
        "SELECT 'erp.credit_requests' AS table_name, COUNT(*) AS row_count FROM erp.credit_requests;\n"
    )
    return "".join(parts)


def build_psql_command(service: str, pg_password: str) -> list[str]:
    """Build the docker compose exec psql command list."""
    return [
        "docker",
        "compose",
        "exec",
        "-T",
        "-e",
        f"PGPASSWORD={pg_password}",
        service,
        "psql",
        "-U",
        "postgres",
        "-d",
        "capstone",
        "-v",
        "ON_ERROR_STOP=1",
    ]


def sanitize_secret(text: str, secret: str | None) -> str:
    """Remove any accidental secret occurrences from output text."""
    if not secret:
        return text
    return text.replace(secret, "[REDACTED]")


def parse_table_counts(psql_output: str) -> dict[str, int]:
    """Extract crm.accounts, erp.orders, erp.credit_requests counts from psql stdout."""
    counts: dict[str, int] = {}
    for match in COUNT_LINE_RE.finditer(psql_output):
        counts[match.group(1)] = int(match.group(2))
    return counts


def _default_runner(cmd: list[str], sql_bytes: bytes) -> tuple[int, str, str]:
    proc = subprocess.run(
        cmd,
        input=sql_bytes,
        capture_output=True,
        check=False,
    )
    return (
        proc.returncode,
        proc.stdout.decode("utf-8", errors="replace"),
        proc.stderr.decode("utf-8", errors="replace"),
    )


def seed_database(
    seed_dir: Path,
    env_file: Path,
    service: str = "postgres",
    dry_run: bool = False,
    runner_fn: Callable[[list[str], bytes], tuple[int, str, str]] | None = None,
) -> dict[str, object]:
    """Build seed SQL and either return it (dry_run) or execute via docker compose psql."""
    sql = build_seed_sql(seed_dir)

    pg_password: str | None = None
    if not dry_run:
        pg_password = read_pg_admin_password(env_file)
    elif env_file.is_file():
        # Validate env file readability if present, without ever returning or printing secrets.
        parse_env_file(env_file)

    if dry_run:
        return {
            "dry_run": True,
            "sql": sql,
            "counts": {},
        }

    assert pg_password is not None
    cmd = build_psql_command(service=service, pg_password=pg_password)
    execute = runner_fn or _default_runner
    returncode, stdout, stderr = execute(cmd, sql.encode("utf-8"))

    safe_stdout = sanitize_secret(stdout, pg_password)
    safe_stderr = sanitize_secret(stderr, pg_password)
    if returncode != 0:
        raise RuntimeError(
            f"psql seed failed with exit code {returncode}: {safe_stderr.strip() or safe_stdout.strip()}"
        )

    counts = parse_table_counts(safe_stdout)
    return {
        "dry_run": False,
        "counts": counts,
        "stdout": safe_stdout,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Idempotently seed Postgres capstone tables from generated CSV files."
    )
    parser.add_argument(
        "--seed-dir",
        type=Path,
        default=REPO_ROOT / "data" / "seed",
        help="Directory containing accounts.csv, orders.csv, and credit_requests.csv.",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=REPO_ROOT / ".env",
        help="Path to .env file containing PG_ADMIN_PASSWORD.",
    )
    parser.add_argument(
        "--service",
        default="postgres",
        help="Docker Compose Postgres service name (default: postgres).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print generated SQL script without executing against Postgres.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = seed_database(
            seed_dir=args.seed_dir,
            env_file=args.env_file,
            service=args.service,
            dry_run=args.dry_run,
        )
    except (FileNotFoundError, ValueError, RuntimeError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if result["dry_run"]:
        if hasattr(sys.stdout, "reconfigure"):
            try:
                sys.stdout.reconfigure(encoding="utf-8")
            except Exception:
                pass
        sys.stdout.write(str(result["sql"]))
        return 0

    counts: dict[str, int] = result["counts"]  # type: ignore[assignment]
    if counts:
        print("Seeded Postgres capstone tables:")
        for table_name in ("crm.accounts", "erp.orders", "erp.credit_requests"):
            if table_name in counts:
                print(f"  {table_name} = {counts[table_name]}")
    else:
        print(str(result.get("stdout", "")).strip())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

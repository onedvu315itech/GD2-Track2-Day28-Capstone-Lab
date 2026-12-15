"""Streamable HTTP MCP server `mcp-actions` (idempotent ERP write actions)."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
from typing import Any

import psycopg

from shared.mcp_http import (
    authorize_mcp_tool,
    create_fastmcp,
    create_mcp_app,
    record_tool_outcome,
)

SERVER_NAME = "mcp-actions"

MAX_CREDIT_REQUEST_VND = 5_000_000_000
MIN_IDEMPOTENCY_KEY_LEN = 8
MAX_IDEMPOTENCY_KEY_LEN = 80
MAX_REASON_LEN = 500

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger(f"vin_day28.{SERVER_NAME}")


def derive_credit_request_id(idempotency_key: str) -> str:
    """Deterministically derive an `R-<8 digits>` ID from SHA-256 of `idempotency_key`."""
    clean_key = str(idempotency_key).strip()
    if not clean_key:
        raise ValueError("idempotency_key must be non-empty")
    digest = hashlib.sha256(clean_key.encode("utf-8")).hexdigest()
    num = int(digest[:12], 16) % 100_000_000
    return f"R-{num:08d}"


def validate_credit_request_args(
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str,
) -> tuple[str, int, str, str]:
    """Validate and normalize arguments for `create_credit_request`."""
    acc = str(account_id).strip() if account_id is not None else ""
    if not acc:
        raise ValueError("account_id must be a non-empty string")

    if isinstance(requested_vnd, bool) or not isinstance(requested_vnd, int):
        raise ValueError("requested_vnd must be an integer")
    if requested_vnd <= 0 or requested_vnd > MAX_CREDIT_REQUEST_VND:
        raise ValueError(
            f"requested_vnd must be strictly positive and at most "
            f"{MAX_CREDIT_REQUEST_VND:,} VND (got {requested_vnd})"
        )

    rsn = str(reason).strip() if reason is not None else ""
    if not rsn or len(rsn) > MAX_REASON_LEN:
        raise ValueError(f"reason must be a non-empty string of at most {MAX_REASON_LEN} characters")

    idem = str(idempotency_key).strip() if idempotency_key is not None else ""
    if len(idem) < MIN_IDEMPOTENCY_KEY_LEN or len(idem) > MAX_IDEMPOTENCY_KEY_LEN:
        raise ValueError(
            f"idempotency_key length must be between {MIN_IDEMPOTENCY_KEY_LEN} and "
            f"{MAX_IDEMPOTENCY_KEY_LEN} characters (got {len(idem)})"
        )

    return acc, requested_vnd, rsn, idem


def _jwt_secret() -> str:
    return os.environ.get("JWT_SECRET", "").strip()


def _pg_conninfo() -> dict[str, Any]:
    return {
        "host": os.environ.get("PG_HOST", "postgres").strip(),
        "port": int(os.environ.get("PG_PORT", "5432")),
        "dbname": os.environ.get("PG_DB", "capstone").strip(),
        "user": os.environ.get("PG_USER", "agent_app").strip(),
        "password": os.environ.get(
            "PG_PASSWORD", os.environ.get("APP_DB_PASSWORD", "")
        ).strip(),
        "connect_timeout": 10,
    }


def _insert_credit_request_sync(
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str,
) -> dict[str, Any]:
    request_id = derive_credit_request_id(idempotency_key)

    with psycopg.connect(**_pg_conninfo()) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM crm.accounts WHERE id = %s", (account_id,))
            if cur.fetchone() is None:
                raise ValueError(f"Account {account_id} does not exist")

            cur.execute(
                """
                INSERT INTO erp.credit_requests (
                    id, account_id, requested_vnd, reason, status, idempotency_key
                )
                VALUES (%s, %s, %s, %s, 'submitted', %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id, status
                """,
                (request_id, account_id, requested_vnd, reason, idempotency_key),
            )
            inserted = cur.fetchone()
            if inserted is not None:
                conn.commit()
                return {
                    "request_id": str(inserted[0]),
                    "status": str(inserted[1]),
                    "created": True,
                    "idempotent_replay": False,
                }

            cur.execute(
                "SELECT id, status FROM erp.credit_requests WHERE idempotency_key = %s",
                (idempotency_key,),
            )
            existing = cur.fetchone()
            if existing is None:
                raise RuntimeError(
                    f"Idempotent lookup failed for idempotency_key={idempotency_key!r}"
                )
            return {
                "request_id": str(existing[0]),
                "status": str(existing[1]),
                "created": False,
                "idempotent_replay": True,
            }


mcp = create_fastmcp(
    SERVER_NAME,
    instructions=(
        "Idempotent transactional write actions against ERP (requires analyst or admin JWT "
        "and human-in-the-loop approval before invocation)."
    ),
)


@mcp.tool()
async def create_credit_request(
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str,
) -> dict[str, Any]:
    """Create an idempotent credit limit increase request in `erp.credit_requests`.

    When to use:
        Submit a credit limit increase request ONLY after verifying account eligibility,
        applicable credit policy rules, and receiving explicit human approval. Re-calling
        with the same `idempotency_key` safely returns the existing request without
        creating duplicate rows.
    Parameters:
        account_id: Existing customer account ID in `crm.accounts` (e.g. `C-1001`).
        requested_vnd: Requested new/additional credit amount in VND (`1..5,000,000,000`).
        reason: Concise justification (1..500 characters).
        idempotency_key: Caller-supplied deduplication key (8..80 characters).
    Permissions:
        Restricted to `analyst` and `admin` ONLY. Denied (`FORBIDDEN`) for `viewer` and `research`.
    """
    authorize_mcp_tool(SERVER_NAME, "create_credit_request", _jwt_secret())
    try:
        acc, amount, rsn, idem = validate_credit_request_args(
            account_id=account_id,
            requested_vnd=requested_vnd,
            reason=reason,
            idempotency_key=idempotency_key,
        )
        result = await asyncio.to_thread(_insert_credit_request_sync, acc, amount, rsn, idem)
        record_tool_outcome(SERVER_NAME, "create_credit_request", "success")
        return result
    except Exception:
        record_tool_outcome(SERVER_NAME, "create_credit_request", "error")
        raise


app = create_mcp_app(SERVER_NAME, mcp)

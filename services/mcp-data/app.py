"""Streamable HTTP MCP server `mcp-data` (read-only CRM, ERP, Gold Lakehouse & Lineage)."""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row

from shared.mcp_http import (
    authorize_mcp_tool,
    create_fastmcp,
    create_mcp_app,
    record_tool_outcome,
)

SERVER_NAME = "mcp-data"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger(f"vin_day28.{SERVER_NAME}")

VALID_SEGMENTS = frozenset({"sme", "mid", "enterprise"})
VALID_ERP_KINDS = frozenset({"orders", "credit_requests"})
VALID_ORDER_STATUSES = frozenset({"draft", "confirmed", "paid"})
VALID_CREDIT_STATUSES = frozenset({"submitted", "approved", "rejected"})
VALID_GOLD_VIEWS = frozenset({"account_facts", "region_summary"})

CANONICAL_METRICS: dict[str, Any] = {
    "confirmed_orders_count": (
        "COUNT(*) of silver/orders per account_id where status IN ('confirmed', 'paid') "
        "(excludes 'draft')."
    ),
    "confirmed_total_vnd": (
        "COALESCE(SUM(amount_vnd), 0) of silver/orders per account_id where "
        "status IN ('confirmed', 'paid') (excludes 'draft'). Consistent across Gold, "
        "serving.account_features, and agent responses."
    ),
    "open_credit_requests": (
        "COUNT(*) of silver/credit_requests per account_id where status = 'submitted'."
    ),
    "segment_credit_ceilings_vnd": {
        "sme": 400_000_000,
        "mid": 2_000_000_000,
        "enterprise": 10_000_000_000,
    },
}

DATASET_CATALOG: dict[str, dict[str, Any]] = {
    "crm.accounts": {
        "name": "crm.accounts",
        "source": "Postgres (capstone.crm.accounts)",
        "description": "Master customer accounts across 8 Vietnamese regions.",
        "primary_key": "id (C-1001...)",
        "columns": [
            "id",
            "display_name",
            "region",
            "segment (sme|mid|enterprise)",
            "status (active|paused|pending)",
            "credit_vnd",
            "updated_at",
        ],
        "roles": ["viewer", "analyst", "admin"],
    },
    "erp.orders": {
        "name": "erp.orders",
        "source": "Postgres (capstone.erp.orders)",
        "description": "Customer purchase orders with VND amounts and lifecycle status.",
        "primary_key": "id (O-...)",
        "columns": [
            "id",
            "account_id",
            "amount_vnd",
            "status (draft|confirmed|paid)",
            "updated_at",
        ],
        "roles": ["analyst", "admin"],
    },
    "erp.credit_requests": {
        "name": "erp.credit_requests",
        "source": "Postgres (capstone.erp.credit_requests)",
        "description": "Credit limit increase requests with idempotency_key uniqueness.",
        "primary_key": "id (R-...)",
        "columns": [
            "id",
            "account_id",
            "requested_vnd",
            "reason",
            "status (submitted|approved|rejected)",
            "idempotency_key",
            "updated_at",
        ],
        "roles": ["analyst", "admin"],
    },
    "gold.account_facts": {
        "name": "gold.account_facts",
        "source": "Delta Lake (s3://lake/gold/account_facts) via pipeline API",
        "description": (
            "Published per-account Lakehouse Gold metrics (credit limit, confirmed orders, "
            "confirmed_total_vnd, open_credit_requests) tagged with gold_version."
        ),
        "primary_key": "account_id",
        "columns": [
            "account_id",
            "display_name",
            "region",
            "segment",
            "status",
            "credit_vnd",
            "confirmed_orders_count",
            "confirmed_total_vnd",
            "open_credit_requests",
            "gold_version",
        ],
        "roles": ["viewer", "analyst", "admin"],
    },
    "gold.region_summary": {
        "name": "gold.region_summary",
        "source": "Delta Lake (s3://lake/gold/region_summary) via pipeline API",
        "description": "Published per-region rollup of accounts, credit limits, and confirmed orders.",
        "primary_key": "region",
        "columns": [
            "region",
            "accounts_count",
            "total_credit_vnd",
            "confirmed_orders_count",
            "confirmed_total_vnd",
            "open_credit_requests",
        ],
        "roles": ["viewer", "analyst", "admin"],
    },
    "serving.account_features": {
        "name": "serving.account_features",
        "source": "Postgres (capstone.serving.account_features)",
        "description": (
            "Transactional serving mirror of published gold/account_facts updated atomically "
            "by the pipeline publish step."
        ),
        "primary_key": "account_id",
        "columns": [
            "account_id",
            "display_name",
            "region",
            "segment",
            "status",
            "credit_vnd",
            "confirmed_orders_count",
            "confirmed_total_vnd",
            "open_credit_requests",
            "gold_version",
            "updated_at",
        ],
        "roles": ["viewer", "analyst", "admin"],
    },
    "docs": {
        "name": "docs",
        "source": "Qdrant collection `docs` (384-d cosine embeddings)",
        "description": (
            "Vietnamese company policy documents indexed with role-based access control "
            "(min_role: viewer|analyst|admin) and category."
        ),
        "primary_key": "doc_id (DOC-...)",
        "columns": ["doc_id", "title", "category", "min_role", "content"],
        "roles": ["viewer", "analyst", "admin", "research"],
    },
}

DATASET_ALIASES: dict[str, str] = {
    "accounts": "crm.accounts",
    "orders": "erp.orders",
    "credit_requests": "erp.credit_requests",
    "account_facts": "gold.account_facts",
    "region_summary": "gold.region_summary",
    "account_features": "serving.account_features",
    "documents": "docs",
}


def clamp_limit(limit: int, min_val: int = 1, max_val: int = 100) -> int:
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise ValueError("limit must be an integer")
    return max(min_val, min(limit, max_val))


def resolve_dataset_name(name: str) -> str:
    key = name.strip().lower()
    canonical = DATASET_ALIASES.get(key, key)
    if canonical not in DATASET_CATALOG:
        available = ", ".join(sorted(DATASET_CATALOG.keys()))
        raise ValueError(f"Unknown dataset {name!r}; available datasets: {available}")
    return canonical


def _jwt_secret() -> str:
    return os.environ.get("JWT_SECRET", "").strip()


def _pipeline_url() -> str:
    return os.environ.get("PIPELINE_URL", "http://pipeline:8000").strip().rstrip("/")


def _pipeline_headers() -> dict[str, str]:
    token = os.environ.get("PIPELINE_TOKEN", "").strip()
    return {"Authorization": f"Bearer {token}"} if token else {}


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


def _serialize_value(val: Any) -> Any:
    if isinstance(val, (datetime, date)):
        return val.isoformat()
    if isinstance(val, Decimal):
        return int(val) if val == int(val) else float(val)
    return val


def _serialize_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{k: _serialize_value(v) for k, v in row.items()} for row in rows]


def _pg_query_rows(sql: str, params: list[Any]) -> list[dict[str, Any]]:
    with psycopg.connect(**_pg_conninfo(), row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    return _serialize_rows(rows)


async def _pipeline_get(path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    url = f"{_pipeline_url()}{path}"
    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.get(url, headers=_pipeline_headers(), params=params)
    if resp.status_code == 404:
        detail = resp.text
        try:
            detail = resp.json().get("detail", detail)
        except Exception:
            pass
        raise LookupError(str(detail))
    resp.raise_for_status()
    return resp.json()


mcp = create_fastmcp(
    SERVER_NAME,
    instructions=(
        "Read-only access to CRM accounts, ERP orders/credit requests, published Gold "
        "Lakehouse facts, dataset catalog, and OpenLineage events."
    ),
)


@mcp.tool()
async def describe_dataset(name: str | None = None) -> dict[str, Any]:
    """Describe available datasets, schemas, canonical metric formulas, and live Lakehouse stats.

    When to use:
        Call this tool first to inspect table schemas, allowed enum values, segment credit
        ceilings, or the canonical definition of `confirmed_total_vnd` (`confirmed` + `paid`).
    Parameters:
        name: Optional dataset name (`crm.accounts`, `erp.orders`, `erp.credit_requests`,
            `gold.account_facts`, `gold.region_summary`, `serving.account_features`, `docs`).
            Omit to list all datasets.
    Permissions:
        Allowed for `viewer`, `analyst`, `admin`, and `research`.
    """
    authorize_mcp_tool(SERVER_NAME, "describe_dataset", _jwt_secret())
    try:
        tables_info: list[dict[str, Any]] = []
        pipeline_error: str | None = None
        try:
            tables_resp = await _pipeline_get("/tables")
            tables_info = tables_resp.get("tables", [])
        except Exception as exc:
            pipeline_error = f"Unable to fetch live table stats from pipeline: {exc}"
            logger.warning("%s", pipeline_error)

        if name is not None and str(name).strip():
            canonical = resolve_dataset_name(name)
            result: dict[str, Any] = {
                "dataset": DATASET_CATALOG[canonical],
                "canonical_metrics": CANONICAL_METRICS,
                "lakehouse_tables": tables_info,
            }
        else:
            result = {
                "datasets": list(DATASET_CATALOG.values()),
                "canonical_metrics": CANONICAL_METRICS,
                "lakehouse_tables": tables_info,
            }
        if pipeline_error:
            result["pipeline_warning"] = pipeline_error

        record_tool_outcome(SERVER_NAME, "describe_dataset", "success")
        return result
    except Exception:
        record_tool_outcome(SERVER_NAME, "describe_dataset", "error")
        raise


@mcp.tool()
async def read_crm(
    account_id: str | None = None,
    region: str | None = None,
    segment: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Read customer account records from Postgres `crm.accounts` (read-only).

    When to use:
        Look up customer profile details (display_name, region, segment, status, credit_vnd)
        by exact `account_id` or filter accounts by `region` and/or `segment`.
    Parameters:
        account_id: Optional exact account ID (e.g. `C-1001`).
        region: Optional Vietnamese region name (exact match, e.g. `Hà Nội`, `TP.HCM`).
        segment: Optional segment filter (`sme`, `mid`, `enterprise`).
        limit: Maximum rows to return (clamped to 1..100, default 20).
    Permissions:
        Allowed for `viewer`, `analyst`, and `admin`. Denied for `research`.
    """
    authorize_mcp_tool(SERVER_NAME, "read_crm", _jwt_secret())
    try:
        safe_limit = clamp_limit(limit, 1, 100)
        clauses: list[str] = []
        params: list[Any] = []

        if account_id is not None and str(account_id).strip():
            clauses.append("id = %s")
            params.append(str(account_id).strip())
        if region is not None and str(region).strip():
            clauses.append("region = %s")
            params.append(str(region).strip())
        if segment is not None and str(segment).strip():
            seg = str(segment).strip().lower()
            if seg not in VALID_SEGMENTS:
                raise ValueError(
                    f"Invalid segment {segment!r}; expected one of: {sorted(VALID_SEGMENTS)}"
                )
            clauses.append("segment = %s")
            params.append(seg)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            "SELECT id, display_name, region, segment, status, credit_vnd, updated_at "
            f"FROM crm.accounts {where_sql} ORDER BY id ASC LIMIT %s"
        )
        params.append(safe_limit)

        rows = await asyncio.to_thread(_pg_query_rows, sql, params)
        record_tool_outcome(SERVER_NAME, "read_crm", "success")
        return {
            "table": "crm.accounts",
            "count": len(rows),
            "accounts": rows,
        }
    except Exception:
        record_tool_outcome(SERVER_NAME, "read_crm", "error")
        raise


@mcp.tool()
async def read_erp(
    account_id: str | None = None,
    kind: str = "orders",
    status: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Read transactional ERP orders or credit requests from Postgres (read-only).

    When to use:
        Inspect individual orders (`kind="orders"`) or credit limit requests
        (`kind="credit_requests"`) for an account or status. For aggregate published totals
        with `gold_version`, prefer `query_gold`.
    Parameters:
        account_id: Optional exact account ID (e.g. `C-1001`).
        kind: Table selector — either `"orders"` (default) or `"credit_requests"`.
        status: Optional status filter (`draft|confirmed|paid` for orders;
            `submitted|approved|rejected` for credit_requests).
        limit: Maximum rows to return (clamped to 1..100, default 20).
    Permissions:
        Restricted to `analyst` and `admin` ONLY. Denied (`FORBIDDEN`) for `viewer` and `research`.
    """
    authorize_mcp_tool(SERVER_NAME, "read_erp", _jwt_secret())
    try:
        clean_kind = str(kind).strip().lower()
        if clean_kind not in VALID_ERP_KINDS:
            raise ValueError(
                f"Invalid kind {kind!r}; expected 'orders' or 'credit_requests'"
            )
        safe_limit = clamp_limit(limit, 1, 100)

        clauses: list[str] = []
        params: list[Any] = []
        if account_id is not None and str(account_id).strip():
            clauses.append("account_id = %s")
            params.append(str(account_id).strip())

        if status is not None and str(status).strip():
            clean_status = str(status).strip().lower()
            valid_statuses = (
                VALID_ORDER_STATUSES if clean_kind == "orders" else VALID_CREDIT_STATUSES
            )
            if clean_status not in valid_statuses:
                raise ValueError(
                    f"Invalid status {status!r} for {clean_kind}; "
                    f"expected one of: {sorted(valid_statuses)}"
                )
            clauses.append("status = %s")
            params.append(clean_status)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        if clean_kind == "orders":
            sql = (
                "SELECT id, account_id, amount_vnd, status, updated_at "
                f"FROM erp.orders {where_sql} ORDER BY updated_at DESC, id ASC LIMIT %s"
            )
        else:
            sql = (
                "SELECT id, account_id, requested_vnd, reason, status, idempotency_key, updated_at "
                f"FROM erp.credit_requests {where_sql} ORDER BY updated_at DESC, id ASC LIMIT %s"
            )
        params.append(safe_limit)

        rows = await asyncio.to_thread(_pg_query_rows, sql, params)
        record_tool_outcome(SERVER_NAME, "read_erp", "success")
        return {
            "table": f"erp.{clean_kind}",
            "kind": clean_kind,
            "count": len(rows),
            "records": rows,
        }
    except Exception:
        record_tool_outcome(SERVER_NAME, "read_erp", "error")
        raise


@mcp.tool()
async def query_gold(
    view: str = "account_facts",
    account_id: str | None = None,
) -> dict[str, Any]:
    """Query published Lakehouse Gold analytics (`account_facts` or `region_summary`).

    When to use:
        Use this as the canonical source of truth for confirmed order counts,
        `confirmed_total_vnd`, `open_credit_requests`, regional totals, and `gold_version`.
    Parameters:
        view: `"account_facts"` (default) or `"region_summary"`.
        account_id: Optional exact account ID (used when `view="account_facts"`). When omitted
            for `account_facts`, returns the top 20 accounts ordered by `confirmed_total_vnd DESC`.
    Permissions:
        Allowed for `viewer`, `analyst`, and `admin`. Denied for `research`.
    """
    authorize_mcp_tool(SERVER_NAME, "query_gold", _jwt_secret())
    try:
        clean_view = str(view).strip().lower()
        if clean_view not in VALID_GOLD_VIEWS:
            raise ValueError(
                f"Invalid view {view!r}; expected 'account_facts' or 'region_summary'"
            )

        if clean_view == "region_summary":
            data = await _pipeline_get("/gold/region_summary")
            record_tool_outcome(SERVER_NAME, "query_gold", "success")
            return {
                "view": "region_summary",
                "gold_version": int(data["gold_version"]),
                "regions": data.get("regions", []),
            }

        if account_id is not None and str(account_id).strip():
            clean_id = str(account_id).strip()
            try:
                fact = await _pipeline_get(f"/facts/{clean_id}")
            except LookupError as exc:
                raise ValueError(
                    f"Account {clean_id!r} not found in published Gold: {exc}"
                ) from exc
            record_tool_outcome(SERVER_NAME, "query_gold", "success")
            return {
                "view": "account_facts",
                "gold_version": int(fact["gold_version"]),
                "account": fact,
            }

        pub = await _pipeline_get("/publication")
        sql = (
            "SELECT account_id, display_name, region, segment, status, credit_vnd, "
            "confirmed_orders_count, confirmed_total_vnd, open_credit_requests, "
            "gold_version, updated_at "
            "FROM serving.account_features "
            "ORDER BY confirmed_total_vnd DESC, account_id ASC LIMIT 20"
        )
        rows = await asyncio.to_thread(_pg_query_rows, sql, [])
        record_tool_outcome(SERVER_NAME, "query_gold", "success")
        return {
            "view": "account_facts",
            "gold_version": int(pub["gold_version"]),
            "count": len(rows),
            "accounts": rows,
        }
    except Exception:
        record_tool_outcome(SERVER_NAME, "query_gold", "error")
        raise


@mcp.tool()
async def get_lineage(limit: int = 20) -> dict[str, Any]:
    """Fetch recent OpenLineage pipeline run events and the latest Gold publication manifest.

    When to use:
        Inspect pipeline freshness, `gold_version`, CDC delay, recent Bronze/Silver/Contract/Gold
        runs, and output row counts.
    Parameters:
        limit: Number of most recent OpenLineage events to return (clamped to 1..100, default 20).
    Permissions:
        Allowed for `viewer`, `analyst`, and `admin`. Denied for `research`.
    """
    authorize_mcp_tool(SERVER_NAME, "get_lineage", _jwt_secret())
    try:
        safe_limit = clamp_limit(limit, 1, 100)
        lineage_resp = await _pipeline_get("/lineage/events", params={"limit": safe_limit})
        publication: dict[str, Any] | None = None
        try:
            publication = await _pipeline_get("/publication")
        except LookupError:
            publication = None

        events = lineage_resp.get("events", [])
        record_tool_outcome(SERVER_NAME, "get_lineage", "success")
        return {
            "gold_version": int(publication["gold_version"]) if publication else None,
            "publication": publication,
            "count": len(events),
            "events": events,
        }
    except Exception:
        record_tool_outcome(SERVER_NAME, "get_lineage", "error")
        raise


app = create_mcp_app(SERVER_NAME, mcp)

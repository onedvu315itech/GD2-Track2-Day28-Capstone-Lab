"""Shared Streamable HTTP MCP server factory, header ContextVar, and Prometheus metrics."""

from __future__ import annotations

import contextvars
import inspect
import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Response
from mcp.server.fastmcp import FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from .auth import ForbiddenError, UnauthorizedError, authorize_tool

logger = logging.getLogger("vin_day28.mcp_http")

_request_headers_var: contextvars.ContextVar[dict[str, str]] = contextvars.ContextVar(
    "mcp_request_headers",
    default={},
)

MCP_TOOL_CALLS_TOTAL = Counter(
    "day28_mcp_tool_calls_total",
    "Total MCP tool calls partitioned by server, tool, and outcome.",
    ["server", "tool", "outcome"],
)

AGENT_TOOL_DENIED_TOTAL = Counter(
    "day28_agent_tool_denied_total",
    "Total denied MCP/agent tool calls partitioned by tool and caller role.",
    ["tool", "role"],
)


def get_request_headers() -> dict[str, str]:
    """Return a copy of the current HTTP request's lowercased headers."""
    return dict(_request_headers_var.get())


def record_tool_outcome(server_name: str, tool_name: str, outcome: str) -> None:
    """Increment `day28_mcp_tool_calls_total` for a completed tool invocation."""
    MCP_TOOL_CALLS_TOTAL.labels(server=server_name, tool=tool_name, outcome=outcome).inc()


def authorize_mcp_tool(server_name: str, tool_name: str, secret: str) -> dict[str, Any]:
    """Verify JWT & RBAC for the active MCP request; increments denied metrics on failure."""
    headers = get_request_headers()
    try:
        return authorize_tool(tool_name=tool_name, headers=headers, secret=secret)
    except UnauthorizedError as exc:
        MCP_TOOL_CALLS_TOTAL.labels(
            server=server_name, tool=tool_name, outcome="unauthorized"
        ).inc()
        AGENT_TOOL_DENIED_TOTAL.labels(tool=tool_name, role="anonymous").inc()
        logger.warning("Unauthorized MCP call server=%s tool=%s: %s", server_name, tool_name, exc)
        raise PermissionError(f"UNAUTHORIZED: {exc}") from exc
    except ForbiddenError as exc:
        role = exc.role or "unknown"
        MCP_TOOL_CALLS_TOTAL.labels(
            server=server_name, tool=tool_name, outcome="forbidden"
        ).inc()
        AGENT_TOOL_DENIED_TOTAL.labels(tool=tool_name, role=role).inc()
        logger.warning(
            "Forbidden MCP call server=%s tool=%s role=%s: %s",
            server_name,
            tool_name,
            role,
            exc,
        )
        raise PermissionError(f"FORBIDDEN: {exc}") from exc


class MCPHeaderMiddleware:
    """ASGI middleware capturing HTTP headers into a ContextVar and normalizing /mcp requests."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        raw_headers = list(scope.get("headers", []))
        headers_dict: dict[str, str] = {}
        for k, v in raw_headers:
            headers_dict[k.decode("latin-1").lower()] = v.decode("latin-1")

        updated_scope = dict(scope)
        path = updated_scope.get("path", "")
        if path == "/mcp/":
            updated_scope["path"] = "/mcp"
            path = "/mcp"

        # Ensure direct JSON-RPC POST /mcp callers (curl/httpx) are accepted by Streamable HTTP.
        if path == "/mcp" and str(updated_scope.get("method", "")).upper() == "POST":
            accept_val = headers_dict.get("accept", "").lower()
            if "application/json" not in accept_val or "text/event-stream" not in accept_val:
                new_headers = [
                    (k, v) for (k, v) in raw_headers if k.decode("latin-1").lower() != "accept"
                ]
                new_headers.append((b"accept", b"application/json, text/event-stream"))
                updated_scope["headers"] = new_headers
                headers_dict["accept"] = "application/json, text/event-stream"

        token = _request_headers_var.set(headers_dict)
        try:
            await self.app(updated_scope, receive, send)
        finally:
            _request_headers_var.reset(token)


def create_fastmcp(server_name: str, instructions: str = "") -> FastMCP:
    """Construct a stateless JSON-response FastMCP instance safe for Docker container hostnames."""
    kwargs: dict[str, Any] = {
        "stateless_http": True,
        "json_response": True,
        "streamable_http_path": "/mcp",
    }
    if instructions:
        kwargs["instructions"] = instructions

    # Disable DNS rebinding protection so internal Docker hosts (e.g., Host: mcp-data:8000) work.
    try:
        from mcp.server.transport_security import TransportSecuritySettings

        kwargs["transport_security"] = TransportSecuritySettings(
            enable_dns_rebinding_protection=False
        )
    except Exception:
        pass

    # Filter kwargs defensively against the installed FastMCP __init__ signature.
    try:
        sig = inspect.signature(FastMCP.__init__)
        has_var_kw = any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
        )
        if not has_var_kw:
            kwargs = {k: v for k, v in kwargs.items() if k in sig.parameters}
    except (TypeError, ValueError):
        pass

    return FastMCP(server_name, **kwargs)


def create_mcp_app(server_name: str, mcp: FastMCP) -> FastAPI:
    """Mount a FastMCP Streamable HTTP app onto FastAPI with /health, /metrics, and lifespan."""
    # Build the Streamable HTTP sub-app up front so mcp.session_manager is initialized.
    mcp_subapp = mcp.streamable_http_app()

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        async with mcp.session_manager.run():
            yield

    app = FastAPI(title=f"vin-day28 {server_name}", version="1.0.0", lifespan=lifespan)
    app.add_middleware(MCPHeaderMiddleware)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "service": server_name}

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    # Mount at "/" so mcp_subapp serves its configured "/mcp" endpoint without 307 redirects.
    app.mount("/", mcp_subapp)
    return app

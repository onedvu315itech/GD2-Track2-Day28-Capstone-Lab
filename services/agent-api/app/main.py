"""FastAPI entrypoint for vin-day28 agent-api (port 28101 -> 8000)."""

from __future__ import annotations

import asyncio
import hmac
import logging
import uuid
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from app.agent import (
    AGENT_TOOL_DENIED_TOTAL,
    AgentService,
    NoPendingInterruptError,
    ThreadNotFoundError,
)
from app.config import (
    SERVICE_NAME,
    get_admin_password,
    get_analyst_password,
    get_jwt_secret,
    get_jwt_ttl_seconds,
    get_viewer_password,
)
from app.tools_client import (
    ToolExecutionError,
    ToolPermissionError,
    ToolValidationError,
    normalize_tool_name,
    sanitize_error_text,
)
from shared.auth import (
    TOOL_ROLES,
    ForbiddenError,
    UnauthorizedError,
    extract_bearer_token,
    issue_token,
    verify_token,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("vin_day28.agent_api")
# Prevent third-party HTTP clients from logging headers or tokens.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

APPROVAL_ROLES: frozenset[str] = frozenset({"analyst", "admin"})

agent_service = AgentService()


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=1, max_length=64)
    password: str = Field(..., min_length=1, max_length=256)


class ChatRequest(BaseModel):
    message: str = Field(..., min_length=1, max_length=16000)
    thread_id: str | None = Field(default=None, max_length=128)


class ResumeRequest(BaseModel):
    thread_id: str = Field(..., min_length=1, max_length=128)
    approve: bool


class ToolCallRequest(BaseModel):
    tool: str = Field(..., min_length=1, max_length=128)
    args: dict[str, Any] = Field(default_factory=dict)


def verify_login_credentials(username: str, password: str) -> str | None:
    """Validate username/password using constant-time comparison; return canonical role or None."""
    user = str(username or "").strip().lower()
    pw = str(password or "")
    if not user or not pw:
        return None

    expected_by_user = {
        "analyst": (get_analyst_password(), "analyst"),
        "viewer": (get_viewer_password(), "viewer"),
        "admin": (get_admin_password(), "admin"),
    }
    entry = expected_by_user.get(user)
    if entry is None:
        return None
    expected_pw, role = entry
    if not expected_pw:
        return None
    if hmac.compare_digest(pw.encode("utf-8"), expected_pw.encode("utf-8")):
        return role
    return None


def require_auth(request: Request) -> tuple[dict[str, Any], str]:
    """FastAPI dependency: verify HS256 Bearer JWT and return (claims, raw_token)."""
    secret = get_jwt_secret()
    try:
        token = extract_bearer_token(request.headers)
        claims = verify_token(token, secret)
        return claims, token
    except UnauthorizedError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    except ForbiddenError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await asyncio.to_thread(agent_service.startup)
    try:
        yield
    finally:
        await asyncio.to_thread(agent_service.shutdown)


app = FastAPI(
    title="vin-day28 agent-api",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/auth/login")
async def auth_login(payload: LoginRequest) -> dict[str, str]:
    role = verify_login_credentials(payload.username, payload.password)
    if role is None:
        raise HTTPException(status_code=401, detail="Invalid username or password")

    secret = get_jwt_secret()
    if not secret:
        raise HTTPException(status_code=500, detail="JWT_SECRET is not configured")

    sub = payload.username.strip().lower()
    token = issue_token(
        sub=sub,
        role=role,
        secret=secret,
        ttl_seconds=get_jwt_ttl_seconds(),
    )
    return {
        "access_token": token,
        "token_type": "bearer",
        "role": role,
    }


@app.post("/chat")
async def chat(
    payload: ChatRequest,
    auth: tuple[dict[str, Any], str] = Depends(require_auth),
) -> dict[str, Any]:
    claims, token = auth
    clean_message = payload.message.strip()
    if not clean_message:
        raise HTTPException(status_code=400, detail="message must not be empty")

    thread_id = (payload.thread_id or "").strip() or uuid.uuid4().hex
    try:
        return await asyncio.to_thread(
            agent_service.run_chat,
            clean_message,
            thread_id,
            claims,
            token,
        )
    except Exception as exc:
        logger.error("POST /chat failed for sub=%s: %s", claims.get("sub"), sanitize_error_text(str(exc)))
        raise HTTPException(status_code=502, detail=f"Agent execution failed: {sanitize_error_text(str(exc))}") from exc


@app.post("/chat/resume")
async def chat_resume(
    payload: ResumeRequest,
    auth: tuple[dict[str, Any], str] = Depends(require_auth),
) -> dict[str, Any]:
    claims, token = auth
    role = str(claims.get("role") or "")
    if role not in APPROVAL_ROLES:
        AGENT_TOOL_DENIED_TOTAL.labels(tool="create_credit_request", role=role or "unknown").inc()
        raise HTTPException(
            status_code=403,
            detail=f"Role {role!r} is not allowed to approve or resume credit requests",
        )

    thread_id = payload.thread_id.strip()
    if not thread_id:
        raise HTTPException(status_code=400, detail="thread_id must not be empty")

    try:
        return await asyncio.to_thread(
            agent_service.resume_chat,
            thread_id,
            payload.approve,
            claims,
            token,
        )
    except ThreadNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except NoPendingInterruptError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        logger.error("POST /chat/resume failed for sub=%s: %s", claims.get("sub"), sanitize_error_text(str(exc)))
        raise HTTPException(status_code=502, detail=f"Agent resume failed: {sanitize_error_text(str(exc))}") from exc


@app.get("/threads/{thread_id}")
async def get_thread(
    thread_id: str,
    auth: tuple[dict[str, Any], str] = Depends(require_auth),
) -> dict[str, Any]:
    claims, _token = auth
    clean_id = thread_id.strip()
    if not clean_id:
        raise HTTPException(status_code=404, detail="Thread not found")

    try:
        state = await asyncio.to_thread(agent_service.get_thread_state, clean_id, claims)
    except Exception as exc:
        logger.error("GET /threads/%s failed: %s", clean_id, sanitize_error_text(str(exc)))
        raise HTTPException(status_code=500, detail="Failed to read thread state") from exc

    if state is None:
        raise HTTPException(status_code=404, detail="Thread not found")
    return state


@app.post("/tools/call")
async def tools_call(
    payload: ToolCallRequest,
    auth: tuple[dict[str, Any], str] = Depends(require_auth),
) -> dict[str, Any]:
    claims, token = auth
    role = str(claims.get("role") or "")
    tool_name = normalize_tool_name(payload.tool)

    if tool_name not in TOOL_ROLES:
        raise HTTPException(status_code=404, detail=f"Unknown tool: {payload.tool!r}")

    if role not in TOOL_ROLES[tool_name]:
        AGENT_TOOL_DENIED_TOTAL.labels(tool=tool_name, role=role or "unknown").inc()
        raise HTTPException(
            status_code=403,
            detail=f"Role {role!r} is not allowed to call tool {tool_name!r}",
        )

    try:
        result = await asyncio.to_thread(
            agent_service.tools_client.call_tool_direct,
            tool_name,
            payload.args,
            token,
        )
        return {"tool": tool_name, "result": result}
    except ToolPermissionError as exc:
        AGENT_TOOL_DENIED_TOTAL.labels(tool=tool_name, role=role or "unknown").inc()
        raise HTTPException(status_code=403, detail=sanitize_error_text(str(exc))) from exc
    except ToolValidationError as exc:
        raise HTTPException(status_code=400, detail=sanitize_error_text(str(exc))) from exc
    except ToolExecutionError as exc:
        raise HTTPException(status_code=502, detail=sanitize_error_text(str(exc))) from exc


@app.get("/sandbox/probe")
async def sandbox_probe(
    auth: tuple[dict[str, Any], str] = Depends(require_auth),
) -> dict[str, Any]:
    _claims, _token = auth
    try:
        return await asyncio.to_thread(agent_service.tools_client.probe_sandbox)
    except ToolExecutionError as exc:
        raise HTTPException(status_code=502, detail=sanitize_error_text(str(exc))) from exc


if __name__ == "__main__":  # pragma: no cover
    import uvicorn

    uvicorn.run("app.main:app", host="0.0.0.0", port=8000)

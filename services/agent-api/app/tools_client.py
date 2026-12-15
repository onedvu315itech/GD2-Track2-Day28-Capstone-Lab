"""Downstream tool clients for LiteLLM /mcp, sandbox-runner, and A2A research-agent."""

from __future__ import annotations

import hashlib
import json
import re
import threading
import time
import uuid
from typing import Any

import httpx

from app.config import (
    SERVICE_NAME,
    get_a2a_token,
    get_litellm_url,
    get_research_agent_url,
    get_sandbox_token,
    get_sandbox_url,
    resolve_litellm_api_key,
)

MCP_TOOL_SERVER_ALIAS: dict[str, str] = {
    "describe_dataset": "mcp_data",
    "read_crm": "mcp_data",
    "read_erp": "mcp_data",
    "query_gold": "mcp_data",
    "get_lineage": "mcp_data",
    "search_documents": "mcp_knowledge",
    "get_document": "mcp_knowledge",
    "create_credit_request": "mcp_actions",
}

ALL_MCP_ALIASES: tuple[str, ...] = ("mcp_data", "mcp_knowledge", "mcp_actions")

_PREFIX_RE = re.compile(r"^(?:mcp_data|mcp_knowledge|mcp_actions|mcp_[a-z0-9_]+)[-_./](.+)$")

_DENY_KEYWORDS: tuple[str, ...] = (
    "forbidden",
    "denied",
    "unauthorized",
    "not allowed",
    "permission",
    "insufficient",
    "403",
    "401",
    "không có quyền",
    "từ chối",
)

_VALIDATION_KEYWORDS: tuple[str, ...] = (
    "invalid",
    "must be",
    "does not exist",
    "not found",
    "non-empty",
    "between",
    "at most",
    "strictly positive",
)


class ToolClientError(RuntimeError):
    """Base error raised by downstream tool calls."""


class ToolPermissionError(ToolClientError):
    """Raised when a downstream tool denies access (RBAC/JWT 401/403)."""


class ToolValidationError(ToolClientError):
    """Raised when tool arguments fail downstream validation."""


class ToolExecutionError(ToolClientError):
    """Raised when a downstream tool or transport fails."""


def sanitize_error_text(text: str) -> str:
    """Strip any bearer tokens, sk- keys, or JWTs from error text before returning/logging."""
    msg = str(text or "").strip()
    msg = re.sub(r"(Bearer\s+)[^\s\"']+", r"\1[REDACTED]", msg)
    msg = re.sub(r"\bsk-[A-Za-z0-9_-]{8,}", "[REDACTED]", msg)
    msg = re.sub(
        r"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b",
        "[REDACTED]",
        msg,
    )
    return msg[:600]


def normalize_tool_name(name: str) -> str:
    """Strip LiteLLM MCP server prefix (`mcp_data-`, `mcp_knowledge-`, `mcp_actions-`) -> short name."""
    clean = str(name or "").strip()
    if not clean:
        return ""
    if clean in MCP_TOOL_SERVER_ALIAS:
        return clean
    match = _PREFIX_RE.match(clean)
    if match:
        candidate = match.group(1).strip()
        if candidate:
            return candidate
    for short in MCP_TOOL_SERVER_ALIAS:
        if (
            clean.endswith(f"-{short}")
            or clean.endswith(f"_{short}")
            or clean.endswith(f"/{short}")
            or clean.endswith(f".{short}")
        ):
            return short
    return clean


def derive_intent_idempotency_key(
    sub: str,
    account_id: str,
    requested_vnd: int,
    reason: str,
) -> str:
    """Derive a deterministic idempotency key (`cr-<24 hex>`) stable across retries of the same intent."""
    norm_sub = str(sub or "").strip().lower()
    norm_acc = str(account_id or "").strip().upper()
    norm_amount = int(requested_vnd)
    norm_reason = " ".join(str(reason or "").strip().lower().split())
    canonical = f"{norm_sub}|{norm_acc}|{norm_amount}|{norm_reason}"
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"cr-{digest[:24]}"


def parse_mcp_response(body: str, content_type: str = "") -> dict[str, Any]:
    """Parse an MCP Streamable HTTP response (either application/json or text/event-stream)."""
    text = (body or "").strip()
    if not text:
        return {}

    is_sse = (
        "text/event-stream" in (content_type or "").lower()
        or text.startswith("event:")
        or text.startswith("data:")
    )
    if not is_sse and text.startswith("{"):
        try:
            parsed = json.loads(text)
            return parsed if isinstance(parsed, dict) else {}
        except json.JSONDecodeError:
            pass

    candidates: list[dict[str, Any]] = []
    data_lines: list[str] = []

    def _flush() -> None:
        if not data_lines:
            return
        chunk = "\n".join(data_lines).strip()
        data_lines.clear()
        if not chunk or chunk == "[DONE]":
            return
        try:
            obj = json.loads(chunk)
        except json.JSONDecodeError:
            return
        if isinstance(obj, dict):
            candidates.append(obj)

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            _flush()
            continue
        if line.startswith("data:"):
            data_lines.append(line[len("data:") :].lstrip())
    _flush()

    if not candidates and text.startswith("{"):
        try:
            obj = json.loads(text)
            if isinstance(obj, dict):
                candidates.append(obj)
        except json.JSONDecodeError:
            pass

    for obj in reversed(candidates):
        if "result" in obj or "error" in obj:
            return obj
    return candidates[-1] if candidates else {}


def extract_mcp_result(rpc_data: dict[str, Any]) -> tuple[bool, Any, str]:
    """Extract `(is_error, parsed_payload, raw_text)` from an MCP JSON-RPC response."""
    if not isinstance(rpc_data, dict):
        return True, None, "Invalid MCP response"
    if rpc_data.get("error"):
        err = rpc_data["error"]
        err_text = (
            err.get("message", json.dumps(err, ensure_ascii=False))
            if isinstance(err, dict)
            else str(err)
        )
        return True, err, err_text

    res = rpc_data.get("result")
    if not isinstance(res, dict):
        return False, res, str(res or "")

    is_err = bool(res.get("isError"))
    structured = res.get("structuredContent")
    content = res.get("content")
    texts: list[str] = []
    if isinstance(content, list):
        for item in content:
            if isinstance(item, dict) and isinstance(item.get("text"), str):
                texts.append(item["text"])
    raw_text = "\n".join(texts).strip()

    if structured is not None and not is_err:
        return False, structured, raw_text or json.dumps(structured, ensure_ascii=False)

    if len(texts) == 1:
        try:
            return is_err, json.loads(texts[0]), raw_text
        except json.JSONDecodeError:
            return is_err, texts[0], raw_text

    if len(texts) > 1:
        parsed_items: list[Any] = []
        all_json = True
        for chunk in texts:
            try:
                parsed_items.append(json.loads(chunk))
            except json.JSONDecodeError:
                all_json = False
                break
        if all_json:
            return is_err, parsed_items, raw_text
        return is_err, raw_text, raw_text

    return is_err, res, raw_text


def _match_listed_tool_name(listed_names: list[str], short_name: str) -> str | None:
    for name in listed_names:
        if name == short_name:
            return name
    for name in listed_names:
        if (
            name.endswith(f"-{short_name}")
            or name.endswith(f"_{short_name}")
            or name.endswith(f"/{short_name}")
            or name.endswith(f".{short_name}")
        ):
            return name
    return None


class ToolsClient:
    """Synchronous HTTP client wrapper for LiteLLM /mcp, sandbox-runner, and research-agent."""

    def __init__(
        self,
        cache_ttl_seconds: float = 300.0,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._cache_ttl = cache_ttl_seconds
        self._http_client = http_client
        self._lock = threading.Lock()
        self._tool_name_cache: dict[str, str] = {}
        self._cache_expires_at: float = 0.0

    def _post_mcp_jsonrpc(
        self,
        url: str,
        method: str,
        params: dict[str, Any],
        headers: dict[str, str],
        timeout: float = 30.0,
    ) -> tuple[int, dict[str, Any], str]:
        rpc_body = {
            "jsonrpc": "2.0",
            "id": str(uuid.uuid4().hex[:10]),
            "method": method,
            "params": params,
        }
        req_headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            **headers,
        }

        def _do(client: httpx.Client) -> tuple[int, dict[str, Any], str]:
            resp = client.post(url, headers=req_headers, json=rpc_body)

            if resp.status_code == 400 and "session" in (resp.text or "").lower():
                init_resp = client.post(
                    url,
                    headers=req_headers,
                    json={
                        "jsonrpc": "2.0",
                        "id": "init-0",
                        "method": "initialize",
                        "params": {
                            "protocolVersion": "2025-03-26",
                            "capabilities": {},
                            "clientInfo": {"name": SERVICE_NAME, "version": "1.0.0"},
                        },
                    },
                )
                if init_resp.status_code == 200:
                    session_id = (
                        init_resp.headers.get("mcp-session-id")
                        or init_resp.headers.get("Mcp-Session-Id")
                    )
                    sess_headers = dict(req_headers)
                    if session_id:
                        sess_headers["Mcp-Session-Id"] = session_id
                    client.post(
                        url,
                        headers=sess_headers,
                        json={
                            "jsonrpc": "2.0",
                            "method": "notifications/initialized",
                            "params": {},
                        },
                    )
                    resp = client.post(url, headers=sess_headers, json=rpc_body)

            parsed = parse_mcp_response(resp.text, resp.headers.get("content-type", ""))
            return resp.status_code, parsed, resp.text

        if self._http_client is not None:
            return _do(self._http_client)

        with httpx.Client(timeout=httpx.Timeout(connect=5.0, read=timeout, write=10.0, pool=5.0)) as client:
            return _do(client)

    def discover_mcp_tools(self, user_jwt: str, force_refresh: bool = False) -> dict[str, str]:
        """Discover short_name -> LiteLLM /mcp tool name mapping with 5-minute TTL cache."""
        now = time.monotonic()
        with self._lock:
            if not force_refresh and self._tool_name_cache and now < self._cache_expires_at:
                return dict(self._tool_name_cache)

        api_key = resolve_litellm_api_key()
        if not api_key:
            return {}

        headers = {
            "Authorization": f"Bearer {api_key}",
            **{f"x-mcp-{alias}-authorization": f"Bearer {user_jwt}" for alias in ALL_MCP_ALIASES},
        }
        mcp_url = f"{get_litellm_url()}/mcp"
        mapping: dict[str, str] = {}
        try:
            status, rpc_data, _ = self._post_mcp_jsonrpc(
                mcp_url,
                "tools/list",
                {},
                headers=headers,
                timeout=20.0,
            )
            if status == 200 and isinstance(rpc_data.get("result"), dict):
                tools_raw = rpc_data["result"].get("tools") or []
                listed_names = [
                    str(item.get("name"))
                    for item in tools_raw
                    if isinstance(item, dict) and item.get("name")
                ]
                for short in MCP_TOOL_SERVER_ALIAS:
                    found = _match_listed_tool_name(listed_names, short)
                    if found:
                        mapping[short] = found
        except Exception:
            mapping = {}

        if mapping:
            with self._lock:
                self._tool_name_cache = dict(mapping)
                self._cache_expires_at = time.monotonic() + self._cache_ttl
        return mapping

    def resolve_mcp_tool_name(self, short_name: str, user_jwt: str) -> str:
        """Resolve short MCP tool name to the exact LiteLLM /mcp name (with static prefix fallback)."""
        clean_short = normalize_tool_name(short_name)
        discovered = self.discover_mcp_tools(user_jwt)
        if clean_short in discovered:
            return discovered[clean_short]
        alias = MCP_TOOL_SERVER_ALIAS.get(clean_short)
        if alias:
            return f"{alias}-{clean_short}"
        return clean_short

    def call_mcp_tool(
        self,
        short_name: str,
        arguments: dict[str, Any],
        user_jwt: str,
    ) -> Any:
        """Invoke one of the 8 MCP tools through LiteLLM /mcp, forwarding the caller's JWT."""
        clean_short = normalize_tool_name(short_name)
        alias = MCP_TOOL_SERVER_ALIAS.get(clean_short)
        if not alias:
            raise ToolValidationError(f"Unknown MCP tool: {short_name!r}")

        api_key = resolve_litellm_api_key()
        if not api_key:
            raise ToolExecutionError("LITELLM_KEY_AGENT_API is not configured")

        gw_tool_name = self.resolve_mcp_tool_name(clean_short, user_jwt)
        mcp_url = f"{get_litellm_url()}/mcp"
        headers = {
            "Authorization": f"Bearer {api_key}",
            f"x-mcp-{alias}-authorization": f"Bearer {user_jwt}",
        }
        clean_args = {k: v for k, v in (arguments or {}).items() if v is not None}

        try:
            status, rpc_data, raw_body = self._post_mcp_jsonrpc(
                mcp_url,
                "tools/call",
                {"name": gw_tool_name, "arguments": clean_args},
                headers=headers,
                timeout=35.0,
            )
        except Exception as exc:
            raise ToolExecutionError(f"MCP call {clean_short} transport error: {sanitize_error_text(str(exc))}") from exc

        if status in (401, 403):
            raise ToolPermissionError(
                f"MCP {clean_short} denied (HTTP {status}): {sanitize_error_text(raw_body)}"
            )

        is_err, payload, raw_text = extract_mcp_result(rpc_data)
        if status != 200 or is_err:
            err_msg = sanitize_error_text(
                raw_text
                or (json.dumps(payload, ensure_ascii=False) if isinstance(payload, (dict, list)) else str(payload))
                or raw_body
                or f"HTTP {status}"
            )
            low = err_msg.lower()
            if any(kw in low for kw in _DENY_KEYWORDS):
                raise ToolPermissionError(f"MCP {clean_short} denied: {err_msg}")
            if any(kw in low for kw in _VALIDATION_KEYWORDS):
                raise ToolValidationError(f"MCP {clean_short} invalid arguments: {err_msg}")
            raise ToolExecutionError(f"MCP {clean_short} failed: {err_msg}")

        return payload

    def run_sandbox_python(self, code: str) -> dict[str, Any]:
        """Execute Python code in the isolated sandbox-runner service."""
        token = get_sandbox_token()
        if not token:
            raise ToolExecutionError("SANDBOX_TOKEN is not configured")

        clean_code = str(code or "")
        if not clean_code.strip() or len(clean_code) > 8000:
            raise ToolValidationError("code must be between 1 and 8000 characters")

        url = f"{get_sandbox_url()}/run"
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

        def _do(client: httpx.Client) -> httpx.Response:
            return client.post(url, headers=headers, json={"code": clean_code})

        try:
            if self._http_client is not None:
                resp = _do(self._http_client)
            else:
                with httpx.Client(timeout=httpx.Timeout(connect=5.0, read=25.0, write=10.0, pool=5.0)) as client:
                    resp = _do(client)
        except Exception as exc:
            raise ToolExecutionError(
                f"sandbox-runner /run failed: {sanitize_error_text(str(exc))}"
            ) from exc

        if resp.status_code in (401, 403):
            raise ToolPermissionError(f"sandbox-runner auth failed (HTTP {resp.status_code})")
        if resp.status_code in (400, 422):
            raise ToolValidationError(
                f"sandbox-runner rejected code (HTTP {resp.status_code}): {sanitize_error_text(resp.text)}"
            )
        if resp.status_code != 200:
            raise ToolExecutionError(
                f"sandbox-runner /run HTTP {resp.status_code}: {sanitize_error_text(resp.text)}"
            )
        data = resp.json()
        return data if isinstance(data, dict) else {"result": data}

    def probe_sandbox(self) -> dict[str, Any]:
        """Probe sandbox-runner kernel and OCI runtime (`GET /probe`)."""
        token = get_sandbox_token()
        if not token:
            raise ToolExecutionError("SANDBOX_TOKEN is not configured")

        url = f"{get_sandbox_url()}/probe"
        headers = {"Authorization": f"Bearer {token}"}

        def _do(client: httpx.Client) -> httpx.Response:
            return client.get(url, headers=headers)

        try:
            if self._http_client is not None:
                resp = _do(self._http_client)
            else:
                with httpx.Client(timeout=httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0)) as client:
                    resp = _do(client)
        except Exception as exc:
            raise ToolExecutionError(
                f"sandbox-runner /probe failed: {sanitize_error_text(str(exc))}"
            ) from exc

        if resp.status_code != 200:
            raise ToolExecutionError(
                f"sandbox-runner /probe HTTP {resp.status_code}: {sanitize_error_text(resp.text)}"
            )
        data = resp.json()
        if not isinstance(data, dict):
            raise ToolExecutionError("Invalid /probe response from sandbox-runner")
        return {
            "kernel": str(data.get("kernel") or ""),
            "runtime": str(data.get("runtime") or ""),
        }

    def ask_research_agent(self, question: str) -> dict[str, Any]:
        """Delegate policy research to the A2A research-agent (`POST /` JSON-RPC `message/send`)."""
        token = get_a2a_token()
        if not token:
            raise ToolExecutionError("A2A_TOKEN is not configured")

        clean_q = str(question or "").strip()
        if not clean_q:
            raise ToolValidationError("question must be a non-empty string")

        url = f"{get_research_agent_url()}/"
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }
        payload = {
            "jsonrpc": "2.0",
            "id": f"agent-api-{uuid.uuid4().hex[:12]}",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "parts": [{"kind": "text", "text": clean_q}],
                }
            },
        }

        def _do(client: httpx.Client) -> httpx.Response:
            return client.post(url, headers=headers, json=payload)

        try:
            if self._http_client is not None:
                resp = _do(self._http_client)
            else:
                with httpx.Client(timeout=httpx.Timeout(connect=5.0, read=60.0, write=10.0, pool=5.0)) as client:
                    resp = _do(client)
        except Exception as exc:
            raise ToolExecutionError(
                f"research-agent request failed: {sanitize_error_text(str(exc))}"
            ) from exc

        if resp.status_code in (401, 403):
            raise ToolPermissionError(f"research-agent auth failed (HTTP {resp.status_code})")
        if resp.status_code != 200:
            raise ToolExecutionError(
                f"research-agent HTTP {resp.status_code}: {sanitize_error_text(resp.text)}"
            )

        data = resp.json()
        if not isinstance(data, dict):
            raise ToolExecutionError("Invalid JSON-RPC response from research-agent")
        if data.get("error"):
            raise ToolExecutionError(
                f"research-agent RPC error: {sanitize_error_text(str(data['error']))}"
            )

        res = data.get("result") or {}
        status_obj = res.get("status") or {}
        state = str(status_obj.get("state") or "")
        answer = ""
        sources: list[str] = []

        for art in res.get("artifacts") or []:
            if not isinstance(art, dict):
                continue
            art_name = str(art.get("name") or "")
            parts = art.get("parts") or []
            if art_name == "answer":
                for part in parts:
                    if isinstance(part, dict) and isinstance(part.get("text"), str):
                        answer += part["text"]
            elif art_name == "sources":
                for part in parts:
                    if isinstance(part, dict) and isinstance(part.get("data"), dict):
                        raw_src = part["data"].get("sources") or []
                        if isinstance(raw_src, list):
                            sources.extend(str(s) for s in raw_src if s)

        if not answer:
            msg_parts = (status_obj.get("message") or {}).get("parts") or []
            for part in msg_parts:
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    answer += part["text"]

        if state == "failed":
            raise ToolExecutionError(
                f"research-agent task failed: {sanitize_error_text(answer or 'unknown error')}"
            )

        return {
            "task_id": str(res.get("id") or ""),
            "state": state or "completed",
            "answer": answer.strip(),
            "sources": sources,
        }

    def call_tool_direct(
        self,
        tool_name: str,
        args: dict[str, Any] | None,
        user_jwt: str,
    ) -> Any:
        """Direct RBAC-checked dispatch used by POST /tools/call across all 10 canonical tools."""
        short = normalize_tool_name(tool_name)
        params = dict(args or {})

        if short in MCP_TOOL_SERVER_ALIAS:
            return self.call_mcp_tool(short, params, user_jwt)
        if short == "run_python":
            return self.run_sandbox_python(code=str(params.get("code", "")))
        if short == "ask_research_agent":
            q = params.get("question")
            if q is None:
                q = params.get("query", "")
            return self.ask_research_agent(question=str(q))

        raise ToolValidationError(f"Unknown tool: {tool_name!r}")

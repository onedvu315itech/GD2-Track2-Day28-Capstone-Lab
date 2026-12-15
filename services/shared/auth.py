"""Pure-stdlib HS256 JWT authentication, RBAC matrix, and Qdrant role filter helpers.

Implements the two-layer auth contract from docs/API-SPEC.md:
- Algorithm is strictly pinned to HS256 (explicitly rejects "none" and any other alg).
- Issuer must be "vin-day28".
- Required claims: sub (non-empty str), role (in VALID_ROLES), exp (int > now).
- Canonical RBAC matrix across all 10 tools and 4 roles (viewer, analyst, admin, research).
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import os
import time
from pathlib import Path
from typing import Any, Mapping

JWT_ISSUER = "vin-day28"
JWT_ALGORITHM = "HS256"

VALID_ROLES: frozenset[str] = frozenset({"viewer", "analyst", "admin", "research"})

VALID_DOC_CATEGORIES: frozenset[str] = frozenset(
    {"credit", "order", "data", "ops", "privacy", "agent", "vendor"}
)

# Canonical RBAC matrix matching docs/API-SPEC.md exactly.
TOOL_ROLES: dict[str, frozenset[str]] = {
    "describe_dataset": frozenset({"viewer", "analyst", "admin", "research"}),
    "read_crm": frozenset({"viewer", "analyst", "admin"}),
    "read_erp": frozenset({"analyst", "admin"}),
    "query_gold": frozenset({"viewer", "analyst", "admin"}),
    "get_lineage": frozenset({"viewer", "analyst", "admin"}),
    "search_documents": frozenset({"viewer", "analyst", "admin", "research"}),
    "get_document": frozenset({"viewer", "analyst", "admin", "research"}),
    "create_credit_request": frozenset({"analyst", "admin"}),
    "run_python": frozenset({"viewer", "analyst", "admin"}),
    "ask_research_agent": frozenset({"analyst", "admin"}),
}

_ALLOWED_DOC_ROLES: dict[str, tuple[str, ...]] = {
    "viewer": ("viewer",),
    "analyst": ("viewer", "analyst"),
    "admin": ("viewer", "analyst", "admin"),
    "research": ("viewer", "analyst"),
}


class AuthError(Exception):
    """Base authentication/authorization error."""

    status_code: int = 401
    code: str = "AUTH_ERROR"

    def __init__(self, message: str, *, role: str | None = None) -> None:
        super().__init__(message)
        self.role = role


class UnauthorizedError(AuthError):
    """Raised when a bearer token is missing, malformed, expired, or has invalid signature/issuer."""

    status_code = 401
    code = "UNAUTHORIZED"


class ForbiddenError(AuthError):
    """Raised when an authenticated caller's role is invalid or lacks permission for a tool."""

    status_code = 403
    code = "FORBIDDEN"


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(segment: str) -> bytes:
    if not isinstance(segment, str) or not segment:
        raise UnauthorizedError("Malformed JWT segment")
    padding = "=" * (-len(segment) % 4)
    try:
        return base64.urlsafe_b64decode((segment + padding).encode("ascii"))
    except (ValueError, binascii.Error, UnicodeEncodeError) as exc:
        raise UnauthorizedError("Invalid base64url encoding in JWT") from exc


def allowed_doc_roles(role: str) -> list[str]:
    """Return the list of document `min_role` values visible to `role`."""
    if not isinstance(role, str) or role not in _ALLOWED_DOC_ROLES:
        raise ForbiddenError(f"Unknown or forbidden role: {role!r}", role=str(role))
    return list(_ALLOWED_DOC_ROLES[role])


def build_qdrant_search_filter(role: str, category: str | None = None) -> dict[str, Any]:
    """Build a Qdrant payload filter enforcing `min_role` RBAC and optional `category`."""
    must: list[dict[str, Any]] = [
        {"key": "min_role", "match": {"any": allowed_doc_roles(role)}}
    ]
    if category is not None:
        cat = str(category).strip().lower()
        if cat:
            if cat not in VALID_DOC_CATEGORIES:
                valid = ", ".join(sorted(VALID_DOC_CATEGORIES))
                raise ValueError(f"Invalid category {category!r}; expected one of: {valid}")
            must.append({"key": "category", "match": {"value": cat}})
    return {"must": must}


def build_qdrant_doc_filter(doc_id: str, role: str) -> dict[str, Any]:
    """Build a Qdrant payload filter fetching a single `doc_id` only if allowed for `role`."""
    clean_id = str(doc_id).strip() if doc_id is not None else ""
    if not clean_id:
        raise ValueError("doc_id must be a non-empty string")
    return {
        "must": [
            {"key": "doc_id", "match": {"value": clean_id}},
            {"key": "min_role", "match": {"any": allowed_doc_roles(role)}},
        ]
    }


def issue_token(
    sub: str,
    role: str,
    secret: str,
    ttl_seconds: int = 3600,
    now: int | None = None,
) -> str:
    """Mint a signed HS256 JWT with issuer 'vin-day28' and required claims."""
    if not isinstance(sub, str) or not sub.strip():
        raise ValueError("sub must be a non-empty string")
    if role not in VALID_ROLES:
        raise ValueError(f"Invalid role {role!r}; expected one of {sorted(VALID_ROLES)}")
    if not isinstance(secret, str) or not secret:
        raise ValueError("secret must be a non-empty string")
    if isinstance(ttl_seconds, bool) or not isinstance(ttl_seconds, int) or ttl_seconds <= 0:
        raise ValueError("ttl_seconds must be a positive integer")

    iat = int(time.time()) if now is None else int(now)
    exp = iat + ttl_seconds

    header = {"alg": JWT_ALGORITHM, "typ": "JWT"}
    payload = {
        "iss": JWT_ISSUER,
        "sub": sub.strip(),
        "role": role,
        "iat": iat,
        "exp": exp,
    }

    header_b64 = _b64url_encode(
        json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    payload_b64 = _b64url_encode(
        json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    sig_b64 = _b64url_encode(sig)
    return f"{header_b64}.{payload_b64}.{sig_b64}"


def verify_token(token: str, secret: str, now: int | None = None) -> dict[str, Any]:
    """Verify an HS256 JWT strictly; raises UnauthorizedError (401) or ForbiddenError (403)."""
    if not isinstance(secret, str) or not secret:
        raise UnauthorizedError("JWT secret is not configured")
    if not isinstance(token, str) or not token.strip():
        raise UnauthorizedError("Missing JWT token")

    parts = token.strip().split(".")
    if len(parts) != 3 or any(not p for p in parts):
        raise UnauthorizedError("Malformed JWT structure")

    header_b64, payload_b64, sig_b64 = parts

    try:
        header = json.loads(_b64url_decode(header_b64).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise UnauthorizedError("Invalid JWT header JSON") from exc

    if not isinstance(header, dict):
        raise UnauthorizedError("JWT header must be a JSON object")

    alg = header.get("alg")
    if alg != JWT_ALGORITHM:
        raise UnauthorizedError(f"Unsupported JWT algorithm: {alg!r}")

    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    expected_sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    provided_sig = _b64url_decode(sig_b64)
    if not hmac.compare_digest(provided_sig, expected_sig):
        raise UnauthorizedError("Invalid JWT signature")

    try:
        payload = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise UnauthorizedError("Invalid JWT payload JSON") from exc

    if not isinstance(payload, dict):
        raise UnauthorizedError("JWT payload must be a JSON object")

    if payload.get("iss") != JWT_ISSUER:
        raise UnauthorizedError("Invalid JWT issuer")

    sub = payload.get("sub")
    if not isinstance(sub, str) or not sub.strip():
        raise UnauthorizedError("Missing or empty sub claim")

    exp = payload.get("exp")
    if isinstance(exp, bool) or not isinstance(exp, int):
        raise UnauthorizedError("Missing or invalid exp claim")

    iat = payload.get("iat")
    if iat is not None and (isinstance(iat, bool) or not isinstance(iat, int)):
        raise UnauthorizedError("Invalid iat claim")

    current_ts = int(time.time()) if now is None else int(now)
    if exp <= current_ts:
        raise UnauthorizedError("JWT token has expired")

    role = payload.get("role")
    if not isinstance(role, str) or not role.strip():
        raise UnauthorizedError("Missing role claim")
    if role not in VALID_ROLES:
        raise ForbiddenError(f"Invalid role in JWT: {role!r}", role=role)

    return payload


def extract_bearer_token(headers: Mapping[str, str]) -> str:
    """Case-insensitively extract the Bearer token from HTTP headers."""
    auth_value: str | None = None
    for key, value in headers.items():
        if str(key).lower() == "authorization":
            auth_value = str(value)
            break

    if not auth_value or not auth_value.strip():
        raise UnauthorizedError("Missing Authorization header")

    parts = auth_value.strip().split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise UnauthorizedError("Authorization header must use Bearer scheme")

    return parts[1].strip()


def authorize_tool(
    tool_name: str,
    headers: Mapping[str, str],
    secret: str,
    now: int | None = None,
) -> dict[str, Any]:
    """Extract & verify JWT from headers and enforce RBAC for `tool_name`."""
    token = extract_bearer_token(headers)
    claims = verify_token(token, secret, now=now)
    role = claims["role"]

    allowed_roles = TOOL_ROLES.get(tool_name)
    if allowed_roles is None:
        raise ForbiddenError(f"Unknown tool: {tool_name!r}", role=role)
    if role not in allowed_roles:
        raise ForbiddenError(
            f"role={role} is not allowed to call {tool_name}",
            role=role,
        )
    return claims


def parse_env_file(path: str | Path) -> dict[str, str]:
    """Parse KEY=VALUE lines from an env file, ignoring comments and blank lines."""
    env_path = Path(path)
    if not env_path.is_file():
        return {}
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


def resolve_env_from_file(
    key_name: str,
    env_file_path: str | Path,
    fallback_env: str = "",
) -> str:
    """Resolve a dynamic secret/key from an env file, falling back to process env vars."""
    file_values = parse_env_file(env_file_path)
    from_file = file_values.get(key_name, "").strip()
    if from_file:
        return from_file

    direct_env = os.environ.get(key_name, "").strip()
    if direct_env:
        return direct_env

    if fallback_env:
        fallback_val = os.environ.get(fallback_env, "").strip()
        if fallback_val:
            return fallback_val

    return ""

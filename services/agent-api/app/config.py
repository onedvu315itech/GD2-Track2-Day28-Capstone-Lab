"""Runtime configuration and secret resolution for agent-api."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from urllib.parse import quote_plus

# Ensure sibling `shared` package is importable both in Docker (/app/shared) and local repo (services/shared).
_APP_DIR = Path(__file__).resolve().parent
_SERVICE_DIR = _APP_DIR.parent
_SERVICES_ROOT = _SERVICE_DIR.parent
for _candidate in (_SERVICE_DIR, _SERVICES_ROOT):
    _cand_str = str(_candidate)
    if _cand_str not in sys.path:
        sys.path.insert(0, _cand_str)

from shared.auth import resolve_env_from_file  # noqa: E402

SERVICE_NAME = "agent-api"


def get_jwt_secret() -> str:
    return os.environ.get("JWT_SECRET", "").strip()


def get_jwt_ttl_seconds() -> int:
    raw = os.environ.get("JWT_TTL_SECONDS", "3600").strip()
    try:
        ttl = int(raw)
        return ttl if ttl > 0 else 3600
    except ValueError:
        return 3600


def get_analyst_password() -> str:
    return os.environ.get("ANALYST_PASSWORD", "").strip()


def get_viewer_password() -> str:
    return os.environ.get("VIEWER_PASSWORD", "").strip()


def get_admin_password() -> str:
    return os.environ.get("ADMIN_PASSWORD", "").strip() or get_analyst_password()


def get_litellm_url() -> str:
    return os.environ.get("LITELLM_URL", "http://litellm:4000").strip().rstrip("/")


def get_litellm_keys_file() -> str:
    return os.environ.get("LITELLM_KEYS_FILE", "/work/litellm-keys.env").strip()


def resolve_litellm_api_key() -> str:
    """Dynamically resolve LITELLM_KEY_AGENT_API from /work/litellm-keys.env or environment."""
    return resolve_env_from_file(
        "LITELLM_KEY_AGENT_API",
        get_litellm_keys_file(),
        fallback_env="LITELLM_API_KEY",
    )


def get_llm_model_alias() -> str:
    return os.environ.get("LLM_MODEL_ALIAS", "llm").strip() or "llm"


def get_llm_max_tokens() -> int:
    raw = os.environ.get("LLM_MAX_TOKENS", "4096").strip()
    try:
        val = int(raw)
        return max(1024, val)
    except ValueError:
        return 4096


def get_sandbox_url() -> str:
    return os.environ.get("SANDBOX_URL", "http://sandbox-runner:8000").strip().rstrip("/")


def get_sandbox_token() -> str:
    return os.environ.get("SANDBOX_TOKEN", "").strip()


def get_research_agent_url() -> str:
    return os.environ.get("RESEARCH_AGENT_URL", "http://research-agent:8000").strip().rstrip("/")


def get_a2a_token() -> str:
    return os.environ.get("A2A_TOKEN", "").strip()


def get_agent_db_url() -> str:
    """Return PostgreSQL connection URL for LangGraph checkpointer DB (`agent`)."""
    explicit = os.environ.get("AGENT_DB_URL", "").strip()
    if explicit:
        return explicit

    host = os.environ.get("PG_HOST", "postgres").strip() or "postgres"
    port = os.environ.get("PG_PORT", "5432").strip() or "5432"
    db = os.environ.get("AGENT_DB_NAME", "agent").strip() or "agent"
    user = os.environ.get("AGENT_DB_USER", "agent_state").strip() or "agent_state"
    password = os.environ.get("AGENT_DB_PASSWORD", "").strip()
    if password:
        return f"postgresql://{quote_plus(user)}:{quote_plus(password)}@{host}:{port}/{db}"
    return f"postgresql://{quote_plus(user)}@{host}:{port}/{db}"


def get_langfuse_config() -> dict[str, str] | None:
    """Return Langfuse connection settings if all 3 env vars are set, else None."""
    host = (
        os.environ.get("LANGFUSE_HOST", "").strip()
        or os.environ.get("LANGFUSE_BASE_URL", "").strip()
    )
    public_key = os.environ.get("LANGFUSE_PUBLIC_KEY", "").strip()
    secret_key = os.environ.get("LANGFUSE_SECRET_KEY", "").strip()
    if host and public_key and secret_key:
        return {
            "host": host.rstrip("/"),
            "public_key": public_key,
            "secret_key": secret_key,
        }
    return None

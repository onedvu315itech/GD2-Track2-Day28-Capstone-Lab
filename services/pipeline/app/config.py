"""Configuration and dynamic LiteLLM virtual key resolution for the pipeline service."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

DEFAULT_KAFKA_TOPICS: tuple[str, ...] = (
    "vin.crm.accounts",
    "vin.erp.orders",
    "vin.erp.credit_requests",
)

TOPIC_TO_TABLE: dict[str, str] = {
    "vin.crm.accounts": "accounts",
    "vin.erp.orders": "orders",
    "vin.erp.credit_requests": "credit_requests",
}

TOPIC_ID_PREFIX: dict[str, str] = {
    "vin.crm.accounts": "C",
    "vin.erp.orders": "O",
    "vin.erp.credit_requests": "R",
}

KNOWN_DELTA_TABLES: tuple[str, ...] = (
    "bronze/cdc",
    "bronze/documents",
    "silver/accounts",
    "silver/orders",
    "silver/credit_requests",
    "silver/documents",
    "gold/account_facts",
    "gold/region_summary",
)


def parse_env_file(path: Path) -> dict[str, str]:
    """Parse KEY=VALUE lines from an env file, ignoring comments and blanks."""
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


@dataclass(frozen=True)
class Settings:
    pipeline_token: str
    kafka_bootstrap: str
    kafka_topics: tuple[str, ...]
    kafka_poll_timeout_seconds: float
    kafka_max_messages_per_run: int
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    minio_bucket: str
    pg_host: str
    pg_port: int
    pg_db: str
    pg_user: str
    pg_password: str
    qdrant_url: str
    qdrant_api_key: str
    qdrant_collection: str
    litellm_url: str
    litellm_keys_file: Path
    litellm_api_key: str
    embed_model: str
    embed_dim: int
    embed_batch_size: int
    docs_path: Path
    contract_path: Path

    @classmethod
    def from_env(cls) -> "Settings":
        topics_raw = os.environ.get("KAFKA_TOPICS", "").strip()
        if topics_raw:
            topics = tuple(t.strip() for t in topics_raw.split(",") if t.strip())
        else:
            topics = DEFAULT_KAFKA_TOPICS

        default_contract = Path(__file__).resolve().parent.parent / "contracts" / "silver_contract.yaml"
        return cls(
            pipeline_token=os.environ.get("PIPELINE_TOKEN", "").strip(),
            kafka_bootstrap=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092").strip(),
            kafka_topics=topics,
            kafka_poll_timeout_seconds=float(os.environ.get("KAFKA_POLL_TIMEOUT_SECONDS", "1.0")),
            kafka_max_messages_per_run=int(os.environ.get("KAFKA_MAX_MESSAGES_PER_RUN", "50000")),
            minio_endpoint=os.environ.get("MINIO_ENDPOINT", "http://minio:9000").strip().rstrip("/"),
            minio_access_key=os.environ.get(
                "MINIO_ACCESS_KEY", os.environ.get("MINIO_ROOT_USER", "minioadmin")
            ).strip(),
            minio_secret_key=os.environ.get(
                "MINIO_SECRET_KEY", os.environ.get("MINIO_ROOT_PASSWORD", "")
            ).strip(),
            minio_bucket=os.environ.get("MINIO_BUCKET", "lake").strip(),
            pg_host=os.environ.get("PG_HOST", "postgres").strip(),
            pg_port=int(os.environ.get("PG_PORT", "5432")),
            pg_db=os.environ.get("PG_DB", "capstone").strip(),
            pg_user=os.environ.get("PG_USER", "ingest").strip(),
            pg_password=os.environ.get(
                "PG_PASSWORD", os.environ.get("INGEST_DB_PASSWORD", "")
            ).strip(),
            qdrant_url=os.environ.get("QDRANT_URL", "http://qdrant:6333").strip().rstrip("/"),
            qdrant_api_key=os.environ.get("QDRANT_API_KEY", "").strip(),
            qdrant_collection=os.environ.get("QDRANT_COLLECTION", "docs").strip(),
            litellm_url=os.environ.get("LITELLM_URL", "http://litellm:4000").strip().rstrip("/"),
            litellm_keys_file=Path(os.environ.get("LITELLM_KEYS_FILE", "/work/litellm-keys.env")),
            litellm_api_key=os.environ.get(
                "LITELLM_KEY_PIPELINE", os.environ.get("LITELLM_API_KEY", "")
            ).strip(),
            embed_model=os.environ.get("EMBED_MODEL", "embed").strip(),
            embed_dim=int(os.environ.get("EMBED_DIM", "384")),
            embed_batch_size=int(os.environ.get("EMBED_BATCH_SIZE", "16")),
            docs_path=Path(os.environ.get("DOCS_PATH", "/data/documents.json")),
            contract_path=Path(os.environ.get("CONTRACT_PATH", str(default_contract))),
        )


def resolve_litellm_key(settings: Settings) -> str:
    """Dynamically resolve LITELLM_KEY_PIPELINE from LITELLM_KEYS_FILE, falling back to env."""
    file_values = parse_env_file(settings.litellm_keys_file)
    from_file = file_values.get("LITELLM_KEY_PIPELINE", "").strip()
    if from_file:
        return from_file

    env_override = os.environ.get("LITELLM_KEY_PIPELINE", "").strip()
    if env_override:
        return env_override

    if settings.litellm_api_key:
        return settings.litellm_api_key

    fallback = os.environ.get("LITELLM_API_KEY", "").strip()
    if fallback:
        return fallback

    raise RuntimeError(
        f"LiteLLM API key not found: expected LITELLM_KEY_PIPELINE in "
        f"{settings.litellm_keys_file} or LITELLM_API_KEY in environment."
    )

"""Policy document pipeline steps: docs_bronze -> docs_silver -> docs_contract -> docs_embed."""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timezone
from typing import Any

from .config import Settings, resolve_litellm_key
from .lineage import emit_lineage_event
from .steps_cdc import ContractViolationError, evaluate_contract


def _utc_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def compute_content_hash(raw_bytes: bytes) -> str:
    return hashlib.sha256(raw_bytes).hexdigest()


def doc_point_id(doc_id: str) -> str:
    """Deterministic UUIDv5 point ID for Qdrant idempotent upserts."""
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, f"vin-day28-doc:{doc_id}"))


def build_embedding_text(doc: dict[str, Any]) -> str:
    """Combine document title and content for semantic embedding."""
    title = str(doc.get("title", "")).strip()
    content = str(doc.get("content", "")).strip()
    return f"{title}\n\n{content}".strip()


def _bronze_docs_schema() -> Any:
    import pyarrow as pa

    return pa.schema(
        [
            pa.field("doc_id", pa.string(), nullable=True),
            pa.field("title", pa.string(), nullable=True),
            pa.field("category", pa.string(), nullable=True),
            pa.field("min_role", pa.string(), nullable=True),
            pa.field("content", pa.string(), nullable=True),
            pa.field("revision_hash", pa.string(), nullable=False),
            pa.field("ingested_at", pa.string(), nullable=False),
        ]
    )


def _silver_docs_schema() -> Any:
    import pyarrow as pa

    return pa.schema(
        [
            pa.field("id", pa.string(), nullable=True),
            pa.field("title", pa.string(), nullable=True),
            pa.field("category", pa.string(), nullable=True),
            pa.field("min_role", pa.string(), nullable=True),
            pa.field("content", pa.string(), nullable=True),
            pa.field("revision_hash", pa.string(), nullable=False),
            pa.field("ingested_at", pa.string(), nullable=False),
        ]
    )


def run_docs_bronze(settings: Settings, storage: Any, airflow_run_id: str) -> dict[str, Any]:
    """Read `/data/documents.json` and append to `bronze/documents` if SHA-256 revision is new."""
    import duckdb
    import pyarrow as pa

    inputs = [f"file://{settings.docs_path}"]
    emit_lineage_event(
        storage,
        event_type="START",
        step="docs_bronze",
        airflow_run_id=airflow_run_id,
        inputs=inputs,
    )

    try:
        if not settings.docs_path.is_file():
            raise FileNotFoundError(f"Documents JSON file not found: {settings.docs_path}")
        raw_bytes = settings.docs_path.read_bytes()
        revision_hash = compute_content_hash(raw_bytes)

        existing = storage.read_delta_arrow("bronze/documents")
        if existing is not None and existing.num_rows > 0:
            con = duckdb.connect(":memory:")
            try:
                con.register("bronze_documents", existing)
                found = con.execute(
                    "SELECT COUNT(*) FROM bronze_documents WHERE revision_hash = ?",
                    [revision_hash],
                ).fetchone()
                if found and int(found[0]) > 0:
                    emit_lineage_event(
                        storage,
                        event_type="COMPLETE",
                        step="docs_bronze",
                        airflow_run_id=airflow_run_id,
                        inputs=inputs,
                        outputs=[{"name": "bronze/documents", "rowCount": 0}],
                        extra_facets={"changed": False, "revision_hash": revision_hash},
                    )
                    return {
                        "step": "docs_bronze",
                        "changed": False,
                        "rows": 0,
                        "revision_hash": revision_hash,
                    }
            finally:
                con.close()

        docs = json.loads(raw_bytes.decode("utf-8"))
        if not isinstance(docs, list):
            raise ValueError("Documents JSON must contain a top-level list of document objects.")

        ingested_at = _utc_iso()
        rows = [
            {
                "doc_id": str(d["id"]) if d.get("id") is not None else None,
                "title": str(d["title"]) if d.get("title") is not None else None,
                "category": str(d["category"]) if d.get("category") is not None else None,
                "min_role": str(d["min_role"]) if d.get("min_role") is not None else None,
                "content": str(d["content"]) if d.get("content") is not None else None,
                "revision_hash": revision_hash,
                "ingested_at": ingested_at,
            }
            for d in docs
            if isinstance(d, dict)
        ]

        arrow_tbl = pa.Table.from_pylist(rows, schema=_bronze_docs_schema())
        delta_ver = storage.write_delta_arrow("bronze/documents", arrow_tbl, mode="append")
        emit_lineage_event(
            storage,
            event_type="COMPLETE",
            step="docs_bronze",
            airflow_run_id=airflow_run_id,
            inputs=inputs,
            outputs=[{"name": "bronze/documents", "rowCount": len(rows)}],
            extra_facets={"changed": True, "revision_hash": revision_hash, "delta_version": delta_ver},
        )
        return {
            "step": "docs_bronze",
            "changed": True,
            "rows": len(rows),
            "revision_hash": revision_hash,
            "delta_version": delta_ver,
        }
    except Exception as exc:
        emit_lineage_event(
            storage,
            event_type="FAIL",
            step="docs_bronze",
            airflow_run_id=airflow_run_id,
            inputs=inputs,
            error_message=str(exc),
        )
        raise


def run_docs_silver(settings: Settings, storage: Any, airflow_run_id: str) -> dict[str, Any]:
    """Deduplicate latest document revision in `bronze/documents` into `silver/documents`."""
    import duckdb
    import pyarrow as pa

    emit_lineage_event(
        storage,
        event_type="START",
        step="docs_silver",
        airflow_run_id=airflow_run_id,
        inputs=["bronze/documents"],
    )

    try:
        bronze_arrow = storage.read_delta_arrow("bronze/documents")
        if bronze_arrow is None or bronze_arrow.num_rows == 0:
            raise RuntimeError("bronze/documents does not exist or is empty; run docs_bronze first.")

        con = duckdb.connect(":memory:")
        try:
            con.register("bronze_documents", bronze_arrow)
            silver_rows = con.execute(
                """
                WITH latest_rev AS (
                  SELECT revision_hash
                  FROM bronze_documents
                  ORDER BY ingested_at DESC
                  LIMIT 1
                ),
                dedup AS (
                  SELECT
                    doc_id AS id,
                    title,
                    category,
                    min_role,
                    content,
                    revision_hash,
                    ingested_at,
                    ROW_NUMBER() OVER (PARTITION BY doc_id ORDER BY ingested_at DESC) AS rn
                  FROM bronze_documents
                  WHERE revision_hash = (SELECT revision_hash FROM latest_rev)
                )
                SELECT id, title, category, min_role, content, revision_hash, ingested_at
                FROM dedup
                WHERE rn = 1
                ORDER BY id
                """
            ).fetchall()
        finally:
            con.close()

        records = [
            {
                "id": r[0],
                "title": r[1],
                "category": r[2],
                "min_role": r[3],
                "content": r[4],
                "revision_hash": r[5],
                "ingested_at": r[6],
            }
            for r in silver_rows
        ]
        silver_arrow = pa.Table.from_pylist(records, schema=_silver_docs_schema())
        delta_ver = storage.write_delta_arrow("silver/documents", silver_arrow, mode="overwrite")

        emit_lineage_event(
            storage,
            event_type="COMPLETE",
            step="docs_silver",
            airflow_run_id=airflow_run_id,
            inputs=["bronze/documents"],
            outputs=[{"name": "silver/documents", "rowCount": len(records)}],
            extra_facets={"delta_version": delta_ver},
        )
        return {
            "step": "docs_silver",
            "changed": True,
            "rows": len(records),
            "delta_version": delta_ver,
        }
    except Exception as exc:
        emit_lineage_event(
            storage,
            event_type="FAIL",
            step="docs_silver",
            airflow_run_id=airflow_run_id,
            inputs=["bronze/documents"],
            error_message=str(exc),
        )
        raise


def run_docs_contract(settings: Settings, storage: Any, airflow_run_id: str) -> dict[str, Any]:
    """Validate `silver/documents` against ODCS contract checks."""
    import duckdb

    emit_lineage_event(
        storage,
        event_type="START",
        step="docs_contract",
        airflow_run_id=airflow_run_id,
        inputs=["silver/documents"],
    )

    con = duckdb.connect(":memory:")
    try:
        arrow_tbl = storage.read_delta_arrow("silver/documents")
        if arrow_tbl is None:
            raise RuntimeError("silver/documents does not exist; run docs_silver first.")
        con.register("silver_documents", arrow_tbl)

        return evaluate_contract(
            con=con,
            storage=storage,
            contract_path=settings.contract_path,
            dataset_names=("documents",),
            scope="documents",
            step_name="docs_contract",
            airflow_run_id=airflow_run_id,
        )
    except ContractViolationError:
        raise
    except Exception as exc:
        emit_lineage_event(
            storage,
            event_type="FAIL",
            step="docs_contract",
            airflow_run_id=airflow_run_id,
            inputs=["silver/documents"],
            error_message=str(exc),
        )
        raise
    finally:
        con.close()


def _ensure_qdrant_collection(
    client: Any,
    settings: Settings,
    headers: dict[str, str],
) -> None:
    col_url = f"{settings.qdrant_url}/collections/{settings.qdrant_collection}"
    resp = client.get(col_url, headers=headers)
    if resp.status_code == 404:
        create_resp = client.put(
            col_url,
            headers=headers,
            json={
                "vectors": {
                    "size": settings.embed_dim,
                    "distance": "Cosine",
                }
            },
        )
        create_resp.raise_for_status()
    else:
        resp.raise_for_status()

    for field_name in ("doc_id", "category", "min_role"):
        idx_resp = client.put(
            f"{col_url}/index",
            params={"wait": "true"},
            headers=headers,
            json={"field_name": field_name, "field_schema": "keyword"},
        )
        idx_resp.raise_for_status()


def _scroll_existing_point_ids(
    client: Any,
    settings: Settings,
    headers: dict[str, str],
) -> list[str]:
    col_url = f"{settings.qdrant_url}/collections/{settings.qdrant_collection}"
    existing_ids: list[str] = []
    offset: Any = None
    while True:
        body: dict[str, Any] = {
            "limit": 256,
            "with_payload": False,
            "with_vector": False,
        }
        if offset is not None:
            body["offset"] = offset
        resp = client.post(f"{col_url}/points/scroll", headers=headers, json=body)
        resp.raise_for_status()
        result = resp.json().get("result", {})
        for pt in result.get("points", []):
            existing_ids.append(str(pt["id"]))
        offset = result.get("next_page_offset")
        if offset is None:
            break
    return existing_ids


def run_docs_embed(settings: Settings, storage: Any, airflow_run_id: str) -> dict[str, Any]:
    """Embed `silver/documents` via LiteLLM (`embed`, 384-d) and sync to Qdrant `docs`."""
    import httpx

    emit_lineage_event(
        storage,
        event_type="START",
        step="docs_embed",
        airflow_run_id=airflow_run_id,
        inputs=["silver/documents"],
    )

    try:
        silver_arrow = storage.read_delta_arrow("silver/documents")
        if silver_arrow is None or silver_arrow.num_rows == 0:
            raise RuntimeError("silver/documents does not exist or is empty; run docs_silver first.")

        docs = silver_arrow.to_pylist()
        litellm_key = resolve_litellm_key(settings)
        qdrant_headers = {"api-key": settings.qdrant_api_key} if settings.qdrant_api_key else {}
        litellm_headers = {"Authorization": f"Bearer {litellm_key}"}

        current_point_ids: set[str] = set()
        batch_size = max(1, settings.embed_batch_size)
        col_url = f"{settings.qdrant_url}/collections/{settings.qdrant_collection}"

        with httpx.Client(timeout=60.0) as client:
            _ensure_qdrant_collection(client, settings, qdrant_headers)

            for i in range(0, len(docs), batch_size):
                batch = docs[i : i + batch_size]
                texts = [build_embedding_text(d) for d in batch]
                emb_resp = client.post(
                    f"{settings.litellm_url}/v1/embeddings",
                    headers=litellm_headers,
                    json={"model": settings.embed_model, "input": texts},
                )
                emb_resp.raise_for_status()
                emb_data = emb_resp.json().get("data", [])
                if len(emb_data) != len(batch):
                    raise ValueError(
                        f"Embedding count mismatch: sent {len(batch)}, got {len(emb_data)}"
                    )
                emb_data.sort(key=lambda item: int(item.get("index", 0)))

                points: list[dict[str, Any]] = []
                for doc, item in zip(batch, emb_data):
                    vec = item.get("embedding", [])
                    if len(vec) != settings.embed_dim:
                        raise ValueError(
                            f"Invalid embedding dimension for {doc.get('id')}: "
                            f"expected {settings.embed_dim}, got {len(vec)}"
                        )
                    doc_id = str(doc["id"])
                    pid = doc_point_id(doc_id)
                    current_point_ids.add(pid)
                    points.append(
                        {
                            "id": pid,
                            "vector": vec,
                            "payload": {
                                "doc_id": doc_id,
                                "title": str(doc["title"]),
                                "category": str(doc["category"]),
                                "min_role": str(doc["min_role"]),
                                "content": str(doc["content"]),
                            },
                        }
                    )

                upsert_resp = client.put(
                    f"{col_url}/points",
                    params={"wait": "true"},
                    headers=qdrant_headers,
                    json={"points": points},
                )
                upsert_resp.raise_for_status()

            existing_ids = _scroll_existing_point_ids(client, settings, qdrant_headers)
            stale_ids = [pid for pid in existing_ids if pid not in current_point_ids]
            if stale_ids:
                del_resp = client.post(
                    f"{col_url}/points/delete",
                    params={"wait": "true"},
                    headers=qdrant_headers,
                    json={"points": stale_ids},
                )
                del_resp.raise_for_status()

        emit_lineage_event(
            storage,
            event_type="COMPLETE",
            step="docs_embed",
            airflow_run_id=airflow_run_id,
            inputs=["silver/documents"],
            outputs=[
                {
                    "namespace": f"qdrant://{settings.qdrant_collection}",
                    "name": settings.qdrant_collection,
                    "rowCount": len(docs),
                }
            ],
            extra_facets={"deleted_stale": len(stale_ids)},
        )
        return {
            "step": "docs_embed",
            "changed": True,
            "embedded": len(docs),
            "deleted_stale": len(stale_ids),
            "collection": settings.qdrant_collection,
        }
    except Exception as exc:
        emit_lineage_event(
            storage,
            event_type="FAIL",
            step="docs_embed",
            airflow_run_id=airflow_run_id,
            inputs=["silver/documents"],
            error_message=str(exc),
        )
        raise

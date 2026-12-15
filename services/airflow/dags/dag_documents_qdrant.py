"""Airflow 2.11 DAG for Policy Documents -> Bronze -> Silver -> Contract -> Qdrant Embed."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

DEFAULT_PIPELINE_URL = "http://pipeline:8000"
DEFAULT_TIMEOUT_SECONDS = 180


def _call_pipeline_step(step: str, timeout: int = DEFAULT_TIMEOUT_SECONDS, **context: Any) -> dict[str, Any]:
    """Invoke POST /steps/<step> on the pipeline service using Python stdlib only."""
    base_url = os.environ.get("PIPELINE_URL", DEFAULT_PIPELINE_URL).rstrip("/")
    token = os.environ.get("PIPELINE_TOKEN", "")
    run_id = str(context.get("run_id") or "manual")

    url = f"{base_url}/steps/{step}"
    payload = json.dumps({"airflow_run_id": run_id}).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}",
    }
    req = urllib.request.Request(url, data=payload, headers=headers, method="POST")

    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw_body = resp.read().decode("utf-8", errors="replace")
            return json.loads(raw_body) if raw_body.strip() else {}
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422:
            raise AirflowFailException(
                f"Pipeline step '{step}' failed document contract validation (HTTP 422): {err_body[:1000]}"
            ) from exc
        raise RuntimeError(
            f"Pipeline step '{step}' failed with HTTP {exc.code}: {err_body[:500]}"
        ) from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Pipeline step '{step}' connection error: {exc.reason}") from exc


def run_docs_bronze(**context: Any) -> bool:
    """Load documents.json into Bronze; short-circuit downstream when unchanged."""
    data = _call_pipeline_step("docs_bronze", **context)
    return bool(data.get("changed", False))


def run_docs_silver(**context: Any) -> dict[str, Any]:
    """Deduplicate policy documents into Silver Delta table."""
    return _call_pipeline_step("docs_silver", **context)


def run_docs_contract(**context: Any) -> dict[str, Any]:
    """Validate document contracts; HTTP 422 fails immediately without retry."""
    return _call_pipeline_step("docs_contract", **context)


def run_docs_embed(**context: Any) -> dict[str, Any]:
    """Embed Silver documents via LiteLLM and upsert into Qdrant collection `docs`."""
    return _call_pipeline_step("docs_embed", timeout=240, **context)


default_args = {
    "owner": "vin-day28",
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
}

with DAG(
    dag_id="dag_documents_qdrant",
    description="Policy documents Bronze/Silver/Contract to Qdrant embeddings pipeline",
    default_args=default_args,
    schedule="*/10 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["day28", "documents", "qdrant"],
) as dag:
    docs_bronze = ShortCircuitOperator(
        task_id="docs_bronze",
        python_callable=run_docs_bronze,
    )

    docs_silver = PythonOperator(
        task_id="docs_silver",
        python_callable=run_docs_silver,
    )

    docs_contract = PythonOperator(
        task_id="docs_contract",
        python_callable=run_docs_contract,
        retries=0,
    )

    docs_embed = PythonOperator(
        task_id="docs_embed",
        python_callable=run_docs_embed,
    )

    docs_bronze >> docs_silver >> docs_contract >> docs_embed

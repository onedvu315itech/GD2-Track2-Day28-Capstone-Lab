"""Airflow 2.11 DAG for CDC -> Bronze -> Silver -> Contract -> Gold -> Publish."""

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
DEFAULT_TIMEOUT_SECONDS = 120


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
                f"Pipeline step '{step}' failed data contract validation (HTTP 422): {err_body[:1000]}"
            ) from exc
        raise RuntimeError(
            f"Pipeline step '{step}' failed with HTTP {exc.code}: {err_body[:500]}"
        ) from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Pipeline step '{step}' connection error: {exc.reason}") from exc


def run_bronze(**context: Any) -> bool:
    """Ingest new CDC events into Bronze; short-circuit downstream when unchanged."""
    data = _call_pipeline_step("bronze", **context)
    return bool(data.get("changed", False))


def run_silver(**context: Any) -> dict[str, Any]:
    """Deduplicate Bronze CDC into Silver Delta tables."""
    return _call_pipeline_step("silver", **context)


def run_contract(**context: Any) -> dict[str, Any]:
    """Validate Silver ODCS data contracts; HTTP 422 fails immediately without retry."""
    return _call_pipeline_step("contract", **context)


def run_gold(**context: Any) -> dict[str, Any]:
    """Compute Gold account_facts and region_summary Delta tables."""
    return _call_pipeline_step("gold", **context)


def run_publish(**context: Any) -> dict[str, Any]:
    """Upsert serving.account_features in Postgres and publish manifests/latest.json."""
    return _call_pipeline_step("publish", **context)


default_args = {
    "owner": "vin-day28",
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
}

with DAG(
    dag_id="dag_lakehouse_cdc",
    description="CDC to Bronze/Silver/Contract/Gold/Serving lakehouse pipeline",
    default_args=default_args,
    schedule="* * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["day28", "lakehouse", "cdc"],
) as dag:
    cdc_to_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze",
        python_callable=run_bronze,
    )

    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=run_silver,
    )

    contract_check = PythonOperator(
        task_id="contract_check",
        python_callable=run_contract,
        retries=0,
    )

    silver_to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=run_gold,
    )

    publish = PythonOperator(
        task_id="publish",
        python_callable=run_publish,
    )

    cdc_to_bronze >> bronze_to_silver >> contract_check >> silver_to_gold >> publish

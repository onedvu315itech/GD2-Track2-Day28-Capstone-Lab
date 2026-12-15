"""OpenLineage v2 RunEvent builder and MinIO emitter."""

from __future__ import annotations

import re
import uuid
from datetime import datetime, timezone
from typing import Any, Protocol

PRODUCER_URI = "https://vin-day28.local/services/pipeline"
EVENT_SCHEMA_URL = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
OUTPUT_STATS_SCHEMA_URL = (
    "https://openlineage.io/spec/facets/1-0-2/OutputStatisticsOutputDatasetFacet.json"
)
ERROR_FACET_SCHEMA_URL = (
    "https://openlineage.io/spec/facets/1-0-0/ErrorMessageRunFacet.json"
)
JOB_NAMESPACE = "vin-day28"
DATASET_NAMESPACE = "s3://lake"

VALID_EVENT_TYPES = frozenset({"START", "COMPLETE", "FAIL"})


class JsonWriter(Protocol):
    def put_json(self, key: str, payload: Any) -> str: ...


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def sanitize_token(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", value.strip())
    return cleaned[:80] or "manual"


def derive_run_uuid(airflow_run_id: str, step: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, f"vin-day28:{airflow_run_id}:{step}"))


def build_openlineage_event(
    *,
    event_type: str,
    step: str,
    airflow_run_id: str,
    inputs: list[str] | None = None,
    outputs: list[dict[str, Any]] | None = None,
    error_message: str | None = None,
    extra_facets: dict[str, Any] | None = None,
    event_time: datetime | None = None,
) -> dict[str, Any]:
    """Construct an OpenLineage v2 RunEvent dictionary."""
    if event_type not in VALID_EVENT_TYPES:
        raise ValueError(f"Unsupported OpenLineage eventType: {event_type}")

    now = event_time or utc_now()
    run_facets: dict[str, Any] = {
        "airflow": {
            "_producer": PRODUCER_URI,
            "airflow_run_id": airflow_run_id,
        }
    }
    if error_message:
        run_facets["errorMessage"] = {
            "_producer": PRODUCER_URI,
            "_schemaURL": ERROR_FACET_SCHEMA_URL,
            "message": error_message,
            "programmingLanguage": "PYTHON",
        }
    if extra_facets:
        run_facets["pipeline"] = {
            "_producer": PRODUCER_URI,
            **extra_facets,
        }

    ol_inputs = [
        {"namespace": DATASET_NAMESPACE, "name": name}
        for name in (inputs or [])
    ]

    ol_outputs: list[dict[str, Any]] = []
    for item in outputs or []:
        ds: dict[str, Any] = {
            "namespace": item.get("namespace", DATASET_NAMESPACE),
            "name": item["name"],
        }
        if "rowCount" in item and item["rowCount"] is not None:
            ds["facets"] = {
                "outputStatistics": {
                    "_producer": PRODUCER_URI,
                    "_schemaURL": OUTPUT_STATS_SCHEMA_URL,
                    "rowCount": int(item["rowCount"]),
                }
            }
        ol_outputs.append(ds)

    return {
        "eventType": event_type,
        "eventTime": now.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "producer": PRODUCER_URI,
        "schemaURL": EVENT_SCHEMA_URL,
        "run": {
            "runId": derive_run_uuid(airflow_run_id, step),
            "facets": run_facets,
        },
        "job": {
            "namespace": JOB_NAMESPACE,
            "name": f"pipeline.{step}",
        },
        "inputs": ol_inputs,
        "outputs": ol_outputs,
    }


def lineage_object_key(
    step: str,
    airflow_run_id: str,
    event_type: str,
    now: datetime | None = None,
) -> str:
    ts = now or utc_now()
    day = ts.strftime("%Y%m%d")
    stamp = ts.strftime("%H%M%S_%f")
    safe_run = sanitize_token(airflow_run_id)
    return f"lineage/{day}/{stamp}_{step}_{safe_run}_{event_type.lower()}.json"


def emit_lineage_event(
    storage: JsonWriter,
    *,
    event_type: str,
    step: str,
    airflow_run_id: str,
    inputs: list[str] | None = None,
    outputs: list[dict[str, Any]] | None = None,
    error_message: str | None = None,
    extra_facets: dict[str, Any] | None = None,
) -> str:
    """Build and persist an OpenLineage RunEvent under `lineage/YYYYMMDD/*.json`."""
    now = utc_now()
    event = build_openlineage_event(
        event_type=event_type,
        step=step,
        airflow_run_id=airflow_run_id,
        inputs=inputs,
        outputs=outputs,
        error_message=error_message,
        extra_facets=extra_facets,
        event_time=now,
    )
    key = lineage_object_key(step, airflow_run_id, event_type, now=now)
    return storage.put_json(key, event)

"""Prometheus metrics for the pipeline service."""

from __future__ import annotations

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Gauge, generate_latest

REGISTRY = CollectorRegistry()

PIPELINE_STEPS_TOTAL = Counter(
    "day28_pipeline_steps_total",
    "Total number of pipeline step executions by step and outcome.",
    labelnames=("step", "outcome"),
    registry=REGISTRY,
)

PIPELINE_GOLD_VERSION = Gauge(
    "day28_pipeline_gold_version",
    "Currently published Gold lakehouse version.",
    registry=REGISTRY,
)

PIPELINE_PUBLISHED_SECONDS = Gauge(
    "day28_pipeline_published_seconds",
    "Unix timestamp (seconds) of the latest successful Gold publication.",
    registry=REGISTRY,
)

PIPELINE_CDC_DELAY_SECONDS = Gauge(
    "day28_pipeline_cdc_delay_seconds",
    "Seconds elapsed between latest CDC source event and Gold publication.",
    registry=REGISTRY,
)

PIPELINE_CONTRACT_VIOLATIONS_TOTAL = Counter(
    "day28_pipeline_contract_violations_total",
    "Total contract or envelope violations quarantined by the pipeline.",
    labelnames=("scope", "check"),
    registry=REGISTRY,
)


def record_step_outcome(step: str, outcome: str) -> None:
    PIPELINE_STEPS_TOTAL.labels(step=step, outcome=outcome).inc()


def record_contract_violation(scope: str, check: str, count: int = 1) -> None:
    if count > 0:
        PIPELINE_CONTRACT_VIOLATIONS_TOTAL.labels(scope=scope, check=check).inc(count)


def record_publication(gold_version: int, published_epoch: float, cdc_delay_seconds: float) -> None:
    PIPELINE_GOLD_VERSION.set(float(gold_version))
    PIPELINE_PUBLISHED_SECONDS.set(float(published_epoch))
    PIPELINE_CDC_DELAY_SECONDS.set(float(max(0.0, cdc_delay_seconds)))


def hydrate_from_manifest(manifest: dict | None) -> None:
    """Populate publication gauges from manifests/latest.json if gauges are still unset."""
    if not manifest:
        return
    if PIPELINE_GOLD_VERSION._value.get() == 0.0 and manifest.get("gold_version"):
        PIPELINE_GOLD_VERSION.set(float(manifest["gold_version"]))
    if PIPELINE_PUBLISHED_SECONDS._value.get() == 0.0 and manifest.get("published_epoch"):
        PIPELINE_PUBLISHED_SECONDS.set(float(manifest["published_epoch"]))
    if PIPELINE_CDC_DELAY_SECONDS._value.get() == 0.0 and manifest.get("cdc_delay_seconds") is not None:
        PIPELINE_CDC_DELAY_SECONDS.set(float(max(0.0, manifest["cdc_delay_seconds"])))


def render_metrics() -> tuple[bytes, str]:
    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST

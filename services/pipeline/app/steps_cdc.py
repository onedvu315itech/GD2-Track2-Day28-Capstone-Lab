"""Structured CDC lakehouse steps: bronze -> silver -> contract -> gold -> publish."""

from __future__ import annotations

import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import Settings, TOPIC_ID_PREFIX, TOPIC_TO_TABLE
from .lineage import emit_lineage_event, sanitize_token

VALID_CDC_OPS = frozenset({"c", "u", "d", "r"})
GENERIC_ID_RE = re.compile(r"^[COR]-[0-9]+$")


class ContractViolationError(Exception):
    """Raised when one or more ODCS contract SQL checks return violations > 0."""

    def __init__(
        self,
        *,
        scope: str,
        failed: list[dict[str, Any]],
        report_key: str,
        quarantine_key: str,
    ) -> None:
        super().__init__("Data contract violation")
        self.scope = scope
        self.failed = failed
        self.report_key = report_key
        self.quarantine_key = quarantine_key


def _utc_iso(now_epoch: float | None = None) -> str:
    dt = (
        datetime.fromtimestamp(now_epoch, tz=timezone.utc)
        if now_epoch is not None
        else datetime.now(timezone.utc)
    )
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _ts_prefix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")


def compute_cdc_delay_seconds(max_source_ms: int | None, now_epoch: float | None = None) -> float:
    """Compute non-negative CDC lag in seconds from max Debezium source_ms."""
    if not max_source_ms or max_source_ms <= 0:
        return 0.0
    now = time.time() if now_epoch is None else now_epoch
    return round(max(0.0, now - (max_source_ms / 1000.0)), 3)


def _extract_id_from_key_bytes(key_bytes: bytes | None) -> str | None:
    if not key_bytes:
        return None
    try:
        parsed = json.loads(key_bytes.decode("utf-8"))
    except Exception:
        return None
    if isinstance(parsed, dict):
        if "id" in parsed and parsed["id"] is not None:
            return str(parsed["id"])
        payload = parsed.get("payload")
        if isinstance(payload, dict) and payload.get("id") is not None:
            return str(payload["id"])
    return None


def _is_valid_key_id(topic: str, key_id: str | None) -> bool:
    if not key_id or not GENERIC_ID_RE.match(key_id):
        return False
    expected_prefix = TOPIC_ID_PREFIX.get(topic)
    if expected_prefix and not key_id.startswith(f"{expected_prefix}-"):
        return False
    return True


def parse_cdc_message(
    *,
    topic: str,
    partition_id: int,
    offset_id: int,
    key_bytes: bytes | None,
    value_bytes: bytes | None,
    ingested_at: str | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Validate and parse a single Debezium Kafka message.

    Returns `(bronze_row, None)` on success or `(None, quarantine_record)` if malformed.
    Tombstone messages (`value_bytes is None` or empty) return a valid `op='t'` row so
    Bronze tracks the offset and never re-consumes the tombstone.
    """
    ingested = ingested_at or _utc_iso()
    key_id = _extract_id_from_key_bytes(key_bytes)

    # Debezium delete tombstone (null value)
    if value_bytes is None or value_bytes == b"":
        if not _is_valid_key_id(topic, key_id):
            return None, {
                "topic": topic,
                "partition_id": partition_id,
                "offset_id": offset_id,
                "reason": "Tombstone missing or invalid key_id",
                "key_id": key_id,
                "ingested_at": ingested,
            }
        return (
            {
                "topic": topic,
                "partition_id": int(partition_id),
                "offset_id": int(offset_id),
                "key_id": key_id,
                "op": "t",
                "after_json": None,
                "source_ms": 0,
                "ingested_at": ingested,
            },
            None,
        )

    try:
        raw_envelope = json.loads(value_bytes.decode("utf-8"))
    except Exception as exc:
        return None, {
            "topic": topic,
            "partition_id": partition_id,
            "offset_id": offset_id,
            "reason": f"Invalid JSON payload: {exc}",
            "key_id": key_id,
            "ingested_at": ingested,
        }

    if not isinstance(raw_envelope, dict):
        return None, {
            "topic": topic,
            "partition_id": partition_id,
            "offset_id": offset_id,
            "reason": "CDC envelope is not a JSON object",
            "key_id": key_id,
            "ingested_at": ingested,
        }

    envelope = (
        raw_envelope["payload"]
        if "op" not in raw_envelope and isinstance(raw_envelope.get("payload"), dict)
        else raw_envelope
    )

    op = envelope.get("op")
    if op not in VALID_CDC_OPS:
        return None, {
            "topic": topic,
            "partition_id": partition_id,
            "offset_id": offset_id,
            "reason": f"Unsupported CDC op: {op!r}",
            "key_id": key_id,
            "ingested_at": ingested,
        }

    after = envelope.get("after")
    before = envelope.get("before")
    source = envelope.get("source") if isinstance(envelope.get("source"), dict) else {}

    if key_id is None:
        if isinstance(after, dict) and after.get("id") is not None:
            key_id = str(after["id"])
        elif isinstance(before, dict) and before.get("id") is not None:
            key_id = str(before["id"])

    if not _is_valid_key_id(topic, key_id):
        return None, {
            "topic": topic,
            "partition_id": partition_id,
            "offset_id": offset_id,
            "reason": f"Invalid key_id {key_id!r} for topic {topic}",
            "key_id": key_id,
            "op": op,
            "ingested_at": ingested,
        }

    if op in ("c", "u", "r"):
        if not isinstance(after, dict) or not after:
            return None, {
                "topic": topic,
                "partition_id": partition_id,
                "offset_id": offset_id,
                "reason": f"CDC op={op!r} missing non-empty 'after' payload",
                "key_id": key_id,
                "op": op,
                "ingested_at": ingested,
            }
        after_id = after.get("id")
        if after_id is None or str(after_id) != key_id:
            return None, {
                "topic": topic,
                "partition_id": partition_id,
                "offset_id": offset_id,
                "reason": f"Envelope after.id ({after_id!r}) does not match key_id ({key_id!r})",
                "key_id": key_id,
                "op": op,
                "ingested_at": ingested,
            }
        after_json: str | None = json.dumps(after, ensure_ascii=False, sort_keys=True)
    else:
        after_json = None

    raw_ts = envelope.get("ts_ms") or source.get("ts_ms") or int(time.time() * 1000)
    try:
        source_ms = int(raw_ts)
    except (TypeError, ValueError):
        source_ms = int(time.time() * 1000)

    return (
        {
            "topic": topic,
            "partition_id": int(partition_id),
            "offset_id": int(offset_id),
            "key_id": key_id,
            "op": str(op),
            "after_json": after_json,
            "source_ms": source_ms,
            "ingested_at": ingested,
        },
        None,
    )


def load_contract_spec(contract_path: Path) -> dict[str, Any]:
    import yaml

    raw = contract_path.read_text(encoding="utf-8")
    spec = yaml.safe_load(raw)
    if not isinstance(spec, dict) or not isinstance(spec.get("datasets"), dict):
        raise ValueError(f"Invalid ODCS contract YAML at {contract_path}")
    return spec


def evaluate_contract(
    *,
    con: Any,
    storage: Any,
    contract_path: Path,
    dataset_names: tuple[str, ...],
    scope: str,
    step_name: str,
    airflow_run_id: str,
) -> dict[str, Any]:
    """Execute ODCS SQL checks in DuckDB, write report, and quarantine on failure."""
    spec = load_contract_spec(contract_path)
    datasets = spec["datasets"]

    results: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []
    samples: dict[str, list[dict[str, Any]]] = {}

    for ds_name in dataset_names:
        ds_cfg = datasets.get(ds_name)
        if not ds_cfg:
            raise ValueError(f"Dataset {ds_name!r} not defined in {contract_path}")
        for check in ds_cfg.get("checks", []):
            check_name = str(check["name"])
            description = str(check.get("description", "")).strip()
            sql = str(check["sql"]).strip()
            row = con.execute(sql).fetchone()
            violations = int(row[0]) if row and row[0] is not None else 0
            passed = violations == 0
            entry = {
                "dataset": ds_name,
                "name": check_name,
                "description": description,
                "violations": violations,
                "passed": passed,
            }
            results.append(entry)
            if not passed:
                from .metrics import record_contract_violation

                failed.append(entry)
                record_contract_violation(scope, check_name, violations)
                sample_sql = str(check.get("sample_sql", "")).strip()
                if sample_sql:
                    try:
                        cur = con.execute(sample_sql)
                        cols = [d[0] for d in cur.description]
                        fetched = cur.fetchmany(50)
                        samples[check_name] = [
                            dict(zip(cols, r)) for r in fetched
                        ]
                    except Exception as exc:
                        samples[check_name] = [{"sample_error": str(exc)}]

    ts = _ts_prefix()
    safe_run = sanitize_token(airflow_run_id)
    checked_at = _utc_iso()
    report = {
        "airflow_run_id": airflow_run_id,
        "scope": scope,
        "contract_id": spec.get("id", "unknown"),
        "contract_version": spec.get("version", "1.0.0"),
        "checked_at": checked_at,
        "total_checks": len(results),
        "passed_checks": len(results) - len(failed),
        "failed_checks": len(failed),
        "ok": len(failed) == 0,
        "results": results,
    }
    report_key = storage.put_json(f"contracts/{ts}_{safe_run}_{scope}.json", report)

    if failed:
        quarantine_payload = {
            "airflow_run_id": airflow_run_id,
            "scope": scope,
            "created_at": checked_at,
            "report_key": report_key,
            "failed": failed,
            "samples": samples,
        }
        quarantine_key = storage.put_json(
            f"quarantine/{ts}_{safe_run}_{scope}.json",
            quarantine_payload,
        )
        emit_lineage_event(
            storage,
            event_type="FAIL",
            step=step_name,
            airflow_run_id=airflow_run_id,
            inputs=[f"silver/{d}" for d in dataset_names],
            outputs=[{"name": report_key, "rowCount": len(results)}],
            error_message=f"{len(failed)} contract check(s) failed: "
            + ", ".join(f["name"] for f in failed),
            extra_facets={"quarantine_key": quarantine_key},
        )
        raise ContractViolationError(
            scope=scope,
            failed=failed,
            report_key=report_key,
            quarantine_key=quarantine_key,
        )

    emit_lineage_event(
        storage,
        event_type="COMPLETE",
        step=step_name,
        airflow_run_id=airflow_run_id,
        inputs=[f"silver/{d}" for d in dataset_names],
        outputs=[{"name": report_key, "rowCount": len(results)}],
    )
    return {
        "step": step_name,
        "changed": True,
        "ok": True,
        "checks": len(results),
        "report_key": report_key,
    }


def _bronze_cdc_schema() -> Any:
    import pyarrow as pa

    return pa.schema(
        [
            pa.field("topic", pa.string(), nullable=False),
            pa.field("partition_id", pa.int32(), nullable=False),
            pa.field("offset_id", pa.int64(), nullable=False),
            pa.field("key_id", pa.string(), nullable=False),
            pa.field("op", pa.string(), nullable=False),
            pa.field("after_json", pa.string(), nullable=True),
            pa.field("source_ms", pa.int64(), nullable=False),
            pa.field("ingested_at", pa.string(), nullable=False),
        ]
    )


def _silver_schemas() -> dict[str, Any]:
    import pyarrow as pa

    return {
        "accounts": pa.schema(
            [
                pa.field("id", pa.string(), nullable=True),
                pa.field("display_name", pa.string(), nullable=True),
                pa.field("region", pa.string(), nullable=True),
                pa.field("segment", pa.string(), nullable=True),
                pa.field("status", pa.string(), nullable=True),
                pa.field("credit_vnd", pa.int64(), nullable=True),
                pa.field("updated_at", pa.string(), nullable=True),
            ]
        ),
        "orders": pa.schema(
            [
                pa.field("id", pa.string(), nullable=True),
                pa.field("account_id", pa.string(), nullable=True),
                pa.field("amount_vnd", pa.int64(), nullable=True),
                pa.field("status", pa.string(), nullable=True),
                pa.field("updated_at", pa.string(), nullable=True),
            ]
        ),
        "credit_requests": pa.schema(
            [
                pa.field("id", pa.string(), nullable=True),
                pa.field("account_id", pa.string(), nullable=True),
                pa.field("requested_vnd", pa.int64(), nullable=True),
                pa.field("reason", pa.string(), nullable=True),
                pa.field("status", pa.string(), nullable=True),
                pa.field("idempotency_key", pa.string(), nullable=True),
                pa.field("updated_at", pa.string(), nullable=True),
            ]
        ),
    }


def _to_int_or_none(value: Any) -> int | None:
    if value is None or value == "":
        return None
    return int(value)


def _to_str_or_none(value: Any) -> str | None:
    if value is None:
        return None
    return str(value)


def _existing_bronze_max_offsets(storage: Any) -> dict[tuple[str, int], int]:
    import duckdb

    bronze_arrow = storage.read_delta_arrow("bronze/cdc")
    if bronze_arrow is None or bronze_arrow.num_rows == 0:
        return {}
    con = duckdb.connect(":memory:")
    try:
        con.register("bronze_cdc", bronze_arrow)
        rows = con.execute(
            "SELECT topic, partition_id, MAX(offset_id) FROM bronze_cdc GROUP BY topic, partition_id"
        ).fetchall()
        return {(str(t), int(p)): int(m) for t, p, m in rows}
    finally:
        con.close()


def run_bronze(settings: Settings, storage: Any, airflow_run_id: str) -> dict[str, Any]:
    """Consume new Kafka CDC offsets from Debezium topics and append to Delta `bronze/cdc`."""
    import pyarrow as pa
    from confluent_kafka import Consumer, KafkaError, TopicPartition

    inputs = [f"kafka://{t}" for t in settings.kafka_topics]
    emit_lineage_event(
        storage,
        event_type="START",
        step="bronze",
        airflow_run_id=airflow_run_id,
        inputs=inputs,
    )

    try:
        max_offsets = _existing_bronze_max_offsets(storage)
        consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap,
                "group.id": "vin-day28-pipeline-bronze",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "enable.partition.eof": True,
                "session.timeout.ms": 10000,
            }
        )

        rows: list[dict[str, Any]] = []
        quarantined: list[dict[str, Any]] = []
        try:
            cluster_meta = consumer.list_topics(timeout=10.0)
            partitions_to_assign: list[Any] = []
            end_offsets: dict[tuple[str, int], int] = {}

            for topic in settings.kafka_topics:
                topic_meta = cluster_meta.topics.get(topic)
                if topic_meta is None or topic_meta.error is not None:
                    continue
                for partition_id in sorted(topic_meta.partitions.keys()):
                    tp = TopicPartition(topic, partition_id)
                    low, high = consumer.get_watermark_offsets(tp, timeout=10.0)
                    last_seen = max_offsets.get((topic, partition_id), -1)
                    start_offset = max(low, last_seen + 1)
                    if start_offset < high:
                        partitions_to_assign.append(TopicPartition(topic, partition_id, start_offset))
                        end_offsets[(topic, partition_id)] = high - 1

            if partitions_to_assign:
                consumer.assign(partitions_to_assign)
                remaining = set(end_offsets.keys())
                idle_polls = 0
                ingested_at = _utc_iso()

                while (
                    remaining
                    and (len(rows) + len(quarantined)) < settings.kafka_max_messages_per_run
                    and idle_polls < 5
                ):
                    msg = consumer.poll(timeout=settings.kafka_poll_timeout_seconds)
                    if msg is None:
                        idle_polls += 1
                        continue
                    idle_polls = 0

                    err = msg.error()
                    if err is not None:
                        if err.code() == KafkaError._PARTITION_EOF:
                            remaining.discard((msg.topic(), msg.partition()))
                            continue
                        raise RuntimeError(f"Kafka consumer error: {err}")

                    key_tp = (msg.topic(), msg.partition())
                    offset = msg.offset()
                    parsed_row, bad_record = parse_cdc_message(
                        topic=msg.topic(),
                        partition_id=msg.partition(),
                        offset_id=offset,
                        key_bytes=msg.key(),
                        value_bytes=msg.value(),
                        ingested_at=ingested_at,
                    )
                    if parsed_row is not None:
                        rows.append(parsed_row)
                    elif bad_record is not None:
                        from .metrics import record_contract_violation

                        quarantined.append(bad_record)
                        record_contract_violation("bronze", "invalid_cdc_envelope", 1)

                    if offset >= end_offsets.get(key_tp, -1):
                        remaining.discard(key_tp)
        finally:
            consumer.close()

        quarantine_key: str | None = None
        if quarantined:
            ts = _ts_prefix()
            safe_run = sanitize_token(airflow_run_id)
            quarantine_key = storage.put_json(
                f"quarantine/{ts}_{safe_run}_bronze.json",
                {
                    "airflow_run_id": airflow_run_id,
                    "scope": "bronze",
                    "created_at": _utc_iso(),
                    "count": len(quarantined),
                    "records": quarantined[:200],
                },
            )

        if not rows:
            emit_lineage_event(
                storage,
                event_type="COMPLETE",
                step="bronze",
                airflow_run_id=airflow_run_id,
                inputs=inputs,
                outputs=[{"name": "bronze/cdc", "rowCount": 0}],
                extra_facets={"changed": False, "quarantined": len(quarantined)},
            )
            return {
                "step": "bronze",
                "changed": False,
                "rows": 0,
                "quarantined": len(quarantined),
                "quarantine_key": quarantine_key,
            }

        arrow_tbl = pa.Table.from_pylist(rows, schema=_bronze_cdc_schema())
        delta_ver = storage.write_delta_arrow("bronze/cdc", arrow_tbl, mode="append")
        emit_lineage_event(
            storage,
            event_type="COMPLETE",
            step="bronze",
            airflow_run_id=airflow_run_id,
            inputs=inputs,
            outputs=[{"name": "bronze/cdc", "rowCount": len(rows)}],
            extra_facets={"changed": True, "delta_version": delta_ver, "quarantined": len(quarantined)},
        )
        return {
            "step": "bronze",
            "changed": True,
            "rows": len(rows),
            "delta_version": delta_ver,
            "quarantined": len(quarantined),
            "quarantine_key": quarantine_key,
        }
    except Exception as exc:
        emit_lineage_event(
            storage,
            event_type="FAIL",
            step="bronze",
            airflow_run_id=airflow_run_id,
            inputs=inputs,
            error_message=str(exc),
        )
        raise


def run_silver(settings: Settings, storage: Any, airflow_run_id: str) -> dict[str, Any]:
    """Deduplicate `bronze/cdc` into current-state Silver Delta tables via DuckDB."""
    import duckdb
    import pyarrow as pa

    emit_lineage_event(
        storage,
        event_type="START",
        step="silver",
        airflow_run_id=airflow_run_id,
        inputs=["bronze/cdc"],
    )

    try:
        bronze_arrow = storage.read_delta_arrow("bronze/cdc")
        if bronze_arrow is None or bronze_arrow.num_rows == 0:
            raise RuntimeError("bronze/cdc does not exist or is empty; run bronze step first.")

        schemas = _silver_schemas()
        table_counts: dict[str, int] = {}
        ol_outputs: list[dict[str, Any]] = []

        con = duckdb.connect(":memory:")
        try:
            con.register("bronze_cdc", bronze_arrow)
            for topic, table_name in TOPIC_TO_TABLE.items():
                latest_rows = con.execute(
                    """
                    WITH ranked AS (
                      SELECT
                        key_id,
                        op,
                        after_json,
                        ROW_NUMBER() OVER (
                          PARTITION BY key_id
                          ORDER BY offset_id DESC, ingested_at DESC
                        ) AS rn
                      FROM bronze_cdc
                      WHERE topic = ? AND op <> 't'
                    )
                    SELECT key_id, after_json
                    FROM ranked
                    WHERE rn = 1 AND op <> 'd' AND after_json IS NOT NULL
                    ORDER BY key_id
                    """,
                    [topic],
                ).fetchall()

                parsed_records: list[dict[str, Any]] = []
                for _key_id, after_json in latest_rows:
                    obj = json.loads(after_json)
                    if table_name == "accounts":
                        parsed_records.append(
                            {
                                "id": _to_str_or_none(obj.get("id")),
                                "display_name": _to_str_or_none(obj.get("display_name")),
                                "region": _to_str_or_none(obj.get("region")),
                                "segment": _to_str_or_none(obj.get("segment")),
                                "status": _to_str_or_none(obj.get("status")),
                                "credit_vnd": _to_int_or_none(obj.get("credit_vnd")),
                                "updated_at": _to_str_or_none(obj.get("updated_at")),
                            }
                        )
                    elif table_name == "orders":
                        parsed_records.append(
                            {
                                "id": _to_str_or_none(obj.get("id")),
                                "account_id": _to_str_or_none(obj.get("account_id")),
                                "amount_vnd": _to_int_or_none(obj.get("amount_vnd")),
                                "status": _to_str_or_none(obj.get("status")),
                                "updated_at": _to_str_or_none(obj.get("updated_at")),
                            }
                        )
                    elif table_name == "credit_requests":
                        parsed_records.append(
                            {
                                "id": _to_str_or_none(obj.get("id")),
                                "account_id": _to_str_or_none(obj.get("account_id")),
                                "requested_vnd": _to_int_or_none(obj.get("requested_vnd")),
                                "reason": _to_str_or_none(obj.get("reason")),
                                "status": _to_str_or_none(obj.get("status")),
                                "idempotency_key": _to_str_or_none(obj.get("idempotency_key")),
                                "updated_at": _to_str_or_none(obj.get("updated_at")),
                            }
                        )

                silver_arrow = pa.Table.from_pylist(parsed_records, schema=schemas[table_name])
                storage.write_delta_arrow(f"silver/{table_name}", silver_arrow, mode="overwrite")
                table_counts[table_name] = len(parsed_records)
                ol_outputs.append({"name": f"silver/{table_name}", "rowCount": len(parsed_records)})
        finally:
            con.close()

        emit_lineage_event(
            storage,
            event_type="COMPLETE",
            step="silver",
            airflow_run_id=airflow_run_id,
            inputs=["bronze/cdc"],
            outputs=ol_outputs,
        )
        return {
            "step": "silver",
            "changed": True,
            "tables": table_counts,
        }
    except Exception as exc:
        emit_lineage_event(
            storage,
            event_type="FAIL",
            step="silver",
            airflow_run_id=airflow_run_id,
            inputs=["bronze/cdc"],
            error_message=str(exc),
        )
        raise


def run_contract(settings: Settings, storage: Any, airflow_run_id: str) -> dict[str, Any]:
    """Run ODCS SQL contract checks on Silver structured tables."""
    import duckdb

    datasets = ("accounts", "orders", "credit_requests")
    emit_lineage_event(
        storage,
        event_type="START",
        step="contract",
        airflow_run_id=airflow_run_id,
        inputs=[f"silver/{d}" for d in datasets],
    )

    con = duckdb.connect(":memory:")
    try:
        for ds_name in datasets:
            arrow_tbl = storage.read_delta_arrow(f"silver/{ds_name}")
            if arrow_tbl is None:
                raise RuntimeError(f"silver/{ds_name} does not exist; run silver step first.")
            con.register(f"silver_{ds_name}", arrow_tbl)

        return evaluate_contract(
            con=con,
            storage=storage,
            contract_path=settings.contract_path,
            dataset_names=datasets,
            scope="silver",
            step_name="contract",
            airflow_run_id=airflow_run_id,
        )
    except ContractViolationError:
        raise
    except Exception as exc:
        emit_lineage_event(
            storage,
            event_type="FAIL",
            step="contract",
            airflow_run_id=airflow_run_id,
            inputs=[f"silver/{d}" for d in datasets],
            error_message=str(exc),
        )
        raise
    finally:
        con.close()


def run_gold(settings: Settings, storage: Any, airflow_run_id: str) -> dict[str, Any]:
    """Aggregate Silver tables in DuckDB into `gold/account_facts` and `gold/region_summary`."""
    import duckdb

    inputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
    emit_lineage_event(
        storage,
        event_type="START",
        step="gold",
        airflow_run_id=airflow_run_id,
        inputs=inputs,
    )

    con = duckdb.connect(":memory:")
    try:
        for ds_name in ("accounts", "orders", "credit_requests"):
            arrow_tbl = storage.read_delta_arrow(f"silver/{ds_name}")
            if arrow_tbl is None:
                raise RuntimeError(f"silver/{ds_name} does not exist; run silver step first.")
            con.register(f"silver_{ds_name}", arrow_tbl)

        facts_arrow = con.execute(
            """
            WITH order_agg AS (
              SELECT
                account_id,
                COUNT(*) FILTER (WHERE status IN ('confirmed', 'paid'))::BIGINT AS confirmed_orders_count,
                COALESCE(SUM(amount_vnd) FILTER (WHERE status IN ('confirmed', 'paid')), 0)::BIGINT AS confirmed_total_vnd
              FROM silver_orders
              GROUP BY account_id
            ),
            cr_agg AS (
              SELECT
                account_id,
                COUNT(*) FILTER (WHERE status = 'submitted')::BIGINT AS open_credit_requests
              FROM silver_credit_requests
              GROUP BY account_id
            )
            SELECT
              a.id AS account_id,
              a.display_name,
              a.region,
              a.segment,
              a.status,
              CAST(a.credit_vnd AS BIGINT) AS credit_vnd,
              COALESCE(o.confirmed_orders_count, 0)::BIGINT AS confirmed_orders_count,
              COALESCE(o.confirmed_total_vnd, 0)::BIGINT AS confirmed_total_vnd,
              COALESCE(c.open_credit_requests, 0)::BIGINT AS open_credit_requests
            FROM silver_accounts a
            LEFT JOIN order_agg o ON a.id = o.account_id
            LEFT JOIN cr_agg c ON a.id = c.account_id
            ORDER BY a.id
            """
        ).fetch_arrow_table()

        con.register("gold_account_facts", facts_arrow)
        region_arrow = con.execute(
            """
            SELECT
              region,
              COUNT(*)::BIGINT AS accounts_count,
              COALESCE(SUM(credit_vnd), 0)::BIGINT AS total_credit_vnd,
              COALESCE(SUM(confirmed_orders_count), 0)::BIGINT AS confirmed_orders_count,
              COALESCE(SUM(confirmed_total_vnd), 0)::BIGINT AS confirmed_total_vnd,
              COALESCE(SUM(open_credit_requests), 0)::BIGINT AS open_credit_requests
            FROM gold_account_facts
            GROUP BY region
            ORDER BY region
            """
        ).fetch_arrow_table()

        facts_delta_ver = storage.write_delta_arrow("gold/account_facts", facts_arrow, mode="overwrite")
        region_delta_ver = storage.write_delta_arrow("gold/region_summary", region_arrow, mode="overwrite")
        gold_version = facts_delta_ver + 1

        emit_lineage_event(
            storage,
            event_type="COMPLETE",
            step="gold",
            airflow_run_id=airflow_run_id,
            inputs=inputs,
            outputs=[
                {"name": "gold/account_facts", "rowCount": facts_arrow.num_rows},
                {"name": "gold/region_summary", "rowCount": region_arrow.num_rows},
            ],
            extra_facets={
                "gold_version": gold_version,
                "account_facts_delta_version": facts_delta_ver,
                "region_summary_delta_version": region_delta_ver,
            },
        )
        return {
            "step": "gold",
            "changed": True,
            "gold_version": gold_version,
            "account_facts_rows": int(facts_arrow.num_rows),
            "region_summary_rows": int(region_arrow.num_rows),
        }
    except Exception as exc:
        emit_lineage_event(
            storage,
            event_type="FAIL",
            step="gold",
            airflow_run_id=airflow_run_id,
            inputs=inputs,
            error_message=str(exc),
        )
        raise
    finally:
        con.close()


def run_publish(settings: Settings, storage: Any, airflow_run_id: str) -> dict[str, Any]:
    """Atomically publish latest Gold account_facts to Postgres `serving.account_features` and manifest."""
    import duckdb
    import psycopg

    inputs = ["gold/account_facts", "gold/region_summary"]
    emit_lineage_event(
        storage,
        event_type="START",
        step="publish",
        airflow_run_id=airflow_run_id,
        inputs=inputs,
    )

    try:
        facts_dt = storage.open_delta("gold/account_facts")
        region_dt = storage.open_delta("gold/region_summary")
        facts_delta_ver = int(facts_dt.version())
        region_delta_ver = int(region_dt.version())
        gold_version = facts_delta_ver + 1

        facts_rows = facts_dt.to_pyarrow_table().to_pylist()

        max_source_ms: int | None = None
        bronze_arrow = storage.read_delta_arrow("bronze/cdc")
        if bronze_arrow is not None and bronze_arrow.num_rows > 0:
            con = duckdb.connect(":memory:")
            try:
                con.register("bronze_cdc", bronze_arrow)
                row = con.execute(
                    "SELECT MAX(source_ms) FROM bronze_cdc WHERE source_ms > 0"
                ).fetchone()
                if row and row[0] is not None:
                    max_source_ms = int(row[0])
            finally:
                con.close()

        account_ids = [str(r["account_id"]) for r in facts_rows]
        upsert_params = [
            (
                str(r["account_id"]),
                str(r["display_name"]),
                str(r["region"]),
                str(r["segment"]),
                str(r["status"]),
                int(r["credit_vnd"]),
                int(r["confirmed_orders_count"]),
                int(r["confirmed_total_vnd"]),
                int(r["open_credit_requests"]),
                gold_version,
            )
            for r in facts_rows
        ]

        with psycopg.connect(
            host=settings.pg_host,
            port=settings.pg_port,
            dbname=settings.pg_db,
            user=settings.pg_user,
            password=settings.pg_password,
            connect_timeout=10,
        ) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    if account_ids:
                        cur.execute(
                            "DELETE FROM serving.account_features WHERE NOT (account_id = ANY(%s))",
                            (account_ids,),
                        )
                    else:
                        cur.execute("DELETE FROM serving.account_features")

                    if upsert_params:
                        cur.executemany(
                            """
                            INSERT INTO serving.account_features (
                              account_id, display_name, region, segment, status, credit_vnd,
                              confirmed_orders_count, confirmed_total_vnd, open_credit_requests,
                              gold_version, updated_at
                            ) VALUES (
                              %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now()
                            )
                            ON CONFLICT (account_id) DO UPDATE SET
                              display_name = EXCLUDED.display_name,
                              region = EXCLUDED.region,
                              segment = EXCLUDED.segment,
                              status = EXCLUDED.status,
                              credit_vnd = EXCLUDED.credit_vnd,
                              confirmed_orders_count = EXCLUDED.confirmed_orders_count,
                              confirmed_total_vnd = EXCLUDED.confirmed_total_vnd,
                              open_credit_requests = EXCLUDED.open_credit_requests,
                              gold_version = EXCLUDED.gold_version,
                              updated_at = now()
                            """,
                            upsert_params,
                        )

        published_epoch = time.time()
        published_at = _utc_iso(published_epoch)
        cdc_delay_seconds = compute_cdc_delay_seconds(max_source_ms, published_epoch)

        manifest = {
            "gold_version": gold_version,
            "account_facts_delta_version": facts_delta_ver,
            "region_summary_delta_version": region_delta_ver,
            "published_at": published_at,
            "published_epoch": round(published_epoch, 3),
            "cdc_delay_seconds": cdc_delay_seconds,
            "row_count": len(facts_rows),
            "airflow_run_id": airflow_run_id,
        }
        from .metrics import record_publication

        storage.put_json("manifests/latest.json", manifest)
        record_publication(gold_version, published_epoch, cdc_delay_seconds)

        emit_lineage_event(
            storage,
            event_type="COMPLETE",
            step="publish",
            airflow_run_id=airflow_run_id,
            inputs=inputs,
            outputs=[
                {
                    "namespace": "postgres://capstone",
                    "name": "serving.account_features",
                    "rowCount": len(facts_rows),
                },
                {
                    "name": "manifests/latest.json",
                    "rowCount": 1,
                },
            ],
            extra_facets={
                "gold_version": gold_version,
                "cdc_delay_seconds": cdc_delay_seconds,
            },
        )
        return {
            "step": "publish",
            "changed": True,
            **manifest,
        }
    except Exception as exc:
        emit_lineage_event(
            storage,
            event_type="FAIL",
            step="publish",
            airflow_run_id=airflow_run_id,
            inputs=inputs,
            error_message=str(exc),
        )
        raise

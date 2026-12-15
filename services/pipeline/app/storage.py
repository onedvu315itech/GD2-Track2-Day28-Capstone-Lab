"""Delta Lake and S3/MinIO object storage wrapper for the pipeline service."""

from __future__ import annotations

import json
from typing import Any

import boto3
import pyarrow as pa
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

from .config import Settings


class LakeStorage:
    """Stateless client for Delta tables and JSON artifacts on MinIO bucket `lake`."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.bucket = settings.minio_bucket
        self.storage_options: dict[str, str] = {
            "AWS_ENDPOINT_URL": settings.minio_endpoint,
            "AWS_ACCESS_KEY_ID": settings.minio_access_key,
            "AWS_SECRET_ACCESS_KEY": settings.minio_secret_key,
            "AWS_REGION": "us-east-1",
            "AWS_ALLOW_HTTP": "true",
            "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
        }
        self._s3 = boto3.client(
            "s3",
            endpoint_url=settings.minio_endpoint,
            aws_access_key_id=settings.minio_access_key,
            aws_secret_access_key=settings.minio_secret_key,
            region_name="us-east-1",
            config=BotoConfig(signature_version="s3v4", s3={"addressing_style": "path"}),
        )

    def delta_uri(self, table_path: str) -> str:
        return f"s3://{self.bucket}/{table_path.strip('/')}"

    def open_delta(self, table_path: str, version: int | None = None) -> DeltaTable:
        uri = self.delta_uri(table_path)
        if version is None:
            return DeltaTable(uri, storage_options=self.storage_options)
        return DeltaTable(uri, version=version, storage_options=self.storage_options)

    def table_exists(self, table_path: str) -> bool:
        try:
            self.open_delta(table_path)
            return True
        except TableNotFoundError:
            return False
        except Exception as exc:
            msg = str(exc).lower()
            if "not a delta table" in msg or "no such" in msg or "not found" in msg:
                return False
            raise

    def read_delta_arrow(self, table_path: str, version: int | None = None) -> pa.Table | None:
        try:
            dt = self.open_delta(table_path, version=version)
        except TableNotFoundError:
            return None
        except Exception as exc:
            msg = str(exc).lower()
            if "not a delta table" in msg or "no such" in msg or "not found" in msg:
                return None
            raise
        return dt.to_pyarrow_table()

    def write_delta_arrow(
        self,
        table_path: str,
        table: pa.Table,
        mode: str = "overwrite",
    ) -> int:
        uri = self.delta_uri(table_path)
        write_deltalake(
            uri,
            table,
            mode=mode,
            storage_options=self.storage_options,
        )
        dt = self.open_delta(table_path)
        return int(dt.version())

    def delta_table_info(self, table_path: str) -> dict[str, Any] | None:
        try:
            dt = self.open_delta(table_path)
        except TableNotFoundError:
            return None
        except Exception as exc:
            msg = str(exc).lower()
            if "not a delta table" in msg or "no such" in msg or "not found" in msg:
                return None
            raise
        arrow_tbl = dt.to_pyarrow_table()
        delta_ver = int(dt.version())
        return {
            "table": table_path,
            "delta_version": delta_ver,
            "version": delta_ver + 1,
            "rows": int(arrow_tbl.num_rows),
        }

    def put_json(self, key: str, payload: Any) -> str:
        clean_key = key.lstrip("/")
        body = json.dumps(payload, ensure_ascii=False, indent=2, default=str).encode("utf-8")
        self._s3.put_object(
            Bucket=self.bucket,
            Key=clean_key,
            Body=body,
            ContentType="application/json; charset=utf-8",
        )
        return clean_key

    def get_json(self, key: str) -> Any | None:
        clean_key = key.lstrip("/")
        try:
            resp = self._s3.get_object(Bucket=self.bucket, Key=clean_key)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("NoSuchKey", "404", "NotFound"):
                return None
            raise
        raw = resp["Body"].read().decode("utf-8")
        return json.loads(raw)

    def list_objects(self, prefix: str) -> list[dict[str, Any]]:
        clean_prefix = prefix.lstrip("/")
        paginator = self._s3.get_paginator("list_objects_v2")
        items: list[dict[str, Any]] = []
        for page in paginator.paginate(Bucket=self.bucket, Prefix=clean_prefix):
            for obj in page.get("Contents", []):
                items.append(obj)
        return items

    def list_recent_json(self, prefix: str, limit: int = 20) -> list[dict[str, Any]]:
        objects = self.list_objects(prefix)
        json_objects = [o for o in objects if str(o.get("Key", "")).endswith(".json")]
        json_objects.sort(
            key=lambda o: (o.get("LastModified").timestamp() if o.get("LastModified") else 0.0, o.get("Key", "")),
            reverse=True,
        )
        results: list[dict[str, Any]] = []
        for obj in json_objects[: max(0, limit)]:
            data = self.get_json(obj["Key"])
            if data is not None:
                results.append(data)
        return results

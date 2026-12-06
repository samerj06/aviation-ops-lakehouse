import io
import json
from contextlib import closing
from typing import Any

import boto3
import polars
from botocore.config import Config

from aviation_ops.config import Settings, get_settings


class MinIOStorage:
    """S3-compatible object storage client for MinIO Bronze & Quarantine layers."""

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self.bucket = self.settings.minio_bucket
        self.client = boto3.client(
            "s3",
            endpoint_url=self.settings.minio_endpoint,
            aws_access_key_id=self.settings.minio_access_key,
            aws_secret_access_key=self.settings.minio_secret_key,
            region_name="us-east-1",
            config=Config(signature_version="s3v4"),
        )

    def write_parquet(self, df: polars.DataFrame, key: str) -> str:
        """Serialize a Polars DataFrame to Parquet in memory and stream upload to MinIO."""
        buffer = io.BytesIO()
        df.write_parquet(buffer)
        buffer.seek(0)
        self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=buffer,
            ContentType="application/octet-stream",
        )
        return key

    def write_quarantine_jsonl(self, records: list[dict[str, Any]], key: str) -> str | None:
        """Write rejected/malformed records as newline-delimited JSON to quarantine."""
        if not records:
            return None
        payload = "\n".join(json.dumps(record, default=str) for record in records) + "\n"
        self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=payload.encode("utf-8"),
            ContentType="application/x-ndjson",
        )
        return key

    def read_parquet(self, key: str) -> polars.DataFrame:
        """Download a Parquet object from MinIO and return a Polars DataFrame."""
        response = self.client.get_object(Bucket=self.bucket, Key=key)
        with closing(response["Body"]) as body:
            raw_bytes = body.read()
        return polars.read_parquet(io.BytesIO(raw_bytes))

    def read_text(self, key: str) -> str:
        """Download a UTF-8 text/JSONL object from MinIO with deterministic stream closure."""
        response = self.client.get_object(Bucket=self.bucket, Key=key)
        with closing(response["Body"]) as body:
            raw_bytes: bytes = body.read()
        return raw_bytes.decode("utf-8", errors="replace")

    def list_keys(self, prefix: str) -> list[str]:
        """List all object keys in the bucket under the given prefix."""
        keys: list[str] = []
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                keys.append(obj["Key"])
        return sorted(keys)

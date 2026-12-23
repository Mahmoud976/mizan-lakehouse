"""Object storage: a local directory, or an S3-compatible bucket (MinIO in the stack).

The lakehouse layers are plain Parquet files, so the same code path works on a
laptop and against MinIO/S3 without a table format in the way.
"""
from __future__ import annotations

import glob as globlib
import io
import json
import os
from pathlib import Path

import pandas as pd

from .config import Settings


class Storage:
    """Minimal file API used by the lake layers."""

    scheme = "file"

    def __init__(self, settings: Settings):
        self.settings = settings

    def _local(self, uri: str) -> Path:
        return Path(uri.replace("file://", ""))

    def exists(self, uri: str) -> bool:  # pragma: no cover - interface
        raise NotImplementedError

    def write_parquet(self, df: pd.DataFrame, uri: str) -> None:  # pragma: no cover
        raise NotImplementedError

    def read_parquet(self, uri: str) -> pd.DataFrame:  # pragma: no cover
        raise NotImplementedError

    def write_text(self, text: str, uri: str) -> None:  # pragma: no cover
        raise NotImplementedError

    def read_text(self, uri: str) -> str:  # pragma: no cover
        raise NotImplementedError

    def write_json(self, payload, uri: str) -> None:
        self.write_text(json.dumps(payload, indent=2, default=str), uri)

    def read_json(self, uri: str):
        return json.loads(self.read_text(uri))

    def glob(self, pattern: str) -> list[str]:  # pragma: no cover
        raise NotImplementedError


class LocalStorage(Storage):
    scheme = "file"

    def exists(self, uri: str) -> bool:
        return self._local(uri).exists()

    def write_parquet(self, df: pd.DataFrame, uri: str) -> None:
        path = self._local(uri)
        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(path, index=False)

    def read_parquet(self, uri: str) -> pd.DataFrame:
        return pd.read_parquet(self._local(uri))

    def write_text(self, text: str, uri: str) -> None:
        path = self._local(uri)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def read_text(self, uri: str) -> str:
        return self._local(uri).read_text(encoding="utf-8")

    def glob(self, pattern: str) -> list[str]:
        return sorted(globlib.glob(str(self._local(pattern))))


class S3Storage(Storage):
    """S3 / MinIO. Requires boto3 (``pip install '.[s3]'``)."""

    scheme = "s3"

    def __init__(self, settings: Settings):
        super().__init__(settings)
        import boto3  # imported lazily so the local engine needs no AWS dependency

        self.client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint,
            aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
        )
        self.bucket = settings.s3_bucket

    def _key(self, uri: str) -> str:
        for prefix in (f"s3a://{self.bucket}/", f"s3://{self.bucket}/"):
            if uri.startswith(prefix):
                return uri[len(prefix):]
        return uri

    def exists(self, uri: str) -> bool:
        try:
            self.client.head_object(Bucket=self.bucket, Key=self._key(uri))
            return True
        except Exception:  # noqa: BLE001 - a missing key is the only expected error
            return False

    def write_parquet(self, df: pd.DataFrame, uri: str) -> None:
        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False)
        self.client.put_object(Bucket=self.bucket, Key=self._key(uri), Body=buffer.getvalue())

    def read_parquet(self, uri: str) -> pd.DataFrame:
        response = self.client.get_object(Bucket=self.bucket, Key=self._key(uri))
        return pd.read_parquet(io.BytesIO(response["Body"].read()))

    def write_text(self, text: str, uri: str) -> None:
        self.client.put_object(Bucket=self.bucket, Key=self._key(uri), Body=text.encode("utf-8"))

    def read_text(self, uri: str) -> str:
        response = self.client.get_object(Bucket=self.bucket, Key=self._key(uri))
        return response["Body"].read().decode("utf-8")

    def glob(self, pattern: str) -> list[str]:
        prefix = self._key(pattern).split("*", 1)[0]
        listing = self.client.list_objects_v2(Bucket=self.bucket, Prefix=prefix)
        return [f"s3a://{self.bucket}/{item['Key']}" for item in listing.get("Contents", [])]


def get_storage(settings: Settings) -> Storage:
    return S3Storage(settings) if settings.storage == "s3" else LocalStorage(settings)

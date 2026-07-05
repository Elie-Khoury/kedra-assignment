"""Object storage (MinIO via the S3 API, using boto3).

WHY boto3 over the ``minio`` client: it's the standard, widely-understood S3
SDK, and pointing it at MinIO is a one-line ``endpoint_url`` override. Blobs
live here; Mongo holds only metadata + the object key (the metadata-store /
blob-store split).

Object keys in the landing bucket are **content-addressed**
(``{body}/{identifier}/{hash}.{ext}``) so identical content is written to the
same key (idempotent) and a changed document coexists as a new object — never
an overwrite, honouring the append-only landing zone.
"""

from __future__ import annotations

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from wrc_pipeline.config import Settings

# Map response Content-Type -> file extension. Classifying by the header
# (not the URL) is deliberate: some URLs 301-redirect and extensions can lie.
CONTENT_TYPE_EXT = {
    "text/html": "html",
    "application/pdf": "pdf",
    "application/msword": "doc",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": "docx",
}


def ext_for_content_type(content_type: str | None, fallback: str = "bin") -> str:
    """Derive a file extension from a Content-Type header value."""
    if not content_type:
        return fallback
    base = content_type.split(";", 1)[0].strip().lower()
    return CONTENT_TYPE_EXT.get(base, fallback)


class ObjectStore:
    """Thin, testable wrapper over an S3-compatible bucket."""

    def __init__(self, settings: Settings) -> None:
        self._client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint_url,
            aws_access_key_id=settings.s3_access_key,
            aws_secret_access_key=settings.s3_secret_key,
            region_name=settings.s3_region,
            config=Config(signature_version="s3v4"),
        )

    def ensure_bucket(self, bucket: str) -> None:
        """Create the bucket if it does not exist. Idempotent."""
        try:
            self._client.head_bucket(Bucket=bucket)
        except ClientError:
            self._client.create_bucket(Bucket=bucket)

    def exists(self, bucket: str, key: str) -> bool:
        try:
            self._client.head_object(Bucket=bucket, Key=key)
            return True
        except ClientError:
            return False

    def put_bytes(self, bucket: str, key: str, data: bytes, content_type: str | None) -> None:
        self._client.put_object(
            Bucket=bucket,
            Key=key,
            Body=data,
            ContentType=content_type or "application/octet-stream",
        )

    def get_bytes(self, bucket: str, key: str) -> bytes:
        return self._client.get_object(Bucket=bucket, Key=key)["Body"].read()


def landing_key(body: str, identifier: str, file_hash: str, ext: str) -> str:
    """Content-addressed landing object key."""
    return f"{body}/{identifier}/{file_hash}.{ext}"

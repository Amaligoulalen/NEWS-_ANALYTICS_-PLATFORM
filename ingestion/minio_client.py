"""
ingestion/minio_client.py
=========================
MinIO client wrapper for all Data Lake (bronze/silver/gold) operations.
Handles bucket management, JSON upload/download, and listing objects.
"""

import io
import json
import logging
import os
from datetime import date as dt_date
from datetime import datetime
from typing import Dict, Iterator, List, Optional

from minio import Minio
from minio.error import S3Error

logger = logging.getLogger(__name__)


class MinIOClient:
    """
    Wrapper around the MinIO Python SDK.
    Provides high-level methods for the news analytics Data Lake.
    """

    def __init__(
        self,
        endpoint: Optional[str] = None,
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        secure: bool = False,
    ):
        self.endpoint = endpoint or os.getenv("MINIO_ENDPOINT", "minio:9000")
        self.access_key = access_key or os.getenv("MINIO_ROOT_USER", "minioadmin")
        self.secret_key = secret_key or os.getenv("MINIO_ROOT_PASSWORD", "MinioPass2024!")
        self.secure = secure

        self.client = Minio(
            endpoint=self.endpoint,
            access_key=self.access_key,
            secret_key=self.secret_key,
            secure=self.secure,
        )
        logger.info(f"MinIO client initialized: endpoint={self.endpoint}")

    # ------------------------------------------------------------------ #
    # Bucket management
    # ------------------------------------------------------------------ #

    def ensure_bucket(self, bucket_name: str) -> None:
        """Create bucket if it does not exist."""
        try:
            if not self.client.bucket_exists(bucket_name):
                self.client.make_bucket(bucket_name)
                logger.info(f"Bucket created: {bucket_name}")
            else:
                logger.debug(f"Bucket already exists: {bucket_name}")
        except S3Error as e:
            logger.error(f"Failed to ensure bucket {bucket_name}: {e}")
            raise

    # ------------------------------------------------------------------ #
    # Upload operations
    # ------------------------------------------------------------------ #

    def upload_json(
        self,
        bucket: str,
        object_name: str,
        data: Dict | List,
        metadata: Optional[Dict] = None,
    ) -> str:
        """
        Serialize data to JSON and upload to MinIO.
        Returns the full object path: bucket/object_name.
        """
        try:
            self.ensure_bucket(bucket)
            def _default(obj):
                if isinstance(obj, (datetime, dt_date)):
                    return obj.isoformat()
                return str(obj)

            json_bytes = json.dumps(
                data,
                ensure_ascii=False,
                indent=2,
                default=_default,
            ).encode("utf-8")
            stream = io.BytesIO(json_bytes)
            length = len(json_bytes)

            self.client.put_object(
                bucket_name=bucket,
                object_name=object_name,
                data=stream,
                length=length,
                content_type="application/json",
                metadata=metadata or {},
            )
            path = f"{bucket}/{object_name}"
            logger.info(f"Uploaded JSON: {path} ({length} bytes)")
            return path
        except S3Error as e:
            logger.error(f"Upload failed for {bucket}/{object_name}: {e}")
            raise

    def upload_text(
        self,
        bucket: str,
        object_name: str,
        text: str,
        content_type: str = "text/plain",
    ) -> str:
        """Upload plain text content."""
        try:
            self.ensure_bucket(bucket)
            encoded = text.encode("utf-8")
            stream = io.BytesIO(encoded)
            self.client.put_object(
                bucket_name=bucket,
                object_name=object_name,
                data=stream,
                length=len(encoded),
                content_type=content_type,
            )
            return f"{bucket}/{object_name}"
        except S3Error as e:
            logger.error(f"Upload text failed: {e}")
            raise

    # ------------------------------------------------------------------ #
    # Download / Read operations
    # ------------------------------------------------------------------ #

    def download_json(self, bucket: str, object_name: str) -> Optional[Dict | List]:
        """Download and deserialize a JSON object from MinIO."""
        try:
            response = self.client.get_object(bucket, object_name)
            content = response.read()
            response.close()
            response.release_conn()
            return json.loads(content.decode("utf-8"))
        except S3Error as e:
            logger.error(f"Download failed for {bucket}/{object_name}: {e}")
            return None

    def list_objects(
        self,
        bucket: str,
        prefix: str = "",
        recursive: bool = True,
    ) -> List[str]:
        """List all object names in a bucket with optional prefix."""
        try:
            objects = self.client.list_objects(
                bucket_name=bucket,
                prefix=prefix,
                recursive=recursive,
            )
            return [obj.object_name for obj in objects]
        except S3Error as e:
            logger.error(f"List objects failed for {bucket}/{prefix}: {e}")
            return []

    def object_exists(self, bucket: str, object_name: str) -> bool:
        """Check whether an object exists in a bucket."""
        try:
            self.client.stat_object(bucket, object_name)
            return True
        except S3Error:
            return False

    # ------------------------------------------------------------------ #
    # Convenience path builders
    # ------------------------------------------------------------------ #

    @staticmethod
    def build_bronze_path(source: str, run_date: Optional[datetime] = None) -> str:
        """
        Build a timestamped path for bronze layer.
        Format: raw/<source>/YYYY/MM/DD/HHMMSS.json
        """
        dt = run_date or datetime.utcnow()
        return (
            f"raw/{source}/"
            f"{dt.year}/{dt.month:02d}/{dt.day:02d}/"
            f"{dt.hour:02d}{dt.minute:02d}{dt.second:02d}.json"
        )

    @staticmethod
    def build_silver_path(source: str, run_date: Optional[datetime] = None) -> str:
        """Build a timestamped path for silver layer."""
        dt = run_date or datetime.utcnow()
        return (
            f"cleaned/{source}/"
            f"{dt.year}/{dt.month:02d}/{dt.day:02d}/"
            f"{dt.hour:02d}{dt.minute:02d}{dt.second:02d}.json"
        )

    @staticmethod
    def build_gold_path(table: str, run_date: Optional[datetime] = None) -> str:
        """Build a timestamped path for gold layer."""
        dt = run_date or datetime.utcnow()
        return (
            f"analytics/{table}/"
            f"{dt.year}/{dt.month:02d}/{dt.day:02d}/"
            f"{dt.hour:02d}{dt.minute:02d}{dt.second:02d}.json"
        )

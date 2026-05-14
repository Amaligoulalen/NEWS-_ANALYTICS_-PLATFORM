import json
import logging
import os
from datetime import datetime
from typing import Dict, Optional
from uuid import uuid4

from kafka import KafkaConsumer

from ingestion.minio_client import MinIOClient

logger = logging.getLogger(__name__)


class KafkaNewsConsumer:
    def __init__(
        self,
        bootstrap_servers: Optional[str] = None,
        topic: Optional[str] = None,
        group_id: Optional[str] = None,
        enable_auto_commit: bool = False,
    ):
        self.bootstrap_servers = bootstrap_servers or os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
        )
        self.topic = topic or os.getenv("KAFKA_TOPIC_RAW", "raw-news-articles")
        self.group_id = group_id or os.getenv("KAFKA_CONSUMER_GROUP", "news-consumer-group")
        self.consumer = KafkaConsumer(
            self.topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.group_id,
            enable_auto_commit=enable_auto_commit,
            auto_offset_reset="latest",
            consumer_timeout_ms=1000,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )
        self.minio = MinIOClient()
        self.bronze_bucket = os.getenv("MINIO_BUCKET_BRONZE", "bronze")
        self.minio.ensure_bucket(self.bronze_bucket)

    def _object_name(self, source: str, dt: datetime) -> str:
        return (
            f"raw/{source}/"
            f"{dt.year}/{dt.month:02d}/{dt.day:02d}/"
            f"{dt.hour:02d}{dt.minute:02d}{dt.second:02d}_{uuid4().hex}.json"
        )

    def consume_to_minio(self, max_messages: int = 200, timeout_seconds: int = 30) -> Dict[str, int]:
        started = datetime.utcnow()
        written = 0
        skipped = 0

        while written + skipped < max_messages:
            if (datetime.utcnow() - started).total_seconds() > timeout_seconds:
                break
            polled = self.consumer.poll(timeout_ms=1000, max_records=50)
            if not polled:
                continue
            for _tp, records in polled.items():
                for record in records:
                    article = record.value
                    if not isinstance(article, dict):
                        skipped += 1
                        continue
                    source = str(article.get("source", "unknown") or "unknown")
                    dt = datetime.utcnow()
                    payload = {
                        "source": source,
                        "scraped_at": article.get("scraped_at") or dt.isoformat(),
                        "ingestion_layer": "stream",
                        "kafka": {
                            "topic": record.topic,
                            "partition": record.partition,
                            "offset": record.offset,
                            "timestamp": record.timestamp,
                        },
                        "article_count": 1,
                        "articles": [article],
                    }
                    obj_name = self._object_name(source, dt)
                    try:
                        self.minio.upload_json(self.bronze_bucket, obj_name, payload)
                        written += 1
                    except Exception as exc:
                        logger.error(f"MinIO write failed: {exc}", exc_info=True)
                        skipped += 1
                        continue
                    if not self.consumer.config.get("enable_auto_commit", False):
                        self.consumer.commit()
                    if written + skipped >= max_messages:
                        break

        return {"written": written, "skipped": skipped}

    def close(self) -> None:
        try:
            self.consumer.close()
        except Exception:
            return

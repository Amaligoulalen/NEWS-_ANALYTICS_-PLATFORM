import json
import logging
import os
from datetime import datetime
from typing import Dict, Iterable, List, Optional

from kafka import KafkaProducer

logger = logging.getLogger(__name__)


class KafkaNewsProducer:
    def __init__(
        self,
        bootstrap_servers: Optional[str] = None,
        topic: Optional[str] = None,
        client_id: str = "news-producer",
    ):
        self.bootstrap_servers = bootstrap_servers or os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
        )
        self.topic = topic or os.getenv("KAFKA_TOPIC_RAW", "raw-news-articles")
        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            client_id=client_id,
            acks="all",
            linger_ms=50,
            retries=5,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            key_serializer=lambda k: (k or "").encode("utf-8"),
        )

    def send_article(self, article: Dict) -> None:
        url = str(article.get("url", "") or "")
        payload = dict(article)
        payload["stream_produced_at"] = datetime.utcnow().isoformat()
        payload["ingestion_layer"] = payload.get("ingestion_layer") or "stream"
        self.producer.send(self.topic, key=url, value=payload)

    def send_articles(self, articles: Iterable[Dict]) -> int:
        n = 0
        for art in articles:
            try:
                self.send_article(art)
                n += 1
            except Exception as exc:
                logger.warning(f"Kafka send failed: {exc}", exc_info=True)
        self.producer.flush()
        return n

    def close(self) -> None:
        try:
            self.producer.flush()
        finally:
            self.producer.close()


def produce_from_scrapers(scrapers: List, max_articles_per_source: int = 15) -> Dict[str, int]:
    producer = KafkaNewsProducer()
    summary: Dict[str, int] = {}
    total = 0
    try:
        for scraper in scrapers:
            source = getattr(scraper, "source_name", "unknown")
            try:
                scraped = scraper.scrape()
            except Exception as exc:
                logger.error(f"Scraper failed for {source}: {exc}", exc_info=True)
                scraped = []
            scraped = scraped[:max_articles_per_source]
            produced = producer.send_articles(scraped)
            summary[source] = produced
            total += produced
        summary["total"] = total
        return summary
    finally:
        producer.close()

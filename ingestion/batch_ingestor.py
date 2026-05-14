"""
ingestion/batch_ingestor.py
============================
Batch ingestion orchestrator.
Runs all scrapers, aggregates articles, stores raw JSON to MinIO bronze layer.
"""

import logging
import os
import sys
from datetime import datetime
from typing import Dict, List

# Ensure project root is on path
sys.path.insert(0, "/opt/airflow")

from ingestion.minio_client import MinIOClient
from scrapers.hespress_scraper import HespressScraper
from scrapers.bbc_scraper import BbcScraper
from scrapers.aljazeera_scraper import AlJazeeraScraper

logger = logging.getLogger(__name__)


# Maximum articles per source per run
MAX_ARTICLES_PER_SOURCE = int(os.getenv("MAX_ARTICLES_PER_SOURCE", "15"))

# All scrapers — registered here (Reuters removed)
SCRAPERS = [
    HespressScraper(max_articles=MAX_ARTICLES_PER_SOURCE),
    BbcScraper(max_articles=MAX_ARTICLES_PER_SOURCE),
    AlJazeeraScraper(max_articles=MAX_ARTICLES_PER_SOURCE),
]


def run_batch_ingestion(run_date: datetime = None) -> Dict:
    """
    Run all scrapers and store raw articles in MinIO bronze bucket.

    Returns a summary dict with counts per source and total.
    """
    run_date = run_date or datetime.utcnow()
    minio = MinIOClient()
    bucket = os.getenv("MINIO_BUCKET_BRONZE", "bronze")
    minio.ensure_bucket(bucket)

    summary: Dict[str, int] = {}
    all_articles: List[Dict] = []

    for scraper in SCRAPERS:
        source_name = scraper.source_name
        logger.info(f"Starting scraper: {source_name}")
        try:
            articles = scraper.scrape()
        except Exception as exc:
            logger.error(f"Scraper {source_name} failed: {exc}", exc_info=True)
            articles = []

        count = len(articles)
        summary[source_name] = count
        all_articles.extend(articles)
        logger.info(f"Scraper {source_name} returned {count} articles")

        if articles:
            # Store per-source raw file in bronze
            path = MinIOClient.build_bronze_path(source_name, run_date)
            payload = {
                "source": source_name,
                "scraped_at": run_date.isoformat(),
                "article_count": count,
                "articles": articles,
            }
            minio.upload_json(bucket, path, payload)
            logger.info(f"Stored {count} raw articles → bronze/{path}")

    summary["total"] = len(all_articles)

    # Also store a combined batch file
    combined_path = MinIOClient.build_bronze_path("combined", run_date)
    minio.upload_json(
        bucket,
        combined_path,
        {
            "batch_run": run_date.isoformat(),
            "total_articles": summary["total"],
            "per_source": {k: v for k, v in summary.items() if k != "total"},
            "articles": all_articles,
        },
    )
    logger.info(
        f"Batch ingestion complete. Total: {summary['total']} articles | "
        f"Summary: {summary}"
    )
    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    result = run_batch_ingestion()
    print(f"Ingestion result: {result}")
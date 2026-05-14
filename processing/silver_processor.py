"""
processing/silver_processor.py
================================
Silver Layer Processor.

Reads raw articles from MinIO bronze,
applies cleaning and normalization,
runs data quality checks,
saves to MinIO silver and writes to PostgreSQL articles table.

Transformations applied:
- HTML tag removal
- Whitespace normalization
- Language detection (langdetect)
- Duplicate URL removal
- Short-content filtering
- Word count computation
- Content hashing for deduplication
"""

import hashlib
import json
import logging
import os
import re
import sys
from datetime import datetime
from typing import Dict, List, Optional, Tuple

sys.path.insert(0, "/opt/airflow")

from bs4 import BeautifulSoup
from langdetect import detect, LangDetectException

from database.db_client import DBClient
from ingestion.minio_client import MinIOClient
from quality.data_quality import DataQualityChecker
from governance.metadata_logger import MetadataLogger

logger = logging.getLogger(__name__)


def remove_html(text: str) -> str:
    """Strip all HTML tags from text using BeautifulSoup."""
    if not text:
        return ""
    soup = BeautifulSoup(text, "lxml")
    return soup.get_text(separator=" ")


def normalize_whitespace(text: str) -> str:
    """Collapse multiple spaces/newlines into single space."""
    text = re.sub(r"[\r\n\t]+", " ", text)
    text = re.sub(r" {2,}", " ", text)
    return text.strip()


def normalize_text(text: str) -> str:
    """Full normalization pipeline: HTML removal + whitespace cleanup."""
    text = remove_html(text)
    text = normalize_whitespace(text)
    return text


def detect_language(text: str) -> str:
    """Detect article language using langdetect. Returns ISO 639-1 code."""
    if not text or len(text) < 20:
        return "unknown"
    try:
        return detect(text[:1000])
    except LangDetectException:
        return "unknown"


def compute_hash(content: str) -> str:
    """SHA-256 hash of article content for deduplication."""
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def count_words(text: str) -> int:
    """Count words in text."""
    return len(text.split()) if text else 0


def parse_date(date_str: str) -> Optional[datetime]:
    """
    Attempt to parse various date string formats.
    Returns datetime or None if parsing fails.
    """
    if not date_str:
        return None

    formats = [
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%dT%H:%M:%S%z",
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d",
        "%d/%m/%Y %H:%M",
        "%d/%m/%Y",
        "%B %d, %Y",
        "%d %B %Y",
    ]
    for fmt in formats:
        try:
            # Remove timezone offset for simple parsing
            clean = re.sub(r"\+\d{2}:\d{2}$", "", date_str).strip()
            return datetime.strptime(clean, fmt)
        except ValueError:
            continue
    return None


def clean_article(raw: Dict) -> Dict:
    """
    Apply all cleaning transformations to a raw article.
    Returns cleaned article dict.
    """
    cleaned = raw.copy()

    # Normalize title
    cleaned["title"] = normalize_text(raw.get("title", ""))

    # Normalize content
    raw_content = raw.get("content", "")
    cleaned_content = normalize_text(raw_content)
    cleaned["content"] = cleaned_content

    # Normalize author
    cleaned["author"] = normalize_text(raw.get("author", "Unknown"))

    # Detect language from content
    cleaned["language"] = detect_language(cleaned_content)

    # Word count
    cleaned["word_count"] = count_words(cleaned_content)

    # Content hash (for dedup)
    cleaned["content_hash"] = compute_hash(cleaned_content)

    # Parse date
    raw_date = raw.get("date", "")
    parsed_dt = parse_date(raw_date)
    cleaned["published_date"] = parsed_dt.isoformat() if parsed_dt else None
    cleaned["date_raw"] = raw_date

    return cleaned


class SilverProcessor:
    """
    Orchestrates the Bronze → Silver transformation pipeline.
    """

    def __init__(self):
        self.minio = MinIOClient()
        self.db = DBClient()
        self.quality = DataQualityChecker()
        self.metadata = MetadataLogger()
        self.bronze_bucket = os.getenv("MINIO_BUCKET_BRONZE", "bronze")
        self.silver_bucket = os.getenv("MINIO_BUCKET_SILVER", "silver")

    def process_all(self, run_date: datetime = None) -> Dict:
        """
        Read all unprocessed bronze files, clean them,
        run quality checks, and write to silver + PostgreSQL.
        """
        run_date = run_date or datetime.utcnow()
        pipeline_id = f"silver_{run_date.strftime('%Y%m%d_%H%M%S')}"
        started = datetime.utcnow()

        self.metadata.log_pipeline_start(
            pipeline_name="silver_processing",
            pipeline_id=pipeline_id,
            source_layer="bronze",
            target_layer="silver",
        )

        # List all bronze files for today
        date_prefix = f"raw/{run_date.year}/{run_date.month:02d}/{run_date.day:02d}/"
        bronze_objects = self.minio.list_objects(self.bronze_bucket, prefix="raw/")

        total_in = 0
        total_out = 0
        total_rejected = 0
        processed_urls: set = set()

        for obj_name in bronze_objects:
            raw_data = self.minio.download_json(self.bronze_bucket, obj_name)
            if not raw_data:
                continue

            articles = raw_data.get("articles", [])
            source = raw_data.get("source", "unknown")
            logger.info(f"Processing {len(articles)} raw articles from {obj_name}")
            total_in += len(articles)

            cleaned_articles = []
            for raw_article in articles:
                url = raw_article.get("url", "")

                # Skip duplicate URLs within this run
                if url in processed_urls:
                    continue
                processed_urls.add(url)

                # Apply cleaning
                cleaned = clean_article(raw_article)

                # Data quality validation
                is_valid, reason = self.quality.validate(cleaned, pipeline_id)
                if not is_valid:
                    self.quality.reject(cleaned, reason, pipeline_id)
                    total_rejected += 1
                    continue

                cleaned["bronze_path"] = f"{self.bronze_bucket}/{obj_name}"
                cleaned["ingestion_layer"] = raw_data.get("ingestion_layer", "batch")
                cleaned_articles.append(cleaned)

            if cleaned_articles:
                # Save to MinIO silver
                silver_path = MinIOClient.build_silver_path(source, run_date)
                full_silver = self.minio.upload_json(
                    self.silver_bucket,
                    silver_path,
                    {"source": source, "articles": cleaned_articles},
                )

                # Add silver path to each article
                for art in cleaned_articles:
                    art["silver_path"] = full_silver

                # Write to PostgreSQL
                inserted = self.db.upsert_articles(cleaned_articles)
                total_out += inserted
                logger.info(
                    f"Silver: {inserted} articles inserted for {source}"
                )

        duration = (datetime.utcnow() - started).total_seconds()
        self.metadata.log_pipeline_end(
            pipeline_name="silver_processing",
            pipeline_id=pipeline_id,
            records_in=total_in,
            records_out=total_out,
            records_rejected=total_rejected,
            duration_seconds=duration,
        )

        return {
            "total_in": total_in,
            "total_out": total_out,
            "total_rejected": total_rejected,
            "duration_seconds": duration,
        }

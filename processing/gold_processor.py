"""
processing/gold_processor.py
=============================
Gold Layer Processor.

Reads from PostgreSQL silver articles table,
computes analytics aggregations,
writes results to:
  - article_trends
  - source_statistics
  - keyword_frequency
  - articles_per_day
  - MinIO gold bucket (JSON snapshots)
"""

import logging
import os
import re
import sys
from collections import Counter
from datetime import datetime, date, timedelta
from typing import Dict, List, Optional, Tuple

sys.path.insert(0, "/opt/airflow")

from database.db_client import DBClient
from ingestion.minio_client import MinIOClient
from governance.metadata_logger import MetadataLogger

logger = logging.getLogger(__name__)

# ── Stop words (multilingual) ──────────────────────────────────────────────────
STOP_WORDS = {
    # English
    "the", "a", "an", "and", "or", "but", "in", "on", "at", "to", "for",
    "of", "with", "by", "from", "is", "was", "are", "were", "be", "been",
    "being", "have", "has", "had", "do", "does", "did", "will", "would",
    "could", "should", "may", "might", "shall", "can", "not", "no", "nor",
    "so", "yet", "both", "either", "neither", "each", "more", "most",
    "that", "this", "these", "those", "it", "its", "he", "she", "they",
    "we", "you", "i", "me", "him", "her", "us", "them", "my", "your",
    "his", "our", "their", "which", "who", "what", "when", "where", "how",
    "as", "if", "than", "then", "also", "said", "say", "says", "told",
    "after", "before", "about", "over", "up", "out", "into", "through",
    "during", "between", "against", "only", "own", "same", "other",
    "however", "while", "although", "because", "since", "until",
    # French
    "le", "la", "les", "de", "du", "des", "un", "une", "et", "ou", "est",
    "en", "au", "aux", "par", "sur", "sous", "dans", "avec", "pour", "que",
    "qui", "se", "il", "elle", "nous", "vous", "ils", "elles", "ce", "son",
    "sa", "ses", "mon", "ma", "mes", "ton", "ta", "tes", "leur", "leurs",
    # Arabic common words (transliterated)
    "في", "من", "إلى", "على", "أن", "هذا", "هذه", "التي", "الذي",
    # Common news artifacts
    "click", "read", "more", "also", "new", "reuters", "bbc", "aljazeera",
    "hespress", "image", "photo", "video", "sign", "share", "email",
    "subscribe", "advertisement", "sponsored", "related",
}

MIN_WORD_LENGTH = 3
TOP_KEYWORDS = 50


def tokenize(text: str) -> List[str]:
    """
    Simple whitespace + punctuation tokenizer.
    Returns lowercased alphabetic tokens longer than MIN_WORD_LENGTH
    that are not in STOP_WORDS.
    """
    if not text:
        return []
    # Keep only letters and spaces (handles Latin and Arabic scripts)
    tokens = re.findall(r"\b[a-zA-Z\u0600-\u06FF]{3,}\b", text.lower())
    return [t for t in tokens if t not in STOP_WORDS and len(t) >= MIN_WORD_LENGTH]


class GoldProcessor:
    """
    Computes gold-layer analytics from silver articles in PostgreSQL.
    """

    def __init__(self):
        self.db = DBClient()
        self.minio = MinIOClient()
        self.metadata = MetadataLogger()
        self.gold_bucket = os.getenv("MINIO_BUCKET_GOLD", "gold")

    def run(self, target_date: date = None) -> Dict:
        """
        Run all gold aggregations for the given date.
        Defaults to yesterday to ensure silver data is complete.
        """
        target_date = target_date or date.today() - timedelta(days=1)
        pipeline_id = f"gold_{target_date.strftime('%Y%m%d')}_{datetime.utcnow().strftime('%H%M%S')}"
        started = datetime.utcnow()

        self.metadata.log_pipeline_start(
            pipeline_name="gold_analytics",
            pipeline_id=pipeline_id,
            source_layer="silver",
            target_layer="gold",
        )

        logger.info(f"Running gold analytics for date: {target_date}")

        lookback_days = int(os.getenv("GOLD_LOOKBACK_DAYS", "7"))

        articles_for_day = self.db.get_articles_for_date(target_date)
        logger.info(f"Loaded {len(articles_for_day)} silver articles for {target_date}")

        recent_articles = self.db.get_articles_last_days(lookback_days)
        logger.info(f"Loaded {len(recent_articles)} silver articles for last {lookback_days} days")

        results = {}

        # 1. Compute article trends
        trends = self._compute_article_trends(articles_for_day, target_date)
        self.db.upsert_article_trends(trends)
        results["trends"] = len(trends)

        # 2. Compute source statistics
        stats = self._compute_source_statistics(recent_articles)
        self.db.upsert_source_statistics(stats)
        results["source_stats"] = len(stats)

        # 3. Compute keyword frequencies
        keywords = self._compute_keyword_frequencies(recent_articles, target_date)
        self.db.upsert_keyword_frequencies(keywords)
        results["keywords"] = len(keywords)

        # 4. Compute articles per day
        apd = self._compute_articles_per_day(articles_for_day, target_date)
        self.db.upsert_articles_per_day(apd)
        results["articles_per_day"] = 1

        # 5. Save gold snapshot to MinIO
        snapshot = {
            "computed_at": datetime.utcnow().isoformat(),
            "target_date": str(target_date),
            "trends": trends,
            "source_statistics": stats,
            "top_keywords": keywords[:20],
            "articles_per_day": apd,
        }
        gold_path = MinIOClient.build_gold_path("analytics_snapshot", datetime.utcnow())
        self.minio.upload_json(self.gold_bucket, gold_path, snapshot)

        duration = (datetime.utcnow() - started).total_seconds()
        self.metadata.log_pipeline_end(
            pipeline_name="gold_analytics",
            pipeline_id=pipeline_id,
            records_in=len(articles_for_day),
            records_out=sum(results.values()),
            records_rejected=0,
            duration_seconds=duration,
        )

        logger.info(f"Gold processing complete: {results}")
        return results

    # ── Aggregation methods ──────────────────────────────────────────────── #

    def _compute_article_trends(
        self, articles: List[Dict], target_date: date
    ) -> List[Dict]:
        """Group articles by source and category for the target date."""
        counter: Dict[Tuple, int] = Counter()
        word_totals: Dict[Tuple, int] = {}
        word_counts_n: Dict[Tuple, int] = {}

        for art in articles:
            source = art.get("source", "unknown")
            category = art.get("category", "General") or "General"
            key = (source, category)
            counter[key] += 1
            wc = art.get("word_count", 0) or 0
            word_totals[key] = word_totals.get(key, 0) + wc
            word_counts_n[key] = word_counts_n.get(key, 0) + 1

        trends = []
        for (source, category), count in counter.items():
            n = word_counts_n[(source, category)]
            avg_wc = word_totals[(source, category)] / n if n > 0 else 0
            trends.append(
                {
                    "trend_date": str(target_date),
                    "source": source,
                    "category": category,
                    "article_count": count,
                    "avg_word_count": round(avg_wc, 2),
                }
            )

        return trends

    def _compute_source_statistics(self, articles: List[Dict]) -> List[Dict]:
        """Aggregate per-source statistics over all provided articles."""
        source_data: Dict[str, Dict] = {}

        for art in articles:
            source = art.get("source", "unknown")
            if source not in source_data:
                source_data[source] = {
                    "total": 0,
                    "word_total": 0,
                    "categories": [],
                    "languages": set(),
                    "last_date": None,
                }
            d = source_data[source]
            d["total"] += 1
            d["word_total"] += art.get("word_count", 0) or 0
            cat = art.get("category", "General")
            if cat:
                d["categories"].append(cat)
            lang = art.get("language", "unknown")
            if lang and lang != "unknown":
                d["languages"].add(lang)
            pub = art.get("published_date")
            if pub and (d["last_date"] is None or pub > d["last_date"]):
                d["last_date"] = pub

        stats = []
        for source, d in source_data.items():
            top_cat = None
            if d["categories"]:
                top_cat = Counter(d["categories"]).most_common(1)[0][0]
            avg_wc = d["word_total"] / d["total"] if d["total"] > 0 else 0
            stats.append(
                {
                    "source": source,
                    "total_articles": d["total"],
                    "avg_word_count": round(avg_wc, 2),
                    "top_category": top_cat,
                    "languages_detected": list(d["languages"]),
                    "last_scraped_at": d["last_date"],
                }
            )
        return stats

    def _compute_keyword_frequencies(
        self, articles: List[Dict], target_date: date
    ) -> List[Dict]:
        """Extract and count keywords from article content and titles."""
        source_kw: Dict[Tuple[str, str], int] = Counter()

        for art in articles:
            source = art.get("source", "unknown")
            text = (art.get("title", "") or "") + " " + (art.get("content", "") or "")
            tokens = tokenize(text)
            for token in tokens:
                source_kw[(token, source)] += 1

        # Build keyword records sorted by frequency desc
        keywords = []
        for (keyword, source), freq in sorted(
            source_kw.items(), key=lambda x: x[1], reverse=True
        )[:TOP_KEYWORDS]:
            keywords.append(
                {
                    "keyword": keyword,
                    "frequency": freq,
                    "source": source,
                    "trend_date": str(target_date),
                }
            )

        return keywords

    def _compute_articles_per_day(
        self, articles: List[Dict], target_date: date
    ) -> Dict:
        """Count total, batch, and stream articles for the target date."""
        total = len(articles)
        batch = sum(
            1 for a in articles if a.get("ingestion_layer", "batch") == "batch"
        )
        stream = total - batch

        return {
            "article_date": str(target_date),
            "total_count": total,
            "batch_count": batch,
            "stream_count": stream,
        }

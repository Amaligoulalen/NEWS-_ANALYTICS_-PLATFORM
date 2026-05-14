"""
database/db_client.py
======================
PostgreSQL client for the News Analytics Platform.
Provides all database operations needed by the pipeline layers.
Uses psycopg2 with connection pooling via SQLAlchemy.
"""

import logging
import os
import sys
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from typing import Any, Dict, Generator, List, Optional, Tuple

import psycopg2
import psycopg2.extras
from psycopg2 import pool

sys.path.insert(0, "/opt/airflow")

logger = logging.getLogger(__name__)


def _get_dsn() -> str:
    """Build PostgreSQL DSN from environment variables."""
    return (
        f"host={os.getenv('POSTGRES_HOST', 'postgres')} "
        f"port={os.getenv('POSTGRES_PORT', '5432')} "
        f"dbname={os.getenv('POSTGRES_DB', 'news_analytics')} "
        f"user={os.getenv('POSTGRES_USER', 'newsadmin')} "
        f"password={os.getenv('POSTGRES_PASSWORD', 'NewsPass2024!')}"
    )


class DBClient:
    """
    Thread-safe PostgreSQL client using a connection pool.
    All operations use psycopg2 with RealDictCursor for dict row access.
    """

    def __init__(self):
        self._pool = psycopg2.pool.ThreadedConnectionPool(
            minconn=1,
            maxconn=10,
            dsn=_get_dsn(),
        )
        logger.info("DBClient: connection pool initialized")

    @contextmanager
    def _cursor(self) -> Generator:
        """Context manager: get connection, yield cursor, commit or rollback."""
        conn = self._pool.getconn()
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                yield cur
            conn.commit()
        except Exception as e:
            conn.rollback()
            logger.error(f"DB error — rolled back: {e}", exc_info=True)
            raise
        finally:
            self._pool.putconn(conn)

    # ──────────────────────────────────────────────────────────────────── #
    # ARTICLES (Silver layer)
    # ──────────────────────────────────────────────────────────────────── #

    def upsert_articles(self, articles: List[Dict]) -> int:
        """
        Upsert cleaned articles into the articles table.
        Conflict on URL — update if word_count improved.
        Returns number of rows inserted/updated.
        """
        sql = """
        INSERT INTO articles (
            title, author, published_date, category, content,
            source, url, language, word_count, content_hash,
            ingestion_layer, bronze_path, silver_path, updated_at
        ) VALUES (
            %(title)s, %(author)s, %(published_date)s, %(category)s, %(content)s,
            %(source)s, %(url)s, %(language)s, %(word_count)s, %(content_hash)s,
            %(ingestion_layer)s, %(bronze_path)s, %(silver_path)s, NOW()
        )
        ON CONFLICT (url) DO UPDATE SET
            title         = EXCLUDED.title,
            content       = EXCLUDED.content,
            word_count    = EXCLUDED.word_count,
            language      = EXCLUDED.language,
            content_hash  = EXCLUDED.content_hash,
            silver_path   = EXCLUDED.silver_path,
            updated_at    = NOW()
        WHERE articles.content_hash IS DISTINCT FROM EXCLUDED.content_hash;
        """
        count = 0
        with self._cursor() as cur:
            for art in articles:
                try:
                    # Parse published_date if it's a string
                    pub = art.get("published_date")
                    if isinstance(pub, str):
                        try:
                            pub = datetime.fromisoformat(pub)
                        except (ValueError, TypeError):
                            pub = None

                    cur.execute(
                        sql,
                        {
                            "title": art.get("title", "")[:1000],
                            "author": art.get("author", "Unknown")[:255],
                            "published_date": pub,
                            "category": art.get("category", "General")[:100],
                            "content": art.get("content", ""),
                            "source": art.get("source", "unknown")[:100],
                            "url": art.get("url", "")[:2048],
                            "language": art.get("language", "unknown")[:10],
                            "word_count": art.get("word_count", 0),
                            "content_hash": art.get("content_hash", ""),
                            "ingestion_layer": art.get("ingestion_layer", "batch"),
                            "bronze_path": art.get("bronze_path", ""),
                            "silver_path": art.get("silver_path", ""),
                        },
                    )
                    count += cur.rowcount
                except Exception as e:
                    logger.warning(f"Failed to upsert article {art.get('url')}: {e}")
        return count

    def get_articles_for_date(self, target_date: date) -> List[Dict]:
        """Fetch all articles published or ingested on target_date."""
        sql = """
        SELECT id, title, author, published_date, category, content,
               source, url, language, word_count, content_hash,
               ingestion_layer, created_at
        FROM articles
        WHERE DATE(published_date) = %s
           OR DATE(created_at) = %s
        ORDER BY created_at DESC;
        """
        with self._cursor() as cur:
            cur.execute(sql, (target_date, target_date))
            return [dict(row) for row in cur.fetchall()]

    def get_recent_articles(self, limit: int = 100) -> List[Dict]:
        """Fetch the most recent N articles."""
        with self._cursor() as cur:
            cur.execute(
                "SELECT * FROM articles ORDER BY created_at DESC LIMIT %s;",
                (limit,),
            )
            return [dict(row) for row in cur.fetchall()]

    def get_articles_last_days(self, days: int = 7) -> List[Dict]:
        since = datetime.utcnow() - timedelta(days=days)
        sql = """
        SELECT id, title, author, published_date, category, content,
               source, url, language, word_count, content_hash,
               ingestion_layer, created_at
        FROM articles
        WHERE COALESCE(published_date, created_at) >= %s
        ORDER BY created_at DESC;
        """
        with self._cursor() as cur:
            cur.execute(sql, (since,))
            return [dict(row) for row in cur.fetchall()]

    def url_exists(self, url: str) -> bool:
        """Check if an article URL already exists."""
        with self._cursor() as cur:
            cur.execute("SELECT 1 FROM articles WHERE url = %s;", (url,))
            return cur.fetchone() is not None

    # ──────────────────────────────────────────────────────────────────── #
    # GOLD LAYER TABLES
    # ──────────────────────────────────────────────────────────────────── #

    def upsert_article_trends(self, trends: List[Dict]) -> None:
        """Upsert article trend records."""
        sql = """
        INSERT INTO article_trends
            (trend_date, source, category, article_count, avg_word_count, computed_at)
        VALUES (%s, %s, %s, %s, %s, NOW())
        ON CONFLICT (trend_date, source, category) DO UPDATE SET
            article_count  = EXCLUDED.article_count,
            avg_word_count = EXCLUDED.avg_word_count,
            computed_at    = NOW();
        """
        with self._cursor() as cur:
            for t in trends:
                cur.execute(
                    sql,
                    (
                        t["trend_date"],
                        t["source"],
                        t["category"],
                        t["article_count"],
                        t["avg_word_count"],
                    ),
                )

    def upsert_source_statistics(self, stats: List[Dict]) -> None:
        """Upsert per-source statistics."""
        sql = """
        INSERT INTO source_statistics
            (source, total_articles, avg_word_count, top_category,
             languages_detected, last_scraped_at, computed_at)
        VALUES (%s, %s, %s, %s, %s, %s, NOW())
        ON CONFLICT (source) DO UPDATE SET
            total_articles    = EXCLUDED.total_articles,
            avg_word_count    = EXCLUDED.avg_word_count,
            top_category      = EXCLUDED.top_category,
            languages_detected = EXCLUDED.languages_detected,
            last_scraped_at   = EXCLUDED.last_scraped_at,
            computed_at       = NOW();
        """
        with self._cursor() as cur:
            for s in stats:
                last = s.get("last_scraped_at")
                if isinstance(last, str):
                    try:
                        last = datetime.fromisoformat(last)
                    except (ValueError, TypeError):
                        last = None
                cur.execute(
                    sql,
                    (
                        s["source"],
                        s["total_articles"],
                        s["avg_word_count"],
                        s.get("top_category"),
                        s.get("languages_detected", []),
                        last,
                    ),
                )

    def upsert_keyword_frequencies(self, keywords: List[Dict]) -> None:
        """Upsert keyword frequency records."""
        sql = """
        INSERT INTO keyword_frequency
            (keyword, frequency, source, trend_date, computed_at)
        VALUES (%s, %s, %s, %s, NOW())
        ON CONFLICT (keyword, source, trend_date) DO UPDATE SET
            frequency   = EXCLUDED.frequency,
            computed_at = NOW();
        """
        with self._cursor() as cur:
            for kw in keywords:
                cur.execute(
                    sql,
                    (
                        kw["keyword"][:200],
                        kw["frequency"],
                        kw["source"][:100],
                        kw["trend_date"],
                    ),
                )

    def upsert_articles_per_day(self, apd: Dict) -> None:
        """Upsert daily article count."""
        sql = """
        INSERT INTO articles_per_day
            (article_date, total_count, batch_count, stream_count, computed_at)
        VALUES (%s, %s, %s, %s, NOW())
        ON CONFLICT (article_date) DO UPDATE SET
            total_count  = EXCLUDED.total_count,
            batch_count  = EXCLUDED.batch_count,
            stream_count = EXCLUDED.stream_count,
            computed_at  = NOW();
        """
        with self._cursor() as cur:
            cur.execute(
                sql,
                (
                    apd["article_date"],
                    apd["total_count"],
                    apd["batch_count"],
                    apd["stream_count"],
                ),
            )

    # ──────────────────────────────────────────────────────────────────── #
    # REJECTED ARTICLES (Data Quality)
    # ──────────────────────────────────────────────────────────────────── #

    def insert_rejected_article(
        self,
        raw_data: Dict,
        reason: str,
        pipeline_run_id: str = "",
    ) -> None:
        """Store a rejected article with its rejection reason."""
        import json
        sql = """
        INSERT INTO rejected_articles
            (raw_data, rejection_reason, source, url, pipeline_run_id, rejected_at)
        VALUES (%s, %s, %s, %s, %s, NOW());
        """
        with self._cursor() as cur:
            cur.execute(
                sql,
                (
                    psycopg2.extras.Json(raw_data),
                    reason[:255],
                    str(raw_data.get("source", ""))[:100],
                    str(raw_data.get("url", ""))[:2048],
                    pipeline_run_id[:100],
                ),
            )

    # ──────────────────────────────────────────────────────────────────── #
    # PIPELINE LOGS (Governance)
    # ──────────────────────────────────────────────────────────────────── #

    def insert_pipeline_log(self, log_entry: Dict) -> None:
        """Insert a pipeline execution log record."""
        sql = """
        INSERT INTO pipeline_logs (
            pipeline_name, dag_id, task_id, run_id, status,
            records_in, records_out, records_rejected,
            source_layer, target_layer, error_message,
            started_at, finished_at, duration_seconds
        ) VALUES (
            %(pipeline_name)s, %(dag_id)s, %(task_id)s, %(run_id)s, %(status)s,
            %(records_in)s, %(records_out)s, %(records_rejected)s,
            %(source_layer)s, %(target_layer)s, %(error_message)s,
            %(started_at)s, %(finished_at)s, %(duration_seconds)s
        );
        """
        with self._cursor() as cur:
            cur.execute(sql, log_entry)

    def insert_pipeline_metadata(self, metadata: Dict) -> None:
        """Insert a pipeline metadata / lineage record."""
        sql = """
        INSERT INTO pipeline_metadata (
            entity_type, entity_name, layer, source_path, target_path,
            transformation, record_count, tags, created_by
        ) VALUES (
            %(entity_type)s, %(entity_name)s, %(layer)s, %(source_path)s,
            %(target_path)s, %(transformation)s, %(record_count)s,
            %(tags)s, %(created_by)s
        );
        """
        with self._cursor() as cur:
            cur.execute(sql, metadata)

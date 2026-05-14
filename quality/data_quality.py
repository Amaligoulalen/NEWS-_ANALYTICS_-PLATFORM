"""
quality/data_quality_improved.py
==================================
Improved Data Quality Checker with relaxed rules and detailed logging.

Key changes:
- Language "unknown" is now a WARNING, not a REJECT
- Min content length reduced from 200 to 100 chars
- Min word count reduced from 50 to 30
- Better logging for debugging
"""

import logging
import re
from typing import Dict, Optional, Tuple

from database.db_client import DBClient

logger = logging.getLogger(__name__)


class DataQualityChecker:
    """
    Data quality validation with relaxed thresholds for better coverage.
    Log all rejections with reasons for debugging.
    """

    def __init__(
        self,
        min_title_len: int = 5,           # REDUCED from 8
        min_content_len: int = 100,       # REDUCED from 200
        min_word_count: int = 30,         # REDUCED from 50
        reject_unknown_language: bool = False,  # CHANGED: now a warning
    ):
        self.min_title_len = min_title_len
        self.min_content_len = min_content_len
        self.min_word_count = min_word_count
        self.reject_unknown_language = reject_unknown_language
        self.db = DBClient()

    def validate(self, article: Dict, pipeline_run_id: str = "") -> Tuple[bool, str]:
        """
        Validate article. Returns (is_valid, rejection_reason).
        Rejection reason is empty string if valid.
        """
        
        title = (article.get("title") or "").strip()
        content = (article.get("content") or "").strip()
        url = (article.get("url") or "").strip()
        source = (article.get("source") or "").strip()
        wc = article.get("word_count") or 0
        language = (article.get("language") or "unknown").strip()

        # Validation checks (in order of strictness)
        
        # CRITICAL: Source
        if not source:
            logger.warning(f"[{pipeline_run_id}] Rejecting: missing source")
            return False, "missing_source"
        
        # CRITICAL: URL format
        if not url or not re.match(r"^https?://", url):
            logger.warning(f"[{pipeline_run_id}] {source}: invalid URL format: {url}")
            return False, "invalid_url"
        
        # CRITICAL: Duplicate check
        try:
            if self.db.url_exists(url):
                logger.debug(f"[{pipeline_run_id}] {source}: duplicate URL (already exists)")
                return False, "duplicate_url"
        except Exception as e:
            logger.error(f"[{pipeline_run_id}] Error checking duplicate: {e}")
            return False, "duplicate_check_failed"
        
        # MODERATE: Title quality
        if len(title) < self.min_title_len:
            logger.warning(
                f"[{pipeline_run_id}] {source}: title too short "
                f"({len(title)} < {self.min_title_len}): '{title}'"
            )
            return False, "title_too_short"
        
        # MODERATE: Content exists
        if len(content) < self.min_content_len:
            logger.warning(
                f"[{pipeline_run_id}] {source}: content too short "
                f"({len(content)} < {self.min_content_len})"
            )
            return False, "content_too_short"
        
        # MODERATE: Word count
        if wc < self.min_word_count:
            logger.warning(
                f"[{pipeline_run_id}] {source}: word count too low "
                f"({wc} < {self.min_word_count})"
            )
            return False, "word_count_too_low"
        
        # MODERATE: Content hash (deduplication)
        if not article.get("content_hash"):
            logger.warning(f"[{pipeline_run_id}] {source}: missing content hash")
            return False, "missing_content_hash"
        
        # SOFT: Language detection
        if language == "unknown":
            if self.reject_unknown_language:
                logger.warning(f"[{pipeline_run_id}] {source}: language unknown")
                return False, "language_unknown"
            else:
                logger.info(
                    f"[{pipeline_run_id}] {source}: language detection inconclusive, "
                    f"accepting anyway. Title: '{title[:50]}...'"
                )
        
        # Article passed all checks
        logger.info(
            f"[{pipeline_run_id}] ✅ {source}: ACCEPTED - "
            f"{wc} words, language={language}, url={url}"
        )
        return True, ""

    def reject(self, article: Dict, reason: str, pipeline_run_id: str = "") -> None:
        """Log rejected article to database."""
        try:
            source = article.get("source", "unknown")
            url = article.get("url", "unknown")
            logger.info(
                f"[{pipeline_run_id}] Recording rejection: {source} | {reason} | {url}"
            )
            self.db.insert_rejected_article(article, reason, pipeline_run_id)
        except Exception as exc:
            logger.warning(f"[{pipeline_run_id}] Failed to persist rejected article: {exc}")


# Configuration options for different use cases

class StrictDataQualityChecker(DataQualityChecker):
    """Stricter validation - use for production."""
    def __init__(self):
        super().__init__(
            min_title_len=8,
            min_content_len=200,
            min_word_count=50,
            reject_unknown_language=True,
        )


class RelaxedDataQualityChecker(DataQualityChecker):
    """Relaxed validation - use for collecting diverse sources."""
    def __init__(self):
        super().__init__(
            min_title_len=5,
            min_content_len=80,
            min_word_count=20,
            reject_unknown_language=False,
        )


class DebugDataQualityChecker(DataQualityChecker):
    """Very relaxed - use only for debugging scraper issues."""
    def __init__(self):
        super().__init__(
            min_title_len=3,
            min_content_len=50,
            min_word_count=10,
            reject_unknown_language=False,
        )
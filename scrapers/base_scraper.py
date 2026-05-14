"""
scrapers/base_scraper.py
========================
Abstract base class for all news scrapers.
Provides shared HTTP session, headers, and standardized article schema.
"""

import logging
import time
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Dict, List, Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)


class BaseScraper(ABC):
    """
    Abstract base scraper with retry logic, session management,
    and standardized article output format.
    """

    # Realistic browser headers to avoid bot detection
    DEFAULT_HEADERS: Dict[str, str] = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/120.0.0.0 Safari/537.36"
        ),
        "Accept": (
            "text/html,application/xhtml+xml,application/xml;"
            "q=0.9,image/avif,image/webp,*/*;q=0.8"
        ),
        "Accept-Language": "en-US,en;q=0.9,fr;q=0.8,ar;q=0.7",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
        "Upgrade-Insecure-Requests": "1",
        "Cache-Control": "no-cache",
    }

    def __init__(self, timeout: int = 30, max_articles: int = 15, delay: float = 1.5):
        """
        Args:
            timeout:      HTTP request timeout in seconds.
            max_articles: Maximum articles to scrape per run.
            delay:        Polite delay between requests in seconds.
        """
        self.timeout = timeout
        self.max_articles = max_articles
        self.delay = delay
        self.session = self._build_session()

    def _build_session(self) -> requests.Session:
        """Create a requests Session with retry strategy."""
        session = requests.Session()
        retry = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        session.headers.update(self.DEFAULT_HEADERS)
        return session

    def get_page(self, url: str, extra_headers: Optional[Dict] = None) -> Optional[str]:
        """
        Fetch a URL and return the HTML content as string.
        Returns None on any HTTP or connection error.
        """
        try:
            headers = self.DEFAULT_HEADERS.copy()
            if extra_headers:
                headers.update(extra_headers)
            response = self.session.get(url, headers=headers, timeout=self.timeout)
            response.raise_for_status()
            time.sleep(self.delay)
            return response.text
        except requests.exceptions.HTTPError as e:
            logger.warning(f"HTTP error fetching {url}: {e}")
        except requests.exceptions.ConnectionError as e:
            logger.warning(f"Connection error fetching {url}: {e}")
        except requests.exceptions.Timeout:
            logger.warning(f"Timeout fetching {url}")
        except requests.exceptions.RequestException as e:
            logger.warning(f"Request error fetching {url}: {e}")
        return None

    @abstractmethod
    def scrape(self) -> List[Dict]:
        """
        Scrape news articles from the source.
        Must return a list of article dicts built via build_article().
        """
        pass

    @property
    @abstractmethod
    def source_name(self) -> str:
        """Return the canonical name of this source."""
        pass

    def build_article(
        self,
        title: str,
        author: str,
        date: str,
        category: str,
        content: str,
        url: str,
    ) -> Dict:
        """
        Build a standardized article dictionary.
        All scrapers MUST use this method to ensure consistent schema.
        """
        return {
            "title": (title or "").strip(),
            "author": (author or "Unknown").strip(),
            "date": (date or datetime.utcnow().isoformat()).strip(),
            "category": (category or "General").strip(),
            "content": (content or "").strip(),
            "source": self.source_name,
            "url": (url or "").strip(),
            "scraped_at": datetime.utcnow().isoformat(),
        }
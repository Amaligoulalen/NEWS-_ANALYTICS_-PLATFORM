"""
scrapers/hespress_scraper.py
============================
Scraper for Hespress — Morocco's leading online news portal.
URL: https://www.hespress.com
Extracts Moroccan news in Arabic and French.
"""

import feedparser
import logging
import re
from typing import Dict, List, Optional

import requests
from bs4 import BeautifulSoup

from scrapers.base_scraper import BaseScraper

logger = logging.getLogger(__name__)

HESPRESS_BASE_URL = "https://www.hespress.com"

# Common browser User-Agent to avoid being blocked
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    )
}


class HespressScraper(BaseScraper):
    """Scrapes news articles from hespress.com."""

    @property
    def source_name(self) -> str:
        return "hespress"

    # ------------------------------------------------------------------
    # Helper to fetch a page with a proper User-Agent
    # ------------------------------------------------------------------
    def _fetch_page(self, url: str) -> str:
        """Download a page using requests + User-Agent, returns text or empty string."""
        try:
            resp = requests.get(url, headers=HEADERS, timeout=30)
            resp.raise_for_status()
            return resp.text
        except Exception as exc:
            logger.error(f"[Hespress] Failed to fetch {url}: {exc}")
            return ""

    # ------------------------------------------------------------------
    def scrape(self) -> List[Dict]:
        """Fetch articles from the Hespress RSS feed, then full content."""
        articles: List[Dict] = []
        feed_url = "https://www.hespress.com/feed"

        logger.info(f"[Hespress] Fetching RSS: {feed_url}")
        # Use a proper User-Agent, otherwise feedparser gets blocked
        feed = feedparser.parse(
            feed_url,
            agent=HEADERS["User-Agent"]
        )

        if feed.bozo:
            logger.warning(f"[Hespress] RSS parse warning: {feed.bozo_exception}")

        logger.info(f"[Hespress] RSS entries found: {len(feed.entries)}")

        for entry in feed.entries:
            if len(articles) >= self.max_articles:
                break

            link = entry.get("link", "")
            if not link:
                continue

            # Category from RSS tags
            category = "politique"
            if hasattr(entry, "tags"):
                for tag in entry.tags:
                    if tag.term and not tag.term.startswith("post-"):
                        category = tag.term
                        break

            # RSS summary as fallback
            rss_summary = entry.get("summary", "")

            article = self._scrape_article(link, category=category)

            if article:
                if not article.get("content"):
                    article["content"] = rss_summary
                articles.append(article)

        logger.info(f"[Hespress] Total scraped: {len(articles)} articles")
        return articles

    # ------------------------------------------------------------------
    def _scrape_article(self, url: str, category: str) -> Optional[Dict]:
        """Fetch and parse a single Hespress article page."""
        html = self._fetch_page(url)
        if not html:
            return None

        soup = BeautifulSoup(html, "html.parser")

        # Title
        title_tag = (
            soup.find("h1", class_="post-title")
            or soup.find("h1")
        )
        title = title_tag.get_text(strip=True) if title_tag else ""
        if not title:
            return None

        # Author
        author_tag = soup.find("span", class_="author-name") or soup.find("a", class_="author")
        author = author_tag.get_text(strip=True) if author_tag else "Hespress"

        # Date
        date_tag = (
            soup.find("time")
            or soup.find("span", class_="post-date")
            or soup.find("span", class_="date")
        )
        if date_tag:
            date_str = date_tag.get("datetime") or date_tag.get_text(strip=True)
        else:
            date_str = ""

        # Content
        content_tag = (
            soup.find("div", class_="post-content")
            or soup.find("div", class_="article-body")
            or soup.find("div", class_="entry-content")
        )
        content = ""
        if content_tag:
            for tag in content_tag.find_all(["script", "style", "aside"]):
                tag.decompose()
            content = content_tag.get_text(separator=" ", strip=True)

        # Category from URL
        url_parts = url.strip("/").split("/")
        detected_category = category
        if len(url_parts) > 3:
            detected_category = url_parts[3] if url_parts[3] else category

        return self.build_article(
            title=title,
            author=author,
            date=date_str,
            category=detected_category,
            content=content,
            url=url,
        )
"""
scrapers/reuters_scraper.py
===========================
Scraper for Reuters (reuters.com).
Extracts world news, business, and technology articles.
"""

import feedparser
import logging
import re
from typing import Dict, List, Optional

import requests
from bs4 import BeautifulSoup

from scrapers.base_scraper import BaseScraper

logger = logging.getLogger(__name__)

REUTERS_BASE_URL = "https://www.reuters.com"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    )
}


class ReutersScraper(BaseScraper):
    """Scrapes news articles from reuters.com."""

    @property
    def source_name(self) -> str:
        return "reuters"

    def _fetch_page(self, url: str) -> str:
        """Download a page with a real browser User-Agent."""
        try:
            resp = requests.get(url, headers=HEADERS, timeout=30)
            resp.raise_for_status()
            return resp.text
        except Exception as exc:
            logger.error(f"[Reuters] Failed to fetch {url}: {exc}")
            return ""

    # ------------------------------------------------------------------
    def scrape(self) -> List[Dict]:
        articles: List[Dict] = []

        # Primary RSS feed (may need a valid User-Agent)
        feed_url = "https://www.reuters.com/arc/outboundfeeds/v3/all/?outputType=xml"
        logger.info(f"[Reuters] Trying RSS: {feed_url}")

        # First attempt: let feedparser fetch with a browser User-Agent
        feed = feedparser.parse(
            feed_url,
            agent=HEADERS["User-Agent"]
        )

        # If syntax error, try fetching the feed ourselves and parse locally
        if feed.bozo:
            logger.warning(f"[Reuters] RSS parse error: {feed.bozo_exception}")
            # Fetch the XML manually
            raw_xml = self._fetch_page(feed_url)
            if raw_xml:
                feed = feedparser.parse(raw_xml)
                if feed.bozo:
                    logger.error("[Reuters] Still cannot parse RSS feed after direct fetch")
                    return articles
            else:
                return articles

        logger.info(f"[Reuters] RSS entries: {len(feed.entries)}")

        for entry in feed.entries:
            if len(articles) >= self.max_articles:
                break

            link = entry.get("link", "")
            if not link:
                continue

            # Category from tags
            category = "world"
            if hasattr(entry, "tags"):
                for tag in entry.tags:
                    term = tag.get("term", "").lower()
                    if term in {"world", "business", "technology", "markets", "science"}:
                        category = term
                        break

            rss_summary = entry.get("summary", "")

            article = self._scrape_article(link, category=category)

            if article:
                if not article.get("content"):
                    article["content"] = rss_summary
                articles.append(article)

        logger.info(f"[Reuters] Total scraped: {len(articles)} articles")
        return articles

    # ------------------------------------------------------------------
    def _scrape_article(self, url: str, category: str) -> Optional[Dict]:
        """Fetch and parse a single Reuters article page."""
        html = self._fetch_page(url)
        if not html:
            return None

        soup = BeautifulSoup(html, "html.parser")

        # Title
        title_tag = (
            soup.find("h1", attrs={"data-testid": "Heading"})
            or soup.find("h1", class_=re.compile(r"[Aa]rticle[Hh]eader|[Hh]eadline"))
            or soup.find("h1")
        )
        title = title_tag.get_text(strip=True) if title_tag else ""
        if not title:
            return None

        # Author
        author_tag = (
            soup.find("a", attrs={"data-testid": "AuthorName"})
            or soup.find("span", class_=re.compile(r"[Aa]uthor"))
            or soup.find("a", class_=re.compile(r"[Aa]uthor"))
        )
        author = author_tag.get_text(strip=True) if author_tag else "Reuters"

        # Date
        date_tag = (
            soup.find("time")
            or soup.find("span", attrs={"data-testid": "DateLine"})
        )
        date_str = ""
        if date_tag:
            date_str = (
                date_tag.get("datetime", "")
                or date_tag.get("data-timestamp", "")
                or date_tag.get_text(strip=True)
            )

        # Content – Reuters paragraphs
        paragraphs = soup.find_all("div", attrs={"data-testid": "paragraph-0"})
        if not paragraphs:
            paragraphs = soup.find_all("p", attrs={"data-testid": re.compile("paragraph")})
        if not paragraphs:
            body = soup.find("div", class_=re.compile(r"[Aa]rticle[Bb]ody|[Ss]toryBody"))
            if body:
                for s in body.find_all(["script", "style", "aside"]):
                    s.decompose()
                content = body.get_text(separator=" ", strip=True)
            else:
                content = ""
        else:
            content = " ".join(p.get_text(separator=" ", strip=True) for p in paragraphs)

        return self.build_article(
            title=title,
            author=author,
            date=date_str,
            category=category,
            content=content,
            url=url,
        )
"""
scrapers/bbc_scraper.py
=======================
Scraper for BBC News.
URL: https://www.bbc.com/news
"""

import logging
import re
from typing import Dict, List, Optional

import feedparser
import requests
from bs4 import BeautifulSoup

from scrapers.base_scraper import BaseScraper

logger = logging.getLogger(__name__)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    )
}


class BbcScraper(BaseScraper):
    """Scrapes news articles from bbc.com."""

    @property
    def source_name(self) -> str:
        return "bbc"

    def _fetch_page(self, url: str) -> str:
        try:
            resp = requests.get(url, headers=HEADERS, timeout=30)
            resp.raise_for_status()
            return resp.text
        except Exception as exc:
            logger.error(f"[BBC] Failed to fetch {url}: {exc}")
            return ""

    def scrape(self) -> List[Dict]:
        articles: List[Dict] = []
        feed_url = "https://feeds.bbci.co.uk/news/world/rss.xml"
        logger.info(f"[BBC] Fetching RSS: {feed_url}")
        feed = feedparser.parse(feed_url)

        if feed.bozo:
            logger.warning(f"[BBC] RSS parse warning: {feed.bozo_exception}")

        logger.info(f"[BBC] RSS entries found: {len(feed.entries)}")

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
                    if tag.term and tag.term.lower() in {"world", "uk", "business", "technology", "science", "health"}:
                        category = tag.term.lower()
                        break

            rss_summary = entry.get("summary", "")
            article = self._scrape_article(link, category=category)

            if article:
                if not article.get("content"):
                    article["content"] = rss_summary
                articles.append(article)

        logger.info(f"[BBC] Total scraped: {len(articles)} articles")
        return articles

    def _scrape_article(self, url: str, category: str) -> Optional[Dict]:
        html = self._fetch_page(url)
        if not html:
            return None

        soup = BeautifulSoup(html, "html.parser")

        # Title
        title_tag = soup.find("h1") or soup.find("title")
        title = title_tag.get_text(strip=True) if title_tag else ""
        if not title:
            return None

        # Author
        author_tag = soup.find("span", class_=re.compile("Contributor")) or soup.find("a", class_=re.compile("author"))
        author = author_tag.get_text(strip=True) if author_tag else "BBC"

        # Date
        date_tag = soup.find("time") or soup.find("meta", {"name": "originalPublicationDate"})
        date_str = ""
        if date_tag:
            date_str = date_tag.get("datetime") or date_tag.get("content") or date_tag.get_text(strip=True)
        else:
            date_str = ""

        # Content
        body = soup.find("article") or soup.find("div", class_=re.compile("story-body"))
        content = ""
        if body:
            for s in body.find_all(["script", "style", "aside", "nav"]):
                s.decompose()
            content = body.get_text(separator=" ", strip=True)

        return self.build_article(
            title=title,
            author=author,
            date=date_str,
            category=category,
            content=content,
            url=url,
        )
"""
scrapers/aljazeera_scraper.py
=============================
Scraper for Al Jazeera English (aljazeera.com).
Extracts world, economy, science, and sport news.
"""

import logging
import re
from typing import Dict, List, Optional

from bs4 import BeautifulSoup

from scrapers.base_scraper import BaseScraper

logger = logging.getLogger(__name__)

AJ_BASE_URL = "https://www.aljazeera.com"

AJ_SECTIONS = [
    ("news",        f"{AJ_BASE_URL}/news/"),
    ("economy",     f"{AJ_BASE_URL}/economy/"),
    ("science",     f"{AJ_BASE_URL}/science-technology/"),
    ("sports",      f"{AJ_BASE_URL}/sports/"),
    ("human-rights", f"{AJ_BASE_URL}/human-rights/"),
]


class AlJazeeraScraper(BaseScraper):
    """Scrapes news articles from aljazeera.com (English edition)."""

    @property
    def source_name(self) -> str:
        return "aljazeera"

    def scrape(self) -> List[Dict]:
        """
        Iterate through Al Jazeera sections, collect article links,
        then fetch each full article.
        """
        articles: List[Dict] = []

        for section_name, section_url in AJ_SECTIONS:
            if len(articles) >= self.max_articles:
                break

            logger.info(f"[AlJazeera] Fetching section: {section_name}")
            listing_html = self.get_page(section_url)
            if not listing_html:
                continue

            links = self._extract_article_links(listing_html, section_name)
            logger.info(f"[AlJazeera] Found {len(links)} links in {section_name}")

            for link_info in links:
                if len(articles) >= self.max_articles:
                    break
                article = self._scrape_article(
                    link_info["url"], link_info["category"]
                )
                if article:
                    articles.append(article)

        logger.info(f"[AlJazeera] Total scraped: {len(articles)} articles")
        return articles

    def _extract_article_links(
        self, html: str, category: str
    ) -> List[Dict[str, str]]:
        """Extract Al Jazeera article links from a section listing."""
        soup = BeautifulSoup(html, "lxml")
        links: List[Dict[str, str]] = []
        seen: set = set()

        # Al Jazeera article URLs match: /YYYY/MM/DD/slug
        for a in soup.find_all("a", href=True):
            href = a["href"]
            if re.match(r"^/\w.+/\d{4}/\d{1,2}/\d{1,2}/.+", href):
                if "opinion" in href or "videos" in href or "programs" in href:
                    continue
                full_url = AJ_BASE_URL + href if not href.startswith("http") else href
                if full_url not in seen:
                    seen.add(full_url)
                    links.append({"url": full_url, "category": category})

        # Fallback: find article cards
        if not links:
            for card in soup.find_all("article"):
                a = card.find("a", href=True)
                if a:
                    href = a["href"]
                    full_url = AJ_BASE_URL + href if not href.startswith("http") else href
                    if full_url not in seen:
                        seen.add(full_url)
                        links.append({"url": full_url, "category": category})

        return links[:self.max_articles]

    def _scrape_article(self, url: str, category: str) -> Optional[Dict]:
        """Fetch and parse a single Al Jazeera article."""
        html = self.get_page(url)
        if not html:
            return None

        soup = BeautifulSoup(html, "lxml")

        # Title
        title_tag = (
            soup.find("h1", class_=re.compile(r"[Aa]rticle[Hh]eader|[Hh]eadline|[Tt]itle"))
            or soup.find("h1")
        )
        title = title_tag.get_text(strip=True) if title_tag else ""
        if not title:
            return None

        # Author
        author_tag = (
            soup.find("div", class_=re.compile(r"[Aa]uthor|[Bb]yline"))
            or soup.find("span", class_=re.compile(r"[Aa]uthor"))
            or soup.find("a", class_=re.compile(r"[Aa]uthor"))
        )
        author = author_tag.get_text(strip=True) if author_tag else "Al Jazeera"
        author = re.sub(r"^[Bb]y\s+", "", author).strip()

        # Date
        date_tag = soup.find("time") or soup.find("span", class_=re.compile(r"[Dd]ate"))
        date_str = ""
        if date_tag:
            date_str = date_tag.get("datetime", "") or date_tag.get_text(strip=True)

        # Content
        content_div = (
            soup.find("div", class_=re.compile(r"[Aa]rticle[Bb]ody|wysiwyg|[Ss]tory"))
            or soup.find("div", attrs={"data-article-el": "body"})
        )
        content = ""
        if content_div:
            for tag in content_div.find_all(["script", "style", "aside", "figure", "nav"]):
                tag.decompose()
            content = content_div.get_text(separator=" ", strip=True)
        else:
            # Try collecting all paragraphs inside article tag
            article_tag = soup.find("article")
            if article_tag:
                paragraphs = article_tag.find_all("p")
                content = " ".join(p.get_text(strip=True) for p in paragraphs)

        return self.build_article(
            title=title,
            author=author,
            date=date_str,
            category=category,
            content=content,
            url=url,
        )
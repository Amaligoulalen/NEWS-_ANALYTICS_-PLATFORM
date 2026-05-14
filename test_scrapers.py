from scrapers.hespress_scraper import HespressScraper
from scrapers.bbc_scraper import BbcScraper

h = HespressScraper()
articles = h.scrape()
print(f"Hespress returned {len(articles)} articles")
if articles:
    print(articles[0]["title"], articles[0]["url"])

b = BbcScraper()
articles = b.scrape()
print(f"BBC returned {len(articles)} articles")
if articles:
    print(articles[0]["title"], articles[0]["url"])
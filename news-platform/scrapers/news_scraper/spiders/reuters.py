"""Reuters (English)."""
import scrapy
from dateutil import parser as dateparser

from news_scraper.spiders.base import BaseArticleSpider


class ReutersSpider(BaseArticleSpider):
    name = "reuters"
    source = "reuters"
    language = "en"
    country = "US"
    allowed_domains = ["www.reuters.com", "reuters.com"]
    start_urls = ["https://www.reuters.com/world/"]

    def parse(self, response):
        for href in response.css("a[href*='/world/'], a[href*='/business/']::attr(href)").getall():
            if href:
                yield scrapy.Request(response.urljoin(href), callback=self.parse_article)

    def parse_article(self, response):
        title = response.css("h1::text").get()
        if not title:
            return
        author = response.css('[class*="author-name"]::text').get(default="").strip()
        date_raw = response.css("time::attr(datetime)").get(default="")
        try:
            pub = dateparser.parse(date_raw).isoformat() if date_raw else ""
        except Exception:  # noqa: BLE001
            pub = ""
        category_path = [p for p in response.url.split("/") if p]
        category = category_path[2] if len(category_path) >= 3 else "world"
        paragraphs = response.css('[data-testid="paragraph-"] *::text, article p::text').getall()
        yield self.make_item(
            response,
            title=title.strip(),
            author=author,
            publication_date=pub,
            category=category,
            content=self.join_text(paragraphs),
        )

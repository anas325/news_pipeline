"""Akhbarona — Moroccan news (Arabic)."""
import scrapy
from dateutil import parser as dateparser

from news_scraper.spiders.base import BaseArticleSpider


class AkhbaronaSpider(BaseArticleSpider):
    name = "akhbarona"
    source = "akhbarona"
    language = "ar"
    country = "MA"
    allowed_domains = ["www.akhbarona.com", "akhbarona.com"]
    start_urls = ["https://www.akhbarona.com/"]

    def parse(self, response):
        for href in response.css("a::attr(href)").getall():
            if href and "akhbarona.com" in href and href.endswith(".html"):
                yield scrapy.Request(response.urljoin(href), callback=self.parse_article)

    def parse_article(self, response):
        title = response.css("h1::text, .article-title::text").get()
        if not title:
            return
        date_raw = response.css("time::attr(datetime), .article-date::text").get(default="").strip()
        try:
            pub = dateparser.parse(date_raw).isoformat() if date_raw else ""
        except Exception:  # noqa: BLE001
            pub = ""
        category = response.css(".breadcrumbs a::text").getall()
        paragraphs = response.css("div.article-content p::text, .article p::text").getall()
        yield self.make_item(
            response,
            title=title.strip(),
            publication_date=pub,
            category=(category[-1] if category else "أخبار").strip(),
            content=self.join_text(paragraphs),
        )

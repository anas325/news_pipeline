"""Barlamane — Moroccan news (French)."""
import scrapy
from dateutil import parser as dateparser

from news_scraper.spiders.base import BaseArticleSpider


class BarlamaneSpider(BaseArticleSpider):
    name = "barlamane"
    source = "barlamane"
    language = "fr"
    country = "MA"
    allowed_domains = ["www.barlamane.com", "barlamane.com"]
    start_urls = ["https://www.barlamane.com/fr/"]

    def parse(self, response):
        for href in response.css("h2 a::attr(href), h3 a::attr(href)").getall():
            yield scrapy.Request(response.urljoin(href), callback=self.parse_article)

    def parse_article(self, response):
        title = response.css("h1::text, h1 *::text").get()
        if not title:
            return
        author = response.css(".author a::text, .by-author::text").get(default="").strip()
        date_raw = response.css("time::attr(datetime), .post-date::text").get(default="").strip()
        try:
            pub = dateparser.parse(date_raw).isoformat() if date_raw else ""
        except Exception:  # noqa: BLE001
            pub = ""
        category = response.css(".cat-links a::text, .breadcrumb a::text").get(default="actualité")
        paragraphs = response.css("article p::text, .entry-content p::text").getall()
        yield self.make_item(
            response,
            title=title.strip(),
            author=author,
            publication_date=pub,
            category=category.strip(),
            content=self.join_text(paragraphs),
        )

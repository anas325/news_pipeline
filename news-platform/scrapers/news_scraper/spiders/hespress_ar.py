"""Hespress (Arabic edition) — Moroccan news."""
import scrapy
from dateutil import parser as dateparser

from news_scraper.spiders.base import BaseArticleSpider


class HespressArSpider(BaseArticleSpider):
    name = "hespress_ar"
    source = "hespress_ar"
    language = "ar"
    country = "MA"
    allowed_domains = ["www.hespress.com", "hespress.com"]
    start_urls = ["https://www.hespress.com/"]

    def parse(self, response):
        for href in response.css("a.stretched-link::attr(href)").getall():
            yield scrapy.Request(response.urljoin(href), callback=self.parse_article)

    def parse_article(self, response):
        title = response.css("h1::text").get()
        if not title:
            return
        author = response.css(".author a::text, .post-author::text").get(default="").strip()
        date_raw = response.css("time::attr(datetime), .post-date::text").get(default="").strip()
        try:
            pub = dateparser.parse(date_raw).isoformat() if date_raw else ""
        except Exception:  # noqa: BLE001
            pub = ""
        category = response.css(".cat-links a::text").get(default="أخبار")
        paragraphs = response.css("div.article-content p::text, article p::text").getall()
        yield self.make_item(
            response,
            title=title.strip(),
            author=author,
            publication_date=pub,
            category=category.strip(),
            content=self.join_text(paragraphs),
        )

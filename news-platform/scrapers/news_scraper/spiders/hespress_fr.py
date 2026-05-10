"""Hespress (French edition) — Moroccan news."""
import scrapy
from dateutil import parser as dateparser

from news_scraper.spiders.base import BaseArticleSpider


class HespressFrSpider(BaseArticleSpider):
    name = "hespress_fr"
    source = "hespress_fr"
    language = "fr"
    country = "MA"
    allowed_domains = ["fr.hespress.com"]
    start_urls = ["https://fr.hespress.com/"]

    def parse(self, response):
        # article cards on the homepage
        for href in response.css("a.stretched-link::attr(href)").getall():
            if href and "/" in href:
                yield scrapy.Request(response.urljoin(href), callback=self.parse_article)
        # also follow category sections
        for href in response.css("nav a::attr(href)").getall():
            if href and "fr.hespress.com" in href:
                yield scrapy.Request(response.urljoin(href), callback=self.parse_category)

    def parse_category(self, response):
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
        category = response.css(".cat-links a::text, .breadcrumb a::text").get(default="actualité")
        paragraphs = response.css("div.article-content p::text, article p::text").getall()
        content = self.join_text(paragraphs)
        yield self.make_item(
            response,
            title=title.strip(),
            author=author,
            publication_date=pub,
            category=category.strip(),
            content=content,
        )

"""BBC News (English)."""
import scrapy
from dateutil import parser as dateparser

from news_scraper.spiders.base import BaseArticleSpider


class BBCSpider(BaseArticleSpider):
    name = "bbc"
    source = "bbc"
    language = "en"
    country = "GB"
    allowed_domains = ["www.bbc.com", "bbc.com"]
    start_urls = ["https://www.bbc.com/news"]

    def parse(self, response):
        for href in response.css("a[href*='/news/']::attr(href)").getall():
            if href and ("/articles/" in href or href.startswith("/news/")):
                yield scrapy.Request(response.urljoin(href), callback=self.parse_article)

    def parse_article(self, response):
        title = response.css("h1::text").get()
        if not title:
            return
        author = response.css('[data-component="byline-block"] span::text').get(default="").strip()
        date_raw = response.css("time::attr(datetime)").get(default="")
        try:
            pub = dateparser.parse(date_raw).isoformat() if date_raw else ""
        except Exception:  # noqa: BLE001
            pub = ""
        category_path = [p for p in response.url.split("/") if p]
        category = category_path[-2] if len(category_path) >= 2 else "news"
        paragraphs = response.css('article p::text, [data-component="text-block"] p::text').getall()
        yield self.make_item(
            response,
            title=title.strip(),
            author=author,
            publication_date=pub,
            category=category,
            content=self.join_text(paragraphs),
        )

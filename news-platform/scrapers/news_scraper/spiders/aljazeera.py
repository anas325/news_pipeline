"""Al Jazeera English."""
import scrapy
from dateutil import parser as dateparser

from news_scraper.spiders.base import BaseArticleSpider


class AlJazeeraSpider(BaseArticleSpider):
    name = "aljazeera"
    source = "aljazeera"
    language = "en"
    country = "QA"
    allowed_domains = ["www.aljazeera.com", "aljazeera.com"]
    start_urls = ["https://www.aljazeera.com/news/"]

    def parse(self, response):
        for href in response.css("a.u-clickable-card__link::attr(href), article a::attr(href)").getall():
            if href and "/news/" in href:
                yield scrapy.Request(response.urljoin(href), callback=self.parse_article)

    def parse_article(self, response):
        title = response.css("h1::text").get()
        if not title:
            return
        author = response.css(".article-author-name::text, .author-name::text").get(default="").strip()
        date_raw = response.css("time::attr(datetime), .article-dates time::attr(datetime)").get(default="")
        try:
            pub = dateparser.parse(date_raw).isoformat() if date_raw else ""
        except Exception:  # noqa: BLE001
            pub = ""
        category = response.css(".topics a::text").get(default="news")
        paragraphs = response.css(".wysiwyg p::text, article p::text").getall()
        yield self.make_item(
            response,
            title=title.strip(),
            author=author,
            publication_date=pub,
            category=category.strip(),
            content=self.join_text(paragraphs),
        )

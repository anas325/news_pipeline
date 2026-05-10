"""Common helpers for site spiders."""
from datetime import datetime, timezone

import scrapy

from news_scraper.items import ArticleItem


class BaseArticleSpider(scrapy.Spider):
    """Shared utilities for source spiders.

    Subclasses must define:
      - name, source, language, country, default_category
      - start_urls
      - parse(): yield Request to parse_article on each article URL
      - parse_article(): build ArticleItem
    """

    custom_settings = {}
    source = "unknown"
    language = "en"
    default_category = "general"

    def make_item(self, response, **fields):
        item = ArticleItem()
        item["source"] = self.source
        item["language"] = fields.get("language") or self.language
        item["url"] = fields.get("url") or response.url
        item["category"] = fields.get("category") or self.default_category
        item["title"] = fields.get("title")
        item["author"] = fields.get("author") or ""
        item["publication_date"] = fields.get("publication_date") or ""
        item["content"] = fields.get("content") or ""
        item["scraped_at"] = datetime.now(timezone.utc).isoformat()
        return item

    @staticmethod
    def join_text(parts):
        return "\n".join(p.strip() for p in parts if p and p.strip())

"""Scrapy item definitions for news articles."""
import scrapy


class ArticleItem(scrapy.Item):
    title = scrapy.Field()
    author = scrapy.Field()
    publication_date = scrapy.Field()  # ISO 8601 string
    category = scrapy.Field()
    content = scrapy.Field()
    source = scrapy.Field()
    url = scrapy.Field()
    language = scrapy.Field()
    scraped_at = scrapy.Field()

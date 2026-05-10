"""Scrapy settings — respectful crawling, Kafka + MinIO Bronze pipelines."""
import os

BOT_NAME = "news_scraper"
SPIDER_MODULES = ["news_scraper.spiders"]
NEWSPIDER_MODULE = "news_scraper.spiders"

ROBOTSTXT_OBEY = True
DOWNLOAD_DELAY = float(os.getenv("SCRAPER_DOWNLOAD_DELAY", "2"))
CONCURRENT_REQUESTS_PER_DOMAIN = 2
USER_AGENT = (
    "Mozilla/5.0 (compatible; NewsPlatformBot/1.0; "
    "+https://example.com/bot)"
)

# Random user-agent rotation
DOWNLOADER_MIDDLEWARES = {
    "scrapy.downloadermiddlewares.useragent.UserAgentMiddleware": None,
    "scrapy.downloadermiddlewares.retry.RetryMiddleware": 90,
}

ITEM_PIPELINES = {
    "news_scraper.pipelines.NormalizePipeline": 100,
    "news_scraper.pipelines.KafkaPipeline": 200,
    "news_scraper.pipelines.BronzeMinioPipeline": 300,
}

# Limit articles per run during dev
CLOSESPIDER_ITEMCOUNT = int(os.getenv("SCRAPER_MAX_ARTICLES", "50"))

# Logging
LOG_LEVEL = os.getenv("SCRAPY_LOG_LEVEL", "INFO")
TELNETCONSOLE_ENABLED = False
FEED_EXPORT_ENCODING = "utf-8"

REQUEST_FINGERPRINTER_IMPLEMENTATION = "2.7"
TWISTED_REACTOR = "twisted.internet.asyncioreactor.AsyncioSelectorReactor"

# Kafka / MinIO config
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "raw_articles")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BRONZE_BUCKET = os.getenv("MINIO_BRONZE_BUCKET", "bronze")

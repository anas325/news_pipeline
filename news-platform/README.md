# News Platform — End-to-end Big Data pipeline

A self-contained Big Data platform that **scrapes, processes and analyses
news articles** from Moroccan and international media. Built as a final-year
academic project at **EMSI Casablanca / IADATA**.

> Sources: Hespress (FR + AR), Akhbarona, Barlamane, BBC News, Al Jazeera English, Reuters

## Architecture (high level)

```
[Scrapy spiders] ──► Kafka topic raw_articles ─► [kafka-consumer] ─► MinIO Bronze
       │                                                                  │
       └────────────────────────► MinIO Bronze (batch path) ◄──────────────┘
                                          │
                              [Spark] bronze_to_silver
                                          ▼
                                   MinIO Silver (Parquet)
                                          │
                          [Great Expectations] validation
                                          ▼
                              [Spark] silver_to_gold
                                          │
                ┌─────────────────────────┴─────────────────────────┐
                ▼                                                   ▼
        MinIO Gold (Parquet)                              PostgreSQL warehouse
                                                                   │
                                                                   ▼
                                                                Metabase
```

Full diagram with mermaid: see [`docs/architecture.md`](docs/architecture.md).

## Tech stack

| Layer | Tool |
| --- | --- |
| Scraping | Python + Scrapy + BeautifulSoup |
| Streaming | Apache Kafka 3.7 (KRaft, no Zookeeper) |
| Data Lake | MinIO (S3-compatible), Bronze / Silver / Gold buckets |
| Processing | Apache Spark 3.5 (PySpark) |
| Orchestration | Apache Airflow 2.9 (LocalExecutor) |
| Quality | Great Expectations 0.18 |
| Warehouse | PostgreSQL 15 |
| Visualisation | Metabase |
| Packaging | Docker Compose (single file) |

## Prerequisites

- Docker Desktop ≥ 4.30 (with Compose v2)
- 16 GB RAM (project tuned for a single laptop)
- ~10 GB free disk for images + volumes

## Quick start

```bash
cp .env.example .env
docker compose --env-file .env up -d --build
# wait ~60s for healthchecks to settle
```

### UIs / Ports

| Service | URL | Credentials |
| --- | --- | --- |
| MinIO console | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| Kafka UI | http://localhost:8085 | – |
| Airflow | http://localhost:8081 | `admin` / `admin` |
| Spark master | http://localhost:8080 | – |
| Metabase | http://localhost:3000 | set on first launch |
| Postgres | `localhost:5432` (db `warehouse`) | `news` / `newspass` |

### Run a spider manually

```bash
docker exec scrapy-runner scrapy crawl hespress_fr
```

Available spiders: `hespress_fr`, `hespress_ar`, `akhbarona`, `barlamane`, `bbc`, `aljazeera`, `reuters`.

### Trigger DAGs

In Airflow UI un-pause and trigger:

1. `batch_scraping` (writes to Bronze + Kafka)
2. `bronze_to_silver`
3. `data_quality`
4. `silver_to_gold`

Or via CLI:

```bash
docker exec airflow-webserver airflow dags trigger bronze_to_silver
```

### View dashboards

Open Metabase → connect a Postgres source pointing at `postgres:5432 / warehouse`,
then import `metabase/dashboards/*.json`.

## Tracing a Gold record back to Bronze (lineage)

1. Pick any Gold row → note its `pipeline_run_id`.
2. `SELECT * FROM pipeline_runs WHERE run_id = '<id>'` → see stages, timings, record counts.
3. The `bronze_to_silver` run’s `details` field references the Bronze input window;
   the Bronze keys follow `source=…/year=YYYY/month=MM/day=DD/<uuid>.json`.
4. Browse the Bronze bucket in MinIO console with that prefix to see the original raw JSON.

See [`docs/data-governance.md`](docs/data-governance.md) for the full data dictionary.

## Project layout

```
news-platform/
├── docker-compose.yml
├── .env.example
├── docs/                # architecture, governance, academic report
├── scrapers/            # Scrapy project (one spider per site)
├── streaming/           # Kafka -> Bronze consumer
├── spark/jobs/          # PySpark transforms
├── airflow/dags/        # 4 DAGs
├── warehouse/           # Postgres init.sql + schema docs
├── quality/             # Great Expectations suite + validator
└── metabase/dashboards/ # JSON exports
```

## Troubleshooting

- **Airflow init fails** → `docker compose logs airflow-init`. Re-run `docker compose up airflow-init`.
- **Spark s3a errors** → confirm MinIO is healthy; rebuild `spark` image so it has the Hadoop AWS jars (`docker compose build spark-master`).
- **Spider returns 0 items** → site markup may have changed; re-check selectors in `scrapers/news_scraper/spiders/<spider>.py`.
- **Kafka not ready** → first start can take ~30 s for the controller; consumer auto-retries.
- **Postgres “database airflow does not exist”** → wipe the volume: `docker compose down -v && docker compose up -d`.

## License

Educational use — EMSI Casablanca, IADATA, 2026.

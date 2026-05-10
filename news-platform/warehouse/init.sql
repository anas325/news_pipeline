-- ============================================================
-- News Platform — Postgres init
-- Creates two databases:
--   - warehouse  (Gold analytical tables, populated by Spark)
--   - airflow    (Airflow metadata DB)
-- And the Gold tables + lineage table inside warehouse.
-- ============================================================

CREATE DATABASE airflow;

\c warehouse;

CREATE TABLE IF NOT EXISTS articles_by_day (
    date        DATE,
    source      VARCHAR(64),
    count       BIGINT,
    pipeline_run_id VARCHAR(64)
);

CREATE TABLE IF NOT EXISTS articles_by_category (
    category    VARCHAR(255),
    source      VARCHAR(64),
    count       BIGINT,
    pipeline_run_id VARCHAR(64)
);

CREATE TABLE IF NOT EXISTS articles_by_language (
    language    VARCHAR(8),
    count       BIGINT,
    pipeline_run_id VARCHAR(64)
);

CREATE TABLE IF NOT EXISTS articles_by_country (
    country     VARCHAR(8),
    count       BIGINT,
    pipeline_run_id VARCHAR(64)
);

CREATE TABLE IF NOT EXISTS top_keywords_daily (
    date        DATE,
    keyword     VARCHAR(255),
    frequency   BIGINT,
    pipeline_run_id VARCHAR(64)
);

-- ---- Lineage / audit ----
CREATE TABLE IF NOT EXISTS pipeline_runs (
    id              BIGSERIAL PRIMARY KEY,
    run_id          VARCHAR(64) NOT NULL,
    stage           VARCHAR(64) NOT NULL,    -- bronze_to_silver / silver_to_gold / data_quality
    status          VARCHAR(32) NOT NULL,    -- success / failed / empty
    records_in      BIGINT DEFAULT 0,
    records_out     BIGINT DEFAULT 0,
    details         TEXT,
    ts              TIMESTAMP DEFAULT now()
);

CREATE INDEX IF NOT EXISTS pipeline_runs_run_id_idx ON pipeline_runs (run_id);
CREATE INDEX IF NOT EXISTS pipeline_runs_stage_idx  ON pipeline_runs (stage);

-- Convenience view that links Gold rows back to their producing run
CREATE OR REPLACE VIEW v_lineage AS
SELECT 'articles_by_day'      AS gold_table, pipeline_run_id FROM articles_by_day
UNION ALL SELECT 'articles_by_category',     pipeline_run_id FROM articles_by_category
UNION ALL SELECT 'articles_by_language',     pipeline_run_id FROM articles_by_language
UNION ALL SELECT 'articles_by_country',      pipeline_run_id FROM articles_by_country
UNION ALL SELECT 'top_keywords_daily',       pipeline_run_id FROM top_keywords_daily;

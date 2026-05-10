# Warehouse schema (Postgres `warehouse` DB)

All Gold tables are **overwritten** on each run by the `silver_to_gold` Spark job.
Each row carries a `pipeline_run_id` that links it back to a row in
`pipeline_runs` for full lineage.

## Analytical tables

| Table | Grain | Columns |
| --- | --- | --- |
| `articles_by_day` | (date, source) | date, source, count, pipeline_run_id |
| `articles_by_category` | (category, source) | category, source, count, pipeline_run_id |
| `articles_by_language` | (language) | language, count, pipeline_run_id |
| `articles_by_country` | (country) | country, count, pipeline_run_id |
| `top_keywords_daily` | (date, keyword) | date, keyword, frequency, pipeline_run_id |

## Lineage

`pipeline_runs(id, run_id, stage, status, records_in, records_out, details, ts)`
— every Spark/GE run writes one row.

The view `v_lineage` joins all Gold tables on `pipeline_run_id`, so any Gold
record can be traced back to:

1. its `pipeline_run_id`
2. → the producing `silver_to_gold` run (and its `bronze_to_silver` predecessor
   via shared run id semantics in Airflow)
3. → the corresponding Bronze partition `source=…/year=…/month=…/day=…/`

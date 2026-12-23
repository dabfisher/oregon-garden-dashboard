# Phase 4 plan: BigQuery + dbt

> **DRAFT: not approved. Nothing here gets built until Danny approves a written plan (about March 2027).**

## Goal
The same garden dashboard, rebuilt as a warehouse pipeline that tells the full analytics engineering story: ingest, warehouse, modeled layers, tests, dashboard, then scheduling.

## Target flow
```
APIs → ingest scripts → raw tables → dbt: staging → intermediate → marts → app.py → Dashboard
```
The ingest scripts load raw tables in BigQuery instead of writing CSVs in the repo. dbt then builds three layers:

| Layer | What it holds | Tables today that map to it |
|---|---|---|
| Staging | Cleaned raw data: names, types, one row per city and date | `raw_weather`, `temp_soil_historical`, `sun_times`, `plants` |
| Intermediate | Daily averages and freeze dates | `avg_temp_daily`, `avg_freeze_dates` |
| Marts | What the app reads | `six_weeks_weather`, `irrigation_tracker`, `daily_data`, `planting_windows` |

The app reads only the marts. Today it also reads `plants` and `avg_freeze_dates` directly, so the marts need to cover those.

## Engines
- **Production:** BigQuery, on the free sandbox or free tier.
- **Laptop and CI:** DuckDB stays, so tests need no cloud account or network.
- The same dbt models run on both, using `dbt-duckdb` and `dbt-bigquery`. Date functions differ between the two, so those need care.

## Data model (Kimball-style)
- **Dimensions:** city, plant, date.
- **Facts:** daily weather (one row per city and date) and planting windows (one row per city and plant).
- The per-plant planting logic from Phase 3 moves from `model.py` into dbt here.

## Tests and docs
- dbt tests: unique, not null, accepted values, relationships.
- Source freshness on the forecast, so stale weather is caught.
- The generated lineage graph.
- Keep the pytest checks that still apply, such as the ingest tests.

## Scale
Expand from 6 cities to about 40 PNW cities, using `data/cities.csv`. That is about 50 MB of history, too big to commit as CSVs, which is one reason for the warehouse. The Oregon-only bounds in `tests/test_cities.py` will need widening.

## After Phase 4
Orchestration (Airflow or Dagster) replaces the scheduler inside `app.py`.

## Constraints
- No paid services or new cloud projects without asking Danny.
- The free tier must cover it: 10 GiB of storage and 1 TiB of queries a month (checked 2026-12-23; check again before building).
- Secrets never go in the repo.

## Open questions
1. **Sandbox or free tier with billing?** Sandbox tables expire after 60 days, and it doesn't allow DML (`INSERT`, `UPDATE`, `MERGE`), which rules out dbt's usual incremental models. The free tier keeps tables permanently but needs a billing account.
2. **How does the Render app sign in to BigQuery?**
3. **Does the app read BigQuery live, or a DuckDB export?** Live is simpler to explain. An export is faster, uses no query quota per visit, and keeps the site up if BigQuery is unavailable.

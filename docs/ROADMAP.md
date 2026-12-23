# Roadmap

## Phase 1: Trustworthy and runnable (done)
- [x] Runs from a fresh clone using only the README
- [x] Data sources credited
- [x] Data tests + CI

## Phase 2: Easier to maintain (done)
- [x] Split `dashboard/app.py` into smaller files: 1,510 lines down to 71, output unchanged
- [x] Reliable ingest: all three scripts reject a pull with a missing city and keep the old CSV
- [x] One city list: `data/cities.csv`, read by all three ingest scripts
- [x] Scheduled model rebuild, so a new year needs no manual step
- [x] Dependency upgrades: Python 3.15, DuckDB 2, pandas 3.1, Dash 4.5, Plotly 7, APScheduler 3.11, requests 2.34 and gunicorn 27

## Phase 3: Correct and clear (next)
From the 2026-12-23 review of the live site:
- [x] Per-plant planting windows instead of group averages; a window ends at the last good planting date, not at maturity; fall crops for cool-season plants. Rules and OSU spot check: [PLANTING_RULES.md](PLANTING_RULES.md).
- [ ] An honest "What to plant this week": account for season, frost dates, and indoor start vs sowing outside ("start indoors", "sow outside", "not yet").
- [ ] Show the watering signal: color rain bars by irrigation status (`update_temp_precip` already works out `bar_colors` but never uses it) and keep the OK/Needed labels visible.
- [ ] Lead with the answer: this week's actions for the selected city at the top, with suggestions before any plants are picked.
- [ ] Plant picker: a search box and readable columns. Dash will drop its built-in table in a future major version and recommends AG Grid, so switch here.
- [ ] Works on a phone.
- [ ] Chart cleanup: simplify Seasonal Conditions, fix clipped labels and legends over data, readable legend titles.
- [ ] Daylight saving sun times for 2027 (**due by Mar 8, 2027**): sunrise and sunset will be an hour off on Mar 8-13 and Nov 1-6, because 2026 times are reused.
- [ ] Freeze card: recent 10-year average and a safer date (late frost), plus the first fall freeze.
- [ ] Polish: larger small labels. (The hardcoded header year is fixed.)

## Phase 4: BigQuery + dbt (PLAN ONLY, about March 2027)
Nothing gets built in this phase until Danny approves a written plan. Draft: [PHASE4_PLAN.md](PHASE4_PLAN.md).

Decided 2026-12-23:
- **Warehouse:** BigQuery, on the free sandbox or free tier.
- **Local and CI engine:** DuckDB stays. The same dbt models run on both (`dbt-duckdb`, `dbt-bigquery`).
- **More cities:** expanding to about 40 PNW cities happens here, because about 50 MB of history is too big to commit as CSVs.

Orchestration (Airflow or Dagster) comes after Phase 4.

## Parking lot
Ideas and known issues that aren't scheduled.
- **Planting data gaps:** add minimum soil temperature, frost hardiness and repeat interval to `plants.csv`, so the rules guess less. See `PLANTING_RULES.md`.
- **Slow Open-Meteo delays startup:** the app fetches the forecast before it serves pages. In the gunicorn test, API timeouts and retries stretched some starts to about 50 seconds.
- **Short pulls:** the ingest scripts catch a missing city, but not a city that returns only some of its days.
- **AI recipe tool:** pick plants, Claude suggests recipes; needs the paid Claude API, so price it first.
- **Feb 29 is missing in leap years:** building for 2028 gives 365 days per city, because the stored 2026 sun times have no Feb 29.
- **Monetization:** needs a paid Open-Meteo plan; the free API is for non-commercial use.
- **Today's high/low rounding mismatch:** the top bar drops decimals and the forecast chart rounds, so they can differ by one degree.

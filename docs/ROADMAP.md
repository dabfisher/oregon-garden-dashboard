# Roadmap

## Phase 1: Trustworthy and runnable (done)
- [x] Runs from a fresh clone using only the README
- [x] Data sources credited
- [x] Data tests + CI

## Phase 2: Easier to maintain (next)
- [ ] Split `dashboard/app.py` into smaller files
- [x] Reliable ingest: all three scripts reject a pull with a missing city and keep the old CSV
- [x] One city list: `data/cities.csv`, read by all three ingest scripts
- [x] Scheduled model rebuild, so a new year needs no manual step
- [ ] Python and dependency upgrades

## Phase 3: BigQuery + dbt (PLAN ONLY, about March 2027)
Nothing gets built in this phase until Danny approves a written plan.

Decided 2026-12-23:
- **Warehouse:** BigQuery, on the free sandbox or free tier.
- **Local and CI engine:** DuckDB stays. The same dbt models run on both (`dbt-duckdb`, `dbt-bigquery`).
- **More cities:** expanding to about 40 PNW cities happens here, because about 50 MB of history is too big to commit as CSVs.

## Parking lot
Ideas and known issues that aren't scheduled.
- **Short pulls:** the ingest scripts catch a missing city, but not a city that returns only some of its days.
- **AI recipe tool:** pick plants, Claude suggests recipes; needs the paid Claude API, so price it first.
- **Daylight saving sun times for 2027:** sunrise and sunset will be an hour off on Mar 8-13 and Nov 1-6, because 2026 times are reused.
- **Feb 29 is missing in leap years:** building for 2028 gives 365 days per city, because the stored 2026 sun times have no Feb 29.
- **Monetization:** needs a paid Open-Meteo plan; the free API is for non-commercial use.
- **Today's high/low rounding mismatch:** the top bar drops decimals and the forecast chart rounds, so they can differ by one degree.

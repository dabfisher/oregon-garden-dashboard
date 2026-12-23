# Audit: 2026-12-23

Tested on Windows 11, Python 3.15.3, DuckDB 2.0.1, pandas 3.1.2. Experiments ran in scratch copies; tracked data is unchanged.

## Data flow
```
Open-Meteo forecast  -> ingest_forecast.py   -> weather_raw.csv          (222 rows)   -+
Open-Meteo archive   -> ingest_historical.py -> temp_soil_historical.csv (188,826)     +-> model.py -> weather.db -> app.py
sunrisesunset.io     -> ingest_sun.py        -> sun_times.csv            (2,190)       |
hand-maintained      ------------------------>  plants.csv               (284)        -+
```
`ingest_forecast.py` also rebuilds three tables in `weather.db` itself, using SQL copied from `model.py`.

## Getting it running
- **Broke:** the only Python on the laptop is 3.15, and `duckdb==1.4.4` and `pandas==3.0.1` have no wheels for it.
- **Fix:** bumped those two pins to `2.0.1` and `3.1.2`. No Python or SQL changed. Results were not compared with DuckDB 1.4.4, which can't be installed on 3.15.
- **Run from the repo root:** `python -m venv .venv`, `.venv\Scripts\python -m pip install -r requirements.txt`, then run `scripts/model.py` and `dashboard/app.py` with the same Python.

## What works
- `model.py` builds every table: `daily_data` 2,190 rows, `planting_gantt` 42 (6 cities x 7 plant groups).
- The app starts, and all 13 callbacks return HTTP 200 (called for Portland with Tomato selected; not checked by eye in a browser).
- History has no gaps in minimum air temperature or shallow soil temperature, 1940-01-01 to 2026-02-28.

## Checks requested
| Check | Result |
|---|---|
| README runs `scripts/ingest.py` | Confirmed: no such file. The script is `ingest_forecast.py`; the architecture diagram has the same error. |
| `requirements.txt` is UTF-16 | Confirmed, but pip reads it. Git treats it as binary, so diffs are hidden. Encoding left as is. |
| Fresh clone must build `weather.db` | Confirmed. `model.py` builds it. Running only `ingest_forecast.py` creates a partial database, and 7 of 13 callbacks return 500. |
| No tests | Confirmed. No CI either. |
| 6am job hits a swallowed NameError | Confirmed: prints `Ingest failed safely: name 'run_forecast_ingest' is not defined`. With the import restored in a scratch copy, the job completed. |
| Live forecast pull | Works: 6 of 6 cities, 222 rows, 2026-11-23 to 2026-12-29, no blanks. With the committed March CSV, the temperature and forecast charts are empty and today's high/low show a dash. |
| 2027 date | Confirmed with `current_date` replaced by 2027-01-15: `daily_data` 0 rows, `planting_gantt` 0 rows, city dropdown empty. `model.py` still exits 0 and prints "complete". |

## What's fragile
- **Year rollover (fixed after this audit):** any `model.py` run from 2027-01-01 emptied the planting model. See `docs/STATUS.md`.
- **Silent failure (fixed for the forecast refresh after this audit):** errors were printed or logged, then ignored. Nothing checks row counts.
- **Partial pulls (fixed for the forecast after this audit):** if one city's request failed, the CSV was still overwritten without that city. `ingest_historical.py` and `ingest_sun.py` still do this.
- **Duplicated SQL:** the irrigation logic lives in two files and can drift.
- **Working directory:** `app.py` opens `data/weather.db` relative to where it is launched; from `dashboard/` it fails.
- **Freeze averages:** the join keeps only years with both a spring and a fall freeze. Astoria uses 43 of 87 years, other cities 84-86.

## Top 5 fixes, by value to a hiring manager
1. **Fix the year rollover (done).** Real, dated bug with a good interview story: found by simulating a future date.
2. **Add data tests and CI.** Row counts, six cities, no nulls, unique city + date. Makes a silent failure loud.
3. **Repair the daily refresh (done).** Restore the import, let failures surface, reject partial pulls. Makes "live" true.
4. **Correct the README and requirements encoding (done in session 2).** The first thing a reviewer tries currently fails.
5. **Keep each SQL model in one place.** Remove the duplicate; this also prepares for dbt if wanted later.

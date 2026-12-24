# Oregon Gardening Dashboard

A live weather analytics pipeline that helps Oregon gardeners know when to plant and when to irrigate.

## What it does
- Pulls daily weather data for 8 cities (7 in Oregon, plus Kuna, Idaho) from the Open-Meteo API
- Works out planting windows for each plant from frost dates, soil temperature and days to maturity ([rules](docs/PLANTING_RULES.md))
- Tracks weekly rainfall vs irrigation needs
- Says what to plant this week in plain sentences, with the next six weeks and the whole year below. A [How this works](https://oregon-garden-dashboard.onrender.com/about) page explains the rules

## Tech Stack
- **Python**: data ingestion and pipeline orchestration
- **DuckDB**: local analytical database
- **SQL**: data modeling and transformation
- **Plotly Dash**: interactive dashboard

## Pipeline Architecture
```
Open-Meteo forecast API  → ingest_forecast.py   → weather_raw.csv          ─┐
Open-Meteo archive API   → ingest_historical.py → temp_soil_historical.csv  ├→ model.py → weather.db → app.py → Dashboard
sunrisesunset.io API     → ingest_sun.py        → sun_times.csv             │
Maintained by hand       ─────────────────────→   plants.csv               ─┘
```
`weather.db` is not in the repo. It is built on your machine from the CSVs in `data/`.

## How to run (Windows, Python 3.15)
You need [Git](https://git-scm.com/download/win) and [Python 3.15](https://www.python.org/downloads/). Run these in PowerShell.

1. Clone the repo:
   ```powershell
   git clone https://github.com/dabfisher/oregon-garden-dashboard.git
   cd oregon-garden-dashboard
   ```
2. Create and activate a virtual environment:
   ```powershell
   py -3.15 -m venv .venv
   Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned -Force
   .venv\Scripts\Activate.ps1
   ```
   The middle line lets the activation script run in this window only.
3. Install dependencies:
   ```powershell
   pip install -r requirements.txt
   ```
4. Pull the latest forecast:
   ```powershell
   python scripts/ingest_forecast.py
   ```
5. Build the database:
   ```powershell
   python scripts/model.py
   ```
6. Start the dashboard, then open http://127.0.0.1:8050:
   ```powershell
   python dashboard/app.py
   ```
   Press Ctrl+C to stop it. The app also rebuilds the database each time it starts and once a day, so planting dates move to the new year on their own.

Run every command from the repo folder. The historical, sun and plant data are already included, so you don't need to run the other ingest scripts.

**Tests:** `pip install -r requirements-dev.txt` and `python -m playwright install firefox webkit` (first time only), then `python scripts/model.py`, then `pytest`. GitHub Actions runs the same steps on every push and pull request.

## Data sources
| Data | Source | Terms |
|---|---|---|
| Forecast and historical weather, soil temperature | [Open-Meteo.com](https://open-meteo.com) | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The free API is for non-commercial use. |
| Sunrise, sunset and twilight times | [SunriseSunset.io](https://sunrisesunset.io) | Free to use with a required link back. No formal license is named. |

City coordinates are in `data/cities.csv`. Helvetia's and Kuna's are the U.S. Geological Survey's, from its Geographic Names Information System: [Helvetia, feature 1121748](https://edits.nationalmap.gov/apps/gaz-domestic/public/summary/1121748) and [Kuna, feature 396755](https://edits.nationalmap.gov/apps/gaz-domestic/public/summary/396755). The source of the first six wasn't recorded.

Weather data by Open-Meteo.com. Powered by SunriseSunset.io. This project changes the source data: it calculates averages, weekly totals and planting windows from it.

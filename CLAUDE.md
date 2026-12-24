# Oregon Gardening Dashboard

Weather and planting dashboard for 7 Oregon cities and Kuna, Idaho. Danny's main portfolio project for analytics engineering roles, so every decision must be explainable in an interview.

At the start of a session, read `docs/STATUS.md` (where things stand) and `docs/ROADMAP.md` (what comes next).

## Rules
- Work on a branch, never on `main`.
- Ask before any push, merge, delete or history change.
- Show Danny any code change before making it.
- No features unless Danny asks. New ideas go to the Parking lot in `docs/ROADMAP.md`.
- Render: the live service is oregon-garden-dashboard (Starter plan, auto-deploys from main). You may make changes that don't raise the bill: deploys, settings, env vars, build and start commands. Ask Danny first before creating any service, database, disk or cron job, changing a plan or instance count, resuming a suspended service, or deleting anything.
- If something fails twice, stop and write it up.
- Future direction is in docs/PHASE4_PLAN.md. Don't build toward it unless Danny asks, but avoid choices that would block it: keep transformation SQL in model.py (it will move to dbt), and keep ingest separate from the app.

## Run (PowerShell, from the repo folder)
First time only:
```powershell
py -3.15 -m venv .venv
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned -Force
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```
With the venv active:
```powershell
python scripts/ingest_forecast.py   # live forecast; overwrites tracked data/weather_raw.csv
python scripts/model.py             # builds data/weather.db from the CSVs
python dashboard/app.py             # http://127.0.0.1:8050
```
**Tests:** `pip install -r requirements-dev.txt` and `python -m playwright install firefox webkit` (once), then `python scripts/model.py`, then `pytest`. GitHub Actions runs the same steps on every push and pull request.

## Folder map
- `scripts/ingest_forecast.py`: Open-Meteo, 34 past days (five full weeks of rain, even on a Sunday) + 10 forecast days. Also rebuilds the weather and irrigation tables.
- `scripts/ingest_historical.py`: Open-Meteo archive since 1940. Slow; rarely needed.
- `scripts/ingest_sun.py`: SunriseSunset.io, current year. Slow; rarely needed.
- `scripts/model.py`: all DuckDB models.
- `scripts/check_spacing.py`: checks `data/plant_spacing.csv` and prints a summary.
- `dashboard/theme.py`: colors, fonts and shared chart style. `assets/almanac.css`: all the styles. `page.py`: the HTML shell, and the script that sets light or dark before anything is drawn. `layout.py`: what's on each tab. `about.py`: the "How this works" page at `/about`. `helpers.py`: database connection and time formatting.
- `dashboard/saved_plan.py`: checks the saved city, plants and bed, and reads and writes shared links. Raise its `VERSION` when what's saved changes meaning. No Dash code. The browser keeps the plan in local storage under `garden-plan`.
- `content/guides/`: the guides, in Markdown, and `planned.txt`. `dashboard/guides.py` reads them. No Dash code.
- `dashboard/units.py`: writes every temperature, in °F or °C. No Dash code.
- `dashboard/planner.py`: lays plants out in a bed of 1-foot squares, from the counts in `plant_spacing`, around any blocks someone moved. No Dash code. `assets/beds.js` changes the beds in the browser (sizes, counts, adding, removing), and `assets/move.js` handles taps and keys on them. They only ask; `planner.py` decides where things go. Each bed has an `id` that lasts while the page is open and isn't saved.
- `dashboard/planting_status.py`: works out each plant's status for a given day. `dashboard/almanac.py`: turns statuses and dates into the page's sentences and lists. No Dash code in either.
- `dashboard/callbacks/`: one file per part of the page: `open_page.py` (builds the open tab, and saves), `briefing.py`, `six_weeks.py`, `year.py`, `plants.py`, `weather.py`, `sun_soil.py`, `planner.py`, `theme.py` (recolors the charts). `app.py` must import each one, or its callbacks don't run.
- `dashboard/app.py`: creates the app. Also runs a model rebuild at startup and 5:55am Pacific, and the 6am forecast refresh. On a server it also refreshes the forecast at startup.
- `tests/test_data.py`: checks on the built `weather.db`, repeated on 2027 and 2028 (leap year) builds.
- `tests/test_spacing.py`: checks on `data/plant_spacing.csv`, and that bad rows are caught.
- `tests/test_cities.py`: checks on `data/cities.csv`.
- `tests/test_app.py`: the page loads and every callback works for every city, on desktop and phone, and the design rules below hold. No network.
- `tests/test_phone.py`: opens each tab 375px wide in Chromium (the installed Chrome or Edge), Firefox and WebKit (Safari's engine); nothing may scroll sideways or be under 12px. Also checks that a plan is saved, comes back, and reaches a second open tab, that the bed stays in view on a desktop, and that plants can be moved by tap and by keyboard. It isn't a real phone.
- `tests/test_guides.py`: every guide renders, is in the index, and has sources and a date; 20 guides at most.
- `tests/test_planner.py`: the bed layout for made-up plants and beds.
- `tests/test_planting_status.py`: the "what to plant" status for made-up plants and dates.
- `tests/test_ingest.py`: partial pulls are rejected. Uses fake API replies, no network.
- `data/plant_spacing.csv`: plants per square foot, with sources (`docs/SPACING.md`). It replaces `square_feet_needed` in `plants.csv`, which is deprecated.
- `data/plant_water.csv`: low, medium or high water need for each plant, with sources (`docs/WATER.md`). `scripts/check_spacing.py` checks it too.
- `data/cities.csv`: the one city list (name, state, time zone, latitude, longitude), read by all three ingest scripts. To add a city, pull only its history: in a scratch copy, cut the list to the new city, run `ingest_historical.py` and `ingest_sun.py`, and append the rows. A full history pull for every city would pass Open-Meteo's daily limit. End the history on the same day as the other cities.
- `data/`: tracked CSVs, plus `weather.db`, which is built locally and gitignored.
- `docs/`: `AUDIT.md`, `STATUS.md`, `ROADMAP.md`, `PHASE4_PLAN.md`, `SPACING.md`, `WATER.md`, and `PLANTING_RULES.md` (planting date rules and sources; change it together with `model.py`).

## Design: the almanac
The page should read like a good garden almanac: calm, exact, and the answer first. Keep this look.
- **Colors** are written only in `theme.py`, as a light and a dark set. They become CSS variables: use `var(--ink)` in CSS and `COLORS["ink"]` in Python, never a hex code. A new color needs a value in both sets and a contrast check in `tests/test_app.py`. Plotly can't read variables, so `callbacks/theme.py` fills them in; a new chart must go through it.
- **Light set** (dark is beside it): ground `#FBFAF7`, ink `#1B1D1A`, muted `#5E625A`, rules `#D8D5CC` and `#E6E3DA`. Color only where it means something: frost and freezing nights `#2F5D8A`; soil, heat and dry weeks `#A86B1E`; plant outside `#3F6B3A` (blocks in the planner use a light tint of it).
- **Accent colors are never on words.** Frost blue, plant green and soil ochre are for charts, shading, bars, dots and lines, in both themes. Colored words look like links. Text is ink or muted, a frost phrase is in italics, and only links and text buttons are underlined.
- **Controls are ink:** links, focus rings, checkboxes and anything selected (bold, not colored). Never frost blue or plant green.
- **Type:** Newsreader for headings, body and big numbers; Instrument Sans for labels, captions and the masthead. No other fonts. 12px minimum, contrast at least 4.5 to 1.
- **Structure** comes from type, space and thin rules. No cards, boxes around sections, shadows, gradients or emoji. The hatching on paths and squares kept empty is the one exception in the CSS: hard lines, in muted ink.
- **Charts:** no gridlines or legends; label the line itself. If plain HTML can show it (bars, rulers, numbers), don't use a chart.
- **Layout:** 720px reading column in a 1120px page, with a margin column for "why" notes. One column below 768px, with no sideways scroll.
- **Temperatures** go through `units.py`, which converts only for display: the data and the rules stay in °F. In a guide, write `{temp:50F}`. Rain is in inches and beds in feet.
- **Words:** plain sentences. Say so when there's nothing to do or no data; never leave a blank.

## Guides
- One Markdown file in `content/guides/` is one guide, and the index builds itself. `dashboard/guides.py` explains the format. Titles still to be written are in `planned.txt`.
- **20 guides at most, finished and planned together.** A new guide replaces a planned one; the list doesn't grow.
- 600 to 900 words, the short answer first. OSU Extension first, then other universities. Read every page you cite, list it under Sources, and set the `checked` date. No number or claim without a source; if sources disagree, say so.

## Conventions
- Small commits with `feat:`, `fix:`, `docs:` or `chore:` prefixes.
- Try risky runs in a scratch copy outside the repo, so tracked data isn't overwritten.
- Anything someone types into must not be answered by a server callback that uses `ALL`: a late reply can replace a newer one. See `callbacks/planner.py`.
- Failures must be visible: raise errors, don't swallow them.
- The irrigation SQL exists in both `model.py` and `ingest_forecast.py`; change both together.
- Keep the data credits in the page footer and README. Both providers require them.
- Explain non-obvious choices in 1-2 sentences.
- End each session by updating `docs/STATUS.md` (under 25 lines): date, branch + last commit, done, tested, decision needed with options and a pick, risks, next 20-minute task.

## Tooling
- Live site: https://oregon-garden-dashboard.onrender.com. `render.yaml` documents its settings; update it when they change.
- Windows, Python 3.15 in `.venv`; `.python-version` tells Render to use 3.15 too. Versions are pinned in `requirements.txt`.
- GitHub CLI (`gh`) is logged in as `dabfisher` and handles Git sign-in. If `gh` isn't found, open a new terminal or use `C:\Program Files\GitHub CLI\gh.exe`.

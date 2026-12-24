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

## Phase 3: Correct and clear (done, live since 2026-12-23)
From the 2026-12-23 review of the live site. What changed and how to check it: [PHASE3_REVIEW.md](PHASE3_REVIEW.md).
- [x] Per-plant planting windows instead of group averages; a window ends at the last good planting date, not at maturity; fall crops for cool-season plants. Rules and OSU spot check: [PLANTING_RULES.md](PLANTING_RULES.md).
- [x] An honest "What to plant this week": account for season, frost dates, and indoor start vs sowing outside ("start indoors", "sow outside", "not yet").
- [x] Show the watering signal: color rain bars by irrigation status (`update_temp_precip` already works out `bar_colors` but never uses it) and keep the OK/Needed labels visible.
- [x] Lead with the answer: this week's actions for the selected city at the top, with suggestions before any plants are picked.
- [x] Plant picker: a search box and readable columns. Dash will drop its built-in table in a future major version and recommends AG Grid, so switch here.
- [x] Works on a phone.
- [x] Chart cleanup: simplify Seasonal Conditions, fix clipped labels and legends over data, readable legend titles.
- [x] Daylight saving sun times for 2027 (**due by Mar 8, 2027**): sunrise and sunset will be an hour off on Mar 8-13 and Nov 1-6, because 2026 times are reused. Also fixed: February 29 was missing in leap years.
- [x] Freeze card: recent 10-year average and a safer date (late frost), plus the first fall freeze.
- [x] Polish: larger small labels. (The hardcoded header year is fixed.)

## Redesign: the almanac (done)
Same data and planting logic, new layout and style. What changed and how to check it: [REDESIGN_REVIEW.md](REDESIGN_REVIEW.md). The design rules are in `CLAUDE.md`.

## Planner and saving (done)
Tabs, a plan saved in the browser, shared links, and a bed planner. What changed and how to check it: [PLANNER_REVIEW.md](PLANNER_REVIEW.md).
- [x] Spacing from named sources: [SPACING.md](SPACING.md).
- [x] "Grow up": climbers on a trellis along the north edge, or free-standing on stakes and cages. Saved and shared with the bed.
- [x] Dark mode: Auto, Light or Dark, in the masthead.
- [x] Polish: clearer messages, corn in blocks, blue only for frost, versioned plans, and browser tests in Firefox and WebKit.

## Phase 4: BigQuery + dbt (PLAN ONLY, about March 2027)
Nothing gets built in this phase until Danny approves a written plan. Draft: [PHASE4_PLAN.md](PHASE4_PLAN.md).

Decided 2026-12-23:
- **Warehouse:** BigQuery, on the free sandbox or free tier.
- **Local and CI engine:** DuckDB stays. The same dbt models run on both (`dbt-duckdb`, `dbt-bigquery`).
- **More cities:** there are 8 now (7 in Oregon, plus Kuna, Idaho). Expanding to about 40 PNW cities happens here, because about 50 MB of history is too big to commit as CSVs.
- **Soil data:** USDA NRCS SSURGO through Soil Data Access (free, SQL over HTTP). Load map units, components and horizons; show the dominant soils for each city (texture, drainage, pH) and a lookup by address. Strong fit for the dbt models.

Orchestration (Airflow or Dagster) comes after Phase 4.

## Phase 5: Accounts, custom domain and user testing (not scheduled)
- **Accounts:** real ones, so plans follow people across devices.
- **Custom domain:** about $10.50 a year for a .com. The onrender.com address can't be renamed, and it keeps working.
- **User testing:** one round, with real gardeners.

## Phase 6: premium ideas that need paid AI (not scheduled)
These need Phase 5's accounts first.
- **Garden imaginator:** take a photo of your space and see AI images of what it could look like, using your bed plan. Rough cost: about $0.03-0.04 per image at Dec 2026 list prices, more to edit a photo; 4 options per use is about $0.15-0.25. Needs accounts and a paid Open-Meteo plan before anything is charged.
- **AI recipe tool:** pick plants, Claude suggests recipes; needs the paid Claude API, so price it first.

## Parking lot
Ideas and known issues that aren't scheduled.
- **More cities (Boise, Logan, Lehi):** add with Phase 4's expansion.
- **Spring lettuce in Kuna:** the rules give five of six lettuces and 13 other crops only a fall window there, but University of Idaho Extension plants lettuce in spring. See the Kuna spot check in `PLANTING_RULES.md`.
- **Full metric option (mm, cm, m²):** only temperatures switch today. Rain stays in inches and beds in feet.
- **Get your own plan back:** opening a shared link replaces the saved plan. Keep the old one and offer "Go back to my own plan".
- **Planting data gaps:** add minimum soil temperature and frost hardiness to `plants.csv`, so the rules guess less. See `PLANTING_RULES.md`.
- **Slow Open-Meteo delays startup:** the app fetches the forecast before it serves pages. In the gunicorn test, API timeouts and retries stretched some starts to about 50 seconds.
- **Short pulls:** the ingest scripts catch a missing city, but not a city that returns only some of its days.
- **Monetization:** needs a paid Open-Meteo plan; the free API is for non-commercial use.

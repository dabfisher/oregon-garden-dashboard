# Status

**Date:** 2026-12-23 (sessions 1 and 2)
**Branch + last commit:** `main`, merged from `docs/session-1-audit` @ `19afbf6` (plus the commit updating this file).
**Done:** Python 3.15 / DuckDB 2.0.1 / pandas 3.1.2; audit; 2027 rollover fix; 6am refresh repaired; README works from a fresh clone; UTF-8 `requirements.txt`; 10-day forecast.

**Tested**
- Every README command from a fresh clone, under Windows' default script policy: app loads, today's high/low show numbers.
- 10-day forecast: all 6 cities return 10 days, Dec 23 to Jan 1. All 13 callbacks return 200. Checked in a browser for Portland.

**Decision needed: what to do next**
- A. Data tests and CI. Strong hiring signal; protects the fixes above. **My pick.**
- B. Rebuild the models on a schedule, so the new year needs no manual step.
- C. Bring the Render site back.

**Risks**
- Render is suspended. Before resuming, check that its Python version supports the new pins.
- `model.py` must be rerun by hand after Jan 1.
- Sun times are an hour off for 12 days in 2027 (Mar 8-13, Nov 1-6): daylight saving dates move each year.
- Today's high/low can read 1 degree below the forecast chart: one drops decimals, the other rounds.

**Next 20-minute task:** pytest checks and CI: row counts, six cities, nulls, unique city + date, and a 2027 date.

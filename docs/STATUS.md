# Status

**Date:** 2026-12-23 (session 1)
**Branch + last commit:** `docs/session-1-audit` @ `44d0e2e` (plus the commit adding this file). Not pushed.
**Done:** app runs in `.venv` on Python 3.15; `duckdb` 2.0.1 and `pandas` 3.1.2 pinned; `docs/AUDIT.md` written.

**Tested**
- Model build: all tables populated. App: 13 of 13 callbacks return 200. Not checked by eye in a browser.
- Live forecast pull: works, 6 of 6 cities (scratch copy; the committed CSV still ends 2026-03-06).
- 2027 date: `daily_data` and `planting_gantt` are empty, with no error.
- 6am job: fails every run with a swallowed NameError. Restoring the import fixed it in a scratch copy.

**Decision needed: how to fix the 2027 rollover (due Jan 1)**
- A. Rerun `ingest_sun.py` each January. No code change, but it breaks again every year.
- B. Join sun times on city + month + day, ignoring year. Small SQL change; sun times barely move between years. **My pick.**
- C. Store several years of sun times. Exact, but more data and still expires.

**Risks**
- Rebuilding on or after Jan 1 without a fix empties the planting charts.
- Before merging, check that Render's Python version supports the new pins. Render was not looked at.
- DuckDB 2.0 output was not compared with 1.4.4 output.

**Next 20-minute task:** Danny writes the option B join in `model.py`, then we rerun the 2026 and 2027 checks (expect `daily_data` 2,190 in both). Watch for leap years: day 366 spills into next Jan 1, so a plain month + day join gives 2,196.

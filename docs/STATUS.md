# Status

**Date:** 2026-12-23 (session 8)
**Branch + last commit:** `chore/upgrade-dash-apscheduler-requests`, pull request open, not merged yet.
**Done:** Dash 4.0.0 to 4.5.2, APScheduler 3.10.4 to 3.11.4, requests 2.32.5 to 2.34.2. `render.yaml` now says `checksPass`: Render deploys only after CI passes.

**Fix worth an interview story:** `app.py` imported `pytz`, but `requirements.txt` never listed it. It came along with APScheduler 3.10, and 3.11 dropped it, so a clean install crashed at startup. Upgrading inside the old `.venv` would have hidden this. The app now uses Python's built-in time zones.

**Tested**
- 88 checks pass in a clean install, 1 skipped by design.
- The layout and 519 callback runs match the old versions exactly, for all 6 cities.
- In Edge, charts, plant table, city switch, Clear and CSV export match the live site.
- Not tested: gunicorn with these versions (it doesn't run on Windows), so the Render deploy is the first full test.

**Decision needed: which major upgrade goes first**
- A. gunicorn 25 to 27. `--no-control-socket` still exists in 27.0.1. **My pick:** no change to the page.
- B. Plotly 6 to 7. New chart engine, so every chart needs a visual check.

**Risks**
- If `WEB_CONCURRENCY` goes above 1 (for example on a bigger plan), the app skips its startup build and has no database. If that build fails, the app doesn't start.

**Next 20-minute task:** merge this, watch the deploy, then plan the gunicorn upgrade.

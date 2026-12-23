# Status

**Date:** 2026-12-23 (session 7)
**Branch + last commit:** `main`, after merging `refactor/split-app-callbacks`.
**Done:** `app.py` is split into nine files (1,510 lines down to 71), code unchanged. `tests/test_app.py` covers the page and all 13 callbacks. The header year comes from today's date.

**Tested**
- 88 checks pass locally, 1 skipped by design. The app tests fail on a deliberately broken query or layout.
- After each split step, the page, layout and 616 callback runs matched the old version exactly.
- The 5:55 and 6:00am jobs both ran cleanly on Render on 2026-12-23.
- Not tested: live runs of the historical and sun scripts (slow, not rerun on purpose).

**Outage, 2026-12-23, about 5:41 to 5:45am Pacific:** gunicorn froze while starting its worker; a redeploy fixed it. Likely cause, not proven: its control socket thread. Now set: `--no-control-socket` and a health check on `/`.

**Newer versions (not upgraded):** Dash 4.5.2 (have 4.0.0), Plotly 7.2.0 (6.5.2), APScheduler 3.11.4 (3.10.4), gunicorn 27.0.1 (25.1.0), requests 2.34.2 (2.32.5). Plotly and gunicorn are major jumps.

**Decision needed: how to do the dependency upgrades, the last Phase 2 item**
- A. Dash, APScheduler and requests first (minor), then gunicorn and Plotly one at a time (major). **My pick.**
- B. All five at once. Faster, but harder to tell what broke.

**Risks**
- If `WEB_CONCURRENCY` goes above 1 (for example on a bigger plan), the app skips its startup build and has no database. If that build fails, the app doesn't start.

**Next 20-minute task:** upgrade Dash, APScheduler and requests in a scratch copy, then run the tests and look at the page.

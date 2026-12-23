# Status

**Date:** 2026-12-23 (session 6)
**Branch + last commit:** `main`, after merging `feat/reliable-ingest`.
**Done:** the historical and sun scripts reject a pull with a missing city and keep the old CSV. Importing `ingest_sun.py` no longer calls the API. `render.yaml` matches the live service, including `TZ`. New Phase 3 in the roadmap; Phase 4 draft in `docs/PHASE4_PLAN.md`.

**Tested**
- 80 checks pass locally, 1 skipped by design. The ingest tests use fake API replies.
- The 5:55 and 6:00am jobs both ran cleanly on Render on 2026-12-23.
- Not tested: live runs of the historical and sun scripts (slow, not rerun on purpose).

**Outage, 2026-12-23, about 5:41 to 5:45am Pacific:** gunicorn froze while starting its worker; a redeploy fixed it. Likely cause, not proven: its control socket thread. Now set: `--no-control-socket` and a health check on `/`.

**Newer versions (not upgraded):** Dash 4.5.2 (have 4.0.0), Plotly 7.2.0 (6.5.2), APScheduler 3.11.4 (3.10.4), gunicorn 27.0.1 (25.1.0), requests 2.34.2 (2.32.5). Plotly and gunicorn are major jumps.

**Decision needed: what's next in Phase 2**
- A. Split `dashboard/app.py` into smaller files. **My pick.**
- B. Python and dependency upgrades.

**Risks**
- The page header says 2026, which is wrong from Jan 1.
- If `WEB_CONCURRENCY` goes above 1 (for example on a bigger plan), the app skips its startup build and has no database. If that build fails, the app doesn't start.

**Next 20-minute task:** plan the `app.py` split and show Danny before moving code.

# Status

**Date:** 2026-12-23 (session 7)
**Branch + last commit:** `main`, after merging `refactor/split-app-layout`.
**Done:** split step 2: `theme.py`, `page.py`, `layout.py` and `helpers.py` moved out of `app.py`, code unchanged. The page header takes its year from today's date; `tests/test_app.py` covers the page and all 13 callbacks. Session 6: all ingest scripts reject a pull with a missing city; `render.yaml` matches the live service; Phase 4 draft in `docs/PHASE4_PLAN.md`.

**Tested**
- 88 checks pass locally, 1 skipped by design. The app tests fail on a deliberately broken query or layout.
- Split step 2: the page, layout and 616 callback runs match the old version exactly.
- With the date faked to 2027-01-01, the header shows 2027.
- The 5:55 and 6:00am jobs both ran cleanly on Render on 2026-12-23.
- Not tested: live runs of the historical and sun scripts (slow, not rerun on purpose).

**Outage, 2026-12-23, about 5:41 to 5:45am Pacific:** gunicorn froze while starting its worker; a redeploy fixed it. Likely cause, not proven: its control socket thread. Now set: `--no-control-socket` and a health check on `/`.

**Newer versions (not upgraded):** Dash 4.5.2 (have 4.0.0), Plotly 7.2.0 (6.5.2), APScheduler 3.11.4 (3.10.4), gunicorn 27.0.1 (25.1.0), requests 2.34.2 (2.32.5). Plotly and gunicorn are major jumps.

**Decision needed: what's next in Phase 2**
- A. Split step 3: move the callbacks into four files. **My pick.**
- B. Dependency upgrades, now that the app has tests.

**Risks**
- If `WEB_CONCURRENCY` goes above 1 (for example on a bigger plan), the app skips its startup build and has no database. If that build fails, the app doesn't start.

**Next 20-minute task:** split step 3. Save every callback's output first, and check it matches exactly afterwards.

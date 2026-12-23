# Status

**Date:** 2026-12-23 (session 5)
**Branch + last commit:** `main`, after merging `feat/scheduled-rebuild`.
**Done:** `app.py` rebuilds the database at startup and at 5:55am Pacific. On a server it also gets a new forecast at startup. `.python-version` sets Python 3.15. `render.yaml` documents the live service; it isn't linked to Render.

**Tested**
- In scratch copies: a 2025 database moved to 2026 at startup and by the daily job; the app starts with no database, and with the weather API failing.
- 70 data tests pass locally, 1 skipped by design. They don't cover `app.py`.

**Render (checked 2026-12-23)**
- `oregon-garden-dashboard` is live on the paid Starter plan and redeploys from `main` on every merge. The duplicate, `garden-dashboard`, was deleted.
- To do: set `TZ` to `America/Los_Angeles`, or the site may show tomorrow's date from 4pm.

**Decision needed: paid or free hosting**
- A. Paid while applying for jobs, free otherwise. **My pick.**
- B. Free now. It sleeps after 15 minutes and takes about a minute to wake.

**Risks**
- If the startup build fails, the app doesn't start.
- A scheduled job fails if a page is reading the database at that moment. It retries the next day.
- Open-Meteo's free API is for non-commercial use.

**Next 20-minute task:** make the historical and sun scripts reject partial pulls.

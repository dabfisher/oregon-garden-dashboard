# Status

**Date:** 2026-12-23 (session 4)
**Branch + last commit:** `feat/city-list` @ `4952f3c` (plus the docs commit updating this file). Not pushed.
**Done:** one city list in `data/cities.csv`, read by all three ingest scripts, with tests; `.pytest_cache/` ignored; AI recipe tool added to the Parking lot.

**Tested**
- 70 checks pass locally, 1 skipped by design.
- All three scripts build the same city list as their old dicts: same names, order and coordinates.
- A real `ingest_forecast.py` run in a scratch copy got 40 days for each of the 6 cities.
- Not tested: GitHub Actions (needs a push), and live runs of the historical and sun scripts (not rerun on purpose).

**Decision needed: which Phase 2 item goes next**
- A. Scheduled model rebuild, so Jan 1 needs no manual step. **My pick.**
- B. Make the historical and sun scripts reject partial pulls.
- C. Split `dashboard/app.py`. The biggest job.

**Risks**
- `model.py` must be rerun by hand after Jan 1.
- Adding a city to `cities.csv` fails the tests until all three ingest scripts are rerun. That is intended.
- Render is suspended, and Open-Meteo's free API is for non-commercial use.

**Next 20-minute task:** push, open the pull request, get Actions green, merge.

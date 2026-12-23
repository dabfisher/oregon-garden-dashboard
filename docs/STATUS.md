# Status

**Date:** 2026-12-23 (session 4)
**Branch + last commit:** `feat/city-list`, started from `main` @ `aaaf58f` (pull request #2, merged). Not pushed.
**Done:** `.pytest_cache/` ignored; AI recipe tool added to the Parking lot.
**Waiting for Danny's OK:** `data/cities.csv`, the three ingest scripts, `tests/test_cities.py`, `tests/test_data.py`. None are in the repo yet.

**Tested (in a scratch copy only)**
- 70 checks pass, 1 skipped by design.
- All three scripts build the same city list as their old dicts: same names, order and coordinates.
- A real `ingest_forecast.py` run got 40 days for each of the 6 cities.
- Not tested: GitHub Actions, and live runs of the historical and sun scripts (not rerun on purpose).

**Decision needed: approve the city list change**
- A. Each script reads the CSV itself, 3 lines in each. **My pick.**
- B. A shared helper module. Its import breaks either `app.py` or running a script directly, without extra path code.

**Risks**
- `model.py` must be rerun by hand after Jan 1.
- Adding a city to `cities.csv` fails the tests until all three ingest scripts are rerun. That is intended.
- Render is suspended, and Open-Meteo's free API is for non-commercial use.

**Next 20-minute task:** add the approved code, push, open the pull request, get Actions green.

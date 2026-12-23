# Status

**Date:** 2026-12-23 (session 3)
**Branch + last commit:** `test/data-checks-ci` @ `024e619` (plus the commit updating this file). Not pushed.
**Done:** stop rule in `CLAUDE.md`; Phase 2 and 3 decisions in `docs/ROADMAP.md`.
**Waiting for Danny's OK:** `model.py` build date, `tests/test_data.py`, `requirements-dev.txt`, `.github/workflows/tests.yml`. None are in the repo yet.

**Tested (in a scratch copy only)**
- 67 checks pass, 1 skipped by design, for today's build and a 2027-01-15 build.
- Today's 10 tables hold the same data before and after the `model.py` change.
- The 2027 check fails on the old `model.py`, so it does detect the problem.
- Not tested: the GitHub Actions run. It needs a push.

**Decision needed: how `model.py` takes a date**
- A. Optional argument: `python scripts/model.py 2027-01-15`. **My pick.**
- B. Environment variable. Easy to leave set and build the wrong year by accident.

**Risks**
- `model.py` must be rerun by hand after Jan 1.
- Open-Meteo's free API is for non-commercial use. Monetizing needs a paid plan.
- Render is suspended. Before resuming, check that its Python version supports the pins.

**Next 20-minute task:** add the approved code, push, open the pull request, get Actions green, then add the "Tests" lines and tick Phase 1.

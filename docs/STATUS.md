# Status

**Date:** 2026-12-23 (session 3)
**Branch + last commit:** `test/data-checks-ci` @ `3cf86b5` (plus the docs commit updating this file). Pull request #2, not merged.
**Done:** data tests, GitHub Actions, optional build date in `model.py`, stop rule, Phase 2 and 3 decisions. Phase 1 is complete.

**Tested**
- 67 checks pass locally, 1 skipped by design, for today's build and a 2027-01-15 build.
- GitHub Actions is green on push and on the pull request, using only the tracked CSVs.
- Today's 10 tables hold the same data before and after the `model.py` change.

**Decision needed: which Phase 2 item goes first**
- A. One city list in `data/cities.csv`. Small, and later work builds on it. **My pick.**
- B. Scheduled model rebuild, so Jan 1 needs no manual step.
- C. Split `dashboard/app.py`. The biggest job.

**Risks**
- `model.py` must be rerun by hand after Jan 1.
- Open-Meteo's free API is for non-commercial use. Monetizing needs a paid plan.
- Render is suspended. Before resuming, check that its Python version supports the pins.

**Next 20-minute task:** merge pull request #2, then plan `data/cities.csv`.

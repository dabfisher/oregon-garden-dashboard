# Status

**Date:** 2026-12-23 (session 2, continued)
**Branch + last commit:** `main`, merged by pull request from `docs/attribution-and-rules` @ `1acdb1a` (plus the commit updating this file).
**Done:** data credits in the dashboard footer and README; `CLAUDE.md`; `docs/ROADMAP.md`.

**Tested**
- App loads in a browser with the footer at the bottom of the page. All 13 callbacks return 200.
- Both footer links are in the rendered page and open the right sites (HTTP 200).

**Decision needed: what to do next**
- A. Data tests and CI, the next step in `docs/ROADMAP.md`. **My pick.**
- B. Make "CC BY 4.0" in the footer link to the license. One line; the README already has the link.
- C. Fix the one-degree rounding mismatch from the Parking lot.

**Risks**
- Open-Meteo's free API is for non-commercial use. Monetizing needs a paid plan.
- `model.py` must be rerun by hand after Jan 1.
- Render is suspended. Before resuming, check that its Python version supports the pins.

**Next 20-minute task:** pytest checks and CI: row counts, six cities, nulls, unique city + date, and a 2027 date.

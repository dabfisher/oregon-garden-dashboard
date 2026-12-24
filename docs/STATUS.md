# Status

**Date:** 2026-12-24 (session 15: two more cities)
**Branch:** `more-cities`, pull request open and not merged. #22 to #25 (polish, guides, Celsius, moving plants) are merged and live, and `main` is the only other branch.
**Done:** Helvetia, Oregon and Kuna, Idaho. The city menu is grouped by state, both Extension services are credited, and the roadmap has a new Phase 5 (accounts, domain, user testing) before the paid AI ideas (Phase 6). Pictures: `docs/images/cities/`.
**Kuna is on Mountain time,** so `cities.csv` has a time zone and the ingest scripts use it. With Pacific time its sunrise would be an hour off.
**Data:** both cities have every day from 1940-01-01 to 2026-02-28, the same as the other six. `temp_soil_historical.csv` grew from 7.6 to 10.0 MB, `sun_times.csv` from 162 to 215 KB. No existing row in either changed. `weather_raw.csv` was pulled again for all 8 cities (12 KB). `model.py` only gained a table of cities; no planting date changed.

**Tested:** 550 checks pass, 2 skipped by design, in Chromium, Firefox and WebKit. **WebKit is Safari's engine, not a real phone.**

**Badly off: lettuce in Kuna.** The rules give five of six lettuces and 13 other cool-weather crops only a fall window there; looseleaf gets April 5 to 16. University of Idaho Extension transplants lettuce from April 17 to May 15. Ours could go out April 5 but must be sown by April 11 to beat the heat, one day short of the shortest window the rules allow. "How this works" says so. Onions also end 10 weeks later than Idaho's guide (2 months later than OSU's in Helvetia), because the rules don't know about day length. All 12 rows: `docs/PLANTING_RULES.md`.

**Decision needed:** lettuce in Kuna.
- Raise the heat limit for heat-resistant lettuce (one number per plant in `plants.csv`; moves lettuce dates in every city). **My pick**, after checking all 8 cities.
- Allow windows under 7 days (shows very short windows everywhere).
- Leave it, with the note on "How this works".

**Fix worth an interview story:** adding a city outside Oregon exposed two hidden assumptions. Every city was treated as Pacific time, and dry winter weeks were explained with "winter rain covers it", which is false in Kuna (1.3 inches in five weeks). A test now checks each.

**Risks:** "today" is Pacific time, so from midnight to 1am Kuna still sees yesterday. Bend's winters are nearly as dry as Kuna's, and its page still says "winter rain covers it". 76 of 284 spacings are estimates. No gardener has reviewed the spacing or the planting rules.

**Next 20-minute task:** the checks in `docs/PLANNER_REVIEW.md`, on a real phone.

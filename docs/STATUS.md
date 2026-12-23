# Status

**Date:** 2026-12-23 (session 11: redesign as "the almanac")
**Branch:** `feat/vegetables-only`, open pull request, not merged. It adds an arrow beside the city name and "Select all vegetables" (without fruit). The redesign (#15) is live: 38 of 38 page requests and 192 of 192 live callbacks passed.
**Done:** all 10 sections of the redesign, plus "Select all vegetables and fruit" in the picker. What changed, screenshots and a 5-minute check: `docs/REDESIGN_REVIEW.md`. The design rules are in `CLAUDE.md`.
**Skipped:** nothing. Data, planting rules and ingest are unchanged.

**Tested:** 222 checks pass, 2 skipped by design. Looked at in Edge at 1280px, 768px and 375px, for today and a pretend May 20.

**Section 8 choice:** "Sun and soil" stays, as two small charts near the bottom. Daylight and the average highs and lows appear nowhere else.

**Fixes worth an interview story**
- Grouping plants into one row gave tomato another plant's freeze date, a week too late. Every test had only one plant, so none could catch it. The review did, and now a test uses two plants with different limits.
- The new tests compare the page with the planting table for every city and month, so a missing date fails the build.

**Decision needed:** merge the open pull request (**my pick**). Also, should Hosta change from Vegetable/Fruit to Ornamental in `plants.csv`? I'd change it. It only affects the picker's type filter, "Select all vegetables and fruit" and the export.

**Risks:** after a big page change, tabs that were already open log errors until they're reloaded. no gardener has reviewed the planting rules. Fonts come from Google; if they don't load, the page uses Georgia and Arial.

**Next 20-minute task:** do the 5-minute check in `docs/REDESIGN_REVIEW.md` on the live site. Also check the 5:55 and 6:00am jobs in the Render logs on 2026-12-24.

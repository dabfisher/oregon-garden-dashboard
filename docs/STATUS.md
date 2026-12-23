# Status

**Date:** 2026-12-23 (session 11: redesign as "the almanac")
**Branch:** `redesign`, pushed with one open pull request. Not merged. The live site still has the Phase 3 look (#14, live and checked today). The last commit is the reviewer's fixes and the docs.
**Done:** all 10 sections of the redesign. What changed, screenshots and a 5-minute check: `docs/REDESIGN_REVIEW.md`. The design rules are in `CLAUDE.md`.
**Skipped:** nothing. Data, planting rules and ingest are unchanged.

**Tested:** 220 checks pass, 2 skipped by design. Looked at in Edge at 1280px, 768px and 375px, for today and a pretend May 20.

**Section 8 choice:** "Sun and soil" stays, as two small charts near the bottom. Daylight and the average highs and lows appear nowhere else.

**Fixes worth an interview story**
- Grouping plants into one row gave tomato another plant's freeze date, a week too late. Every test had only one plant, so none could catch it. The review did, and now a test uses two plants with different limits.
- The new tests compare the page with the planting table for every city and month, so a missing date fails the build.

**Decision needed:** merge as is (**my pick**, once you've done the 5-minute check), or first add a small arrow beside the city name so people notice they can change it.

**Risks:** no gardener has reviewed the planting rules. The new page hasn't run on Render yet. Fonts come from Google; if they don't load, the page uses Georgia and Arial.

**Next 20-minute task:** do the check in `docs/REDESIGN_REVIEW.md`, merge, and watch the deploy. Also check the 5:55 and 6:00am jobs in the Render logs on 2026-12-24.

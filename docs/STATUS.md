# Status

**Date:** 2026-12-24 (session 14: polish, then guides)
**Branches:** `polish` (#22, from `main`), then `guides` (from `polish`). Everything before them (#10 to #21) is live.
**Done:** all 7 items: the trellis message, cucumber at 2 to a square on a trellis (NC State), corn in a block of 4 squares or more, blue only for frost and green only for plants, no accent color on any words, a bed that stays in view, versions for saved plans, and browser tests in Firefox and WebKit.
**Guides:** a new tab built from the Markdown files in `content/guides/`. Two are finished, 18 are planned, 20 is the most. Pictures and what to check: `docs/GUIDES_REVIEW.md`.
**Skipped:** nothing.

**Starter bed:** corn now takes 4 squares, so all 20 starters need 34 and a 4 by 8 bed has 32. The Planner starts with 18, which fit exactly. Garlic and spinach wait, and the page says so. This week still uses all 20.

**Tested:** 428 checks pass, 2 skipped by design. The browser tests ran in Chromium, Firefox and WebKit. **WebKit is Safari's engine, not a real phone:** nobody has checked an actual iPhone or Android yet.

**Fixes worth an interview story**
- Plans were saved without a version, so when a count changed from squares to plants, old plans quietly meant something else. Now each has a version, old counts are reset, and the page says so once.
- A reviewer checked every guide claim against its source and found two that said the opposite. Reading the source isn't enough; the sentence has to be checked against it.
- The selected option was frost blue because Dash colors its own controls. Listing every element by its drawn color found eight more. The words went next: blue ones looked like links.

**Freeze note:** the safe date and the fall average use the last 30 years. The spring average uses 10, because `model.py` has no 30-year one, and the note says so. The briefing and the year band now use the 30-year fall date too. Where more than a third of falls had no freeze by December 31 (Astoria, 14 of 30), the page gives that share instead of an average, and the year band has no fall shading. The count is a new table, `fall_freezes`; no planting date uses it.

**Rain:** the briefing and the chart now read the same five full weeks, ending with this one. The ingest pulls 34 past days instead of 30 so there are always five (Danny approved the ingest change).

**Decision needed:** none.

**Risks:** a link made between the spacing change and this one, growing out with its own counts, looks the same as an old one, so its counts are reset too. 76 of 284 spacings are estimates. No gardener has reviewed the spacing or the planting rules.

**Next 20-minute task:** the Polish check in `docs/PLANNER_REVIEW.md`, on a real phone. Also check the 5:55 and 6:00am jobs in the Render logs.

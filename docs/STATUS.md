# Status

**Date:** 2026-12-24 (session 14: polish)
**Branch:** `polish`, from `main`. One pull request, not merged; Danny reviews first. Everything before it (#10 to #21) is live.
**Done:** all 7 items: the trellis message, cucumber at 2 to a square on a trellis (NC State), corn in a block of 4 squares or more, blue only for frost and green only for plants, a bed that stays in view, versions for saved plans, and browser tests in Firefox and WebKit.
**Skipped:** nothing.

**Starter bed:** corn now takes 4 squares, so all 20 starters need 34 and a 4 by 8 bed has 32. The Planner starts with 18, which fit exactly. Garlic and spinach wait, and the page says so. This week still uses all 20.

**Tested:** 399 checks pass, 2 skipped by design. The browser tests ran in Chromium, Firefox and WebKit. **WebKit is Safari's engine, not a real phone:** nobody has checked an actual iPhone or Android yet.

**Fixes worth an interview story**
- Plans were saved without a version, so when a count changed from squares to plants, old plans quietly meant something else. Now each has a version, old counts are reset, and the page says so once.
- The selected option was frost blue because Dash colors its own controls. Listing every element by its drawn color found eight more.

**Freeze note:** the safe date and the fall average use the last 30 years. The spring average uses 10, because `model.py` has no 30-year one, and the note says so. The briefing and the year band now use the 30-year fall date too. In Astoria, 14 of 30 falls had no freeze by December 31; the model counts those as December 31.

**Rain:** the briefing and the chart now read the same weeks, up to five full ones ending with this one.

**Decision needed:** always show five weeks? The forecast keeps 30 past days, so Thursday to Sunday only four are full. (a) Change `past_days` to 34 in `ingest_forecast.py` (pick; the ingest was off limits in this pull request). (b) Leave it at four or five.

**Risks:** a link made between the spacing change and this one, growing out with its own counts, looks the same as an old one, so its counts are reset too. 76 of 284 spacings are estimates. No gardener has reviewed the spacing or the planting rules.

**Next 20-minute task:** the Polish check in `docs/PLANNER_REVIEW.md`, on a real phone. Also check the 5:55 and 6:00am jobs in the Render logs on 2026-12-24.

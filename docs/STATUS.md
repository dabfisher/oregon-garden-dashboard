# Status

**Date:** 2026-12-24 (session 17: planting dates at risk of heat)
**Branch:** `feat/risky-planting`, from `main`. #26 (Helvetia and Kuna) and #27 (beds, paths and water groups) are merged and live. Danny asked for this one to go live too.
**Done:** spring dates for cool-season crops now run on until the crop would mature 5°F past its heat limit. Those extra days are marked "at risk of heat" in the briefing, the six-week list, the year chart (a green outline) and the CSV. Safe dates and fall dates didn't move. Lettuce in Kuna gets April 5 to 29, at risk from April 12.

**Tested:** 608 checks pass, 2 skipped by design, in Chromium, Firefox and WebKit. **WebKit is Safari's engine, not a real phone.** New checks: only spring dates can be at risk, and the marked days really do mature in the extra 5°F, in every city.

**Open:** Danny couldn't add plants to a second bed in Safari on an iPhone. It works in WebKit set up as an iPhone, so the likely cause is that "Add a plant" is only at the top of the page. Danny chose to leave it for now and use it first. It's in the Parking lot.

**Decision needed:** none.

**Fix worth an interview story:** Kuna lettuce had no spring dates, because a hard cutoff left 6 days and the rules need 7. Instead of loosening the limit, the page now shows the uncertainty: safe days, then days that are a gamble.

**Risks:** the 5°F is our choice, not a published limit. 74 of 284 water needs and 76 of 284 spacings are estimates. No gardener has reviewed the rules. "Today" is Pacific time, so from midnight to 1am Kuna still sees yesterday.

**Next 20-minute task:** the "Beds, paths and water groups" check in `docs/PLANNER_REVIEW.md`, on a real phone.

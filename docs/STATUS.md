# Status

**Date:** 2026-12-23 (session 12: tabs, saving and the bed planner)
**Branch:** `planner`, pull request #18, on top of `save-and-tabs`, #17. If you're reading this on `main`, both are merged. Last code commit: 1b3c840.
**Done:** all 9 items. Tabs, a plan saved in the browser, shared links, add to home screen, and a planner that draws a bed in 1-foot squares. Screenshots and a 5-minute check: `docs/PLANNER_REVIEW.md`.
**Skipped:** nothing. Data, planting rules and ingest are unchanged.

**Tested:** 294 checks pass, 2 skipped by design. Looked at in Edge at 1280px and 375px, with two tabs open and with a slow server.

**Fixes worth an interview story**
- Typing "12" quickly sometimes left the drawing on 1, because the server's reply for "1" arrived last: 11 of 63 tries before the fix, 0 of 63 after.
- With two tabs open, one could save its old plan over a newer one. The first fix still had a gap, and the new browser test caught it.

**Decision needed:** what should the Planner show first? The 20 starter plants need 47 squares and a 4 by 8 bed has 32, so newcomers see "over by 15 squares". Options: leave it, start with a bigger bed, or start with fewer plants. Pick: fewer plants.

**Risks:** the source of `square_feet_needed` isn't recorded anywhere. Safari can clear a saved plan after about a week without a visit; the copied link is the backup. No gardener has reviewed the planting rules.

**To undo:** revert the merge of #18, then #17. Render can also roll back to an earlier deploy.

**Next 20-minute task:** do the 5-minute check in `docs/PLANNER_REVIEW.md` on the live site and on a phone. Also check the 5:55 and 6:00am jobs in the Render logs on 2026-12-24.

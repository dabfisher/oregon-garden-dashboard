# Status

**Date:** 2026-12-23 (session 13: grow up, 2 of 3 pull requests)
**Branch:** `grow-up`, on top of `spacing-data` (#19). Next comes `dark-mode`, built on this one. None is merged; Danny reviews first.
**Done:** items 1 to 9. Spacing comes from `data/plant_spacing.csv` (`docs/SPACING.md`), and the planner has two modes: Grow out, and Grow up with climbers on a trellis along the north edge. The mode is saved and shared.
**Skipped:** "N more of your picks don't fit" for the starter plants. It isn't needed, because they all fit.

**Starter plants on a 4 by 8 bed (32 squares):** Grow out needs 31, Grow up 25. With the old spacing they needed 47.

**Tested:** 362 checks pass, 2 skipped by design. Both modes looked at in Edge at 1280px and 375px.

**Fixes worth an interview story**
- With a full trellis the page blamed the plants' shape. A reviewer's 6,000 random beds passed; reading the sentences is what found it.
- The first data checks passed made-up errors, such as lavender at 4 to a square. They now recompute every derived count from its published inches.

**Decision needed:** should tomatoes have to go on the trellis in Grow up? Options: yes, or let staked ones stand anywhere. Pick: yes for now; it keeps tall plants north.

**Risks:** counts are now plants, not squares, so a bed saved before this change reads differently. 76 of 284 spacings are estimates. No gardener has reviewed the spacing or the planting rules.

**Next 20-minute task:** the checks under "Spacing data" and "Grow up" in `docs/PLANNER_REVIEW.md`. Also check the 5:55 and 6:00am jobs in the Render logs on 2026-12-24.

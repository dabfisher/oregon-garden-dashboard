# Status

**Date:** 2026-12-23 (session 13: spacing data, grow up, dark mode)
**Branch:** `dark-mode`, on top of `grow-up` (#20), on top of `spacing-data` (#19). None is merged; Danny reviews first. Merge them in that order.
**Done:** all 13 items. Sourced spacing for 284 plants (`docs/SPACING.md`), a planner with Grow out, Grow up on a trellis, and Grow up free-standing, and light and dark themes with Auto, Light and Dark in the masthead.
**Skipped:** "N more of your picks don't fit" for the starter plants. It isn't needed, because they all fit.

**Starter plants on a 4 by 8 bed (32 squares):** Grow out needs 31, Grow up 25 either way. With the old spacing they needed 47.

**Tested:** 371 checks pass, 2 skipped by design. Looked at in Edge at 1280px and 375px, light and dark. Pictures and three 5-minute checks: `docs/PLANNER_REVIEW.md`.

**Fixes worth an interview story**
- A second open tab could put an old plan back over a newer one: 6 of 6 runs before the fix, 0 of 6 after. Dash's local Store rewrites its own stale copy, so the page now saves for itself. The live site still has this until #21 is merged.
- The first data checks passed made-up errors, such as lavender at 4 to a square. They now recompute every derived count from its published inches.
- With a full trellis, the page blamed the plants' shape. Tests on 6,000 random beds passed; reading the sentences found it.

**Decided by Danny:** climbers can use a trellis or stand free, and potatoes are 1 to a square. No decision is waiting.

**Risks:** counts are now plants, not squares, so a bed saved before this reads differently. 76 of 284 spacings are estimates. No gardener has reviewed the spacing or the planting rules.

**Next 20-minute task:** the three checks in `docs/PLANNER_REVIEW.md`. Also check the 5:55 and 6:00am jobs in the Render logs on 2026-12-24.

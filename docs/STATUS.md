# Status

**Date:** 2026-12-23 (session 13: spacing data, 1 of 3 pull requests)
**Branch:** `spacing-data`. Next come `grow-up` and `dark-mode`, each built on the one before. None is merged; Danny reviews first.
**Done:** items 1 to 5. `data/plant_spacing.csv` says how many of each plant fit in a square foot, with sources. A check script, tests, a `plant_spacing` table and `docs/SPACING.md` go with it. The page doesn't change yet.
**Skipped:** nothing. Planting dates, ingest and the other CSVs are unchanged.

**Tested:** 332 checks pass, 2 skipped by design. A reviewer compared every row with its source: `docs/PLANNER_REVIEW.md`.

**Fix worth an interview story:** the first data checks passed made-up errors, such as lavender at 4 to a square. They now recompute every derived count from its published inches.

**Decision needed:** potatoes. UC's chart says 4 to a square; Kentucky and Wisconsin say 1. Pick: 1.

**Risks:** 76 of 284 plants are estimates. No gardener has reviewed the spacing or the planting rules.

**Next 20-minute task:** the 5-minute check under "Spacing data: review" in `docs/PLANNER_REVIEW.md`. Also check the 5:55 and 6:00am jobs in the Render logs on 2026-12-24.

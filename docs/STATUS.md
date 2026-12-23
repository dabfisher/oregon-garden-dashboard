# Status

**Date:** 2026-12-23 (session 10: all of Phase 3 in one run)
**Branch:** `phase-3`, pushed with one open pull request. Not merged, so nothing is live. The last commit is the reviewer's fixes.
**Done:** all 10 Phase 3 items. What changed, screenshots and how to check each one: `docs/PHASE3_REVIEW.md`.
**Skipped:** nothing.

**Tested:** 191 checks pass, 2 skipped by design, including builds for 2027 and 2028 (a leap year). Looked at in Edge at 1280px and 375px, for December and a pretend May 20.

**Item 8 choice:** sun times are moved to the build year in UTC, then read back as Pacific time. It needs no new package and keeps SunriseSunset.io as the source.

**Fixes worth an interview story**
- "This week" crashed in May but worked in December. Previewing a pretend date exposed it, and now a test runs every plant through the whole year.
- Sun times were an hour off for days in other years, because daylight saving starts on different dates.

**Decision needed:** merge as is (**my pick**), or review the 20 plant patterns in `docs/PLANTING_RULES.md` first. They're easy to change later.

**Risks:** no gardener has reviewed the planting rules. Known mismatches with OSU: Astoria tomatoes and peppers, late carrot dates in Portland, late onion dates. The new page hasn't run on Render yet.

**Next 20-minute task:** follow "Start here" in `docs/PHASE3_REVIEW.md`, then merge and watch the deploy. Also check the 5:55 and 6:00am jobs in the Render logs on 2026-12-24.

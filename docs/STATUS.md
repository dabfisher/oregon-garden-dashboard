# Status

**Date:** 2026-12-23 (session 10: all of Phase 3 in one run)
**Branch:** `phase-3`, local only. One commit per item, named "phase3 #N". Danny reviews at the end; don't merge.
**Done:** items 1-10: Per-plant planting windows; Honest "What to plant this week"; Watering signal; Lead with the answer; Plant picker; Phone layout; Chart cleanup; Daylight saving sun times; Freeze card; Polish.
**Tested:** 188 checks pass, 2 skipped by design, including builds for 2027 and 2028 (a leap year). Checked in Edge at 1280px and 375px for December and a pretend May 20.
**Next:** write docs/PHASE3_REVIEW.md, run the reviewer, push and open one pull request (don't merge).
**Item 8 choice:** sun times are moved to the build year in UTC, then read back as Pacific time. It needs no new package and keeps SunriseSunset.io as the source; calculating them ourselves would need a package and give slightly different times.
**Skipped:** nothing.

**Resume from here:** the full brief is the Phase 3 list in `docs/ROADMAP.md` plus these limits: new packages allowed are `dash-ag-grid` and one small sun-time package; don't touch the weather and history CSVs, the ingest scripts' API calls, `main`, or Render.

**Known mismatches with OSU** (details in `docs/PLANTING_RULES.md`): Astoria tomatoes and peppers, late carrot dates in Portland, late onion dates.

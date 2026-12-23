# Status

**Date:** 2026-12-23 (session 9)
**Branch + last commit:** `feat/planting-windows`, not pushed or merged.
**Done:** each plant has its own planting windows (table `planting_windows`), replacing the 7 group averages. The planting chart and CSV export use them and show both windows for spring + fall crops. Rules, sources and OSU spot check: `docs/PLANTING_RULES.md`.

**Fix worth an interview story:** average frost dates put tender plants out too early (Medford Apr 3; OSU says about May 1). Switching to a date that's safe in 9 of 10 years, over 30 years, gave Apr 24. For Bend it gives May 26; OSU says Jun 1.

**Tested:** 110 checks pass, 1 skipped, including a 2027 build. Planting charts compared before and after in Edge for all 6 cities, no browser errors.

**Big mismatches with OSU**
- **Astoria tomatoes:** we say the season is too short or cool; OSU says plant May to June on the coast.
- **Carrots in Portland:** our last date is Sep 3; OSU stops Jul 15.
- **Onions:** our last dates run into summer; OSU says March to May. They need long spring days, which we don't model.

**Decision needed: Astoria's cool-summer crops**
- A. Keep "Season too short or cool". Honest to our data, but disagrees with OSU.
- B. Say "Marginal: choose early varieties and protect" for crops OSU lists for the coast. **My pick.**

**Risks:** Danny hasn't reviewed the rules or patterns yet (20 plants to check are in the rules doc). If `WEB_CONCURRENCY` goes above 1, the app has no database.

**Next 20-minute task:** review the rules doc, then merge. After that: "What to plant this week". Check the 5:55 and 6:00am jobs in the Render logs on 2026-12-24.

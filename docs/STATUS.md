# Status

**Date:** 2026-12-24 (session 16: beds, paths and water groups)
**Branch:** `beds`, built on `more-cities` (#26, Helvetia and Kuna). Danny asked for both to be merged and taken live once this was built and reviewed.
**Done:** a plan can have up to 8 beds, each with its own name, size, mode and plants. Empty squares can be marked as a path or kept empty. All 284 plants have a water need, and "Arrange by" can group them by it. All of it saves and travels in the link. Pictures: `docs/images/beds/`.
**Saved plans are version 5.** Older plans and links open as one bed. A link over 3,000 characters isn't offered, and the page says so.
**Water needs:** 121 sourced, 89 derived, 74 estimated (`docs/WATER.md`).

**Tested:** 604 checks pass, 2 skipped by design, in Chromium, Firefox and WebKit. **WebKit is Safari's engine, not a real phone.** The reviewer found 9 problems, all fixed. The worst: undoing a removed bed could lose a plant added since.

**Decision needed:** lettuce in Kuna. The rules give most lettuce only a fall window there, and University of Idaho Extension also plants it in spring. Details: `docs/PLANTING_RULES.md`.
- Raise the heat limit for heat-resistant lettuce (moves lettuce dates in every city). **My pick**, after checking all 8 cities.
- Allow windows under 7 days (shows very short windows everywhere).
- Leave it, with the note on "How this works".

**Fix worth an interview story:** adding a plant replaced the whole list, which could undo a count typed at the same instant. A test written for an earlier version of that bug caught it. Now only the new row is added.

**Risks:** 74 of 284 water needs and 76 of 284 spacings are estimates. No gardener has reviewed the spacing, water needs or planting rules. "Today" is Pacific time, so from midnight to 1am Kuna still sees yesterday.

**Next 20-minute task:** the "Beds, paths and water groups" check in `docs/PLANNER_REVIEW.md`, on a real phone.

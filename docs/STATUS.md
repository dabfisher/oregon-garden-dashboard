# Status

**Date:** 2026-12-24 (session 14: polish, guides, Celsius, moving plants)
**Branches:** #22 (polish), #23 (guides) and #24 (Celsius) are merged. `planner-move` is open and not merged.
**Polish:** all 7 items: the trellis message, cucumber at 2 to a square on a trellis (NC State), corn in a block of 4 squares or more, blue only for frost and green only for plants, no accent color on any words, a bed that stays in view, versions for saved plans, and browser tests in Firefox and WebKit.
**Guides:** a new tab built from the Markdown files in `content/guides/`. Two are finished, 18 are planned, 20 is the most. Pictures and what to check: `docs/GUIDES_REVIEW.md`.
**Celsius:** °F · °C at the top of every page, saved and shared with the plan (version 3). `units.py` converts for display only; the data stays in °F. The brief named a `field-notes` branch, which doesn't exist, so only the guides use its temperature format.
**Moving plants:** tap or use the keyboard to move a block, and arrange the bed by height, size or planting time. Moves are saved and shared (plan version 4); older plans open with none.

**Tested:** 472 checks pass, 2 skipped by design. The browser tests ran in Chromium, Firefox and WebKit. **WebKit is Safari's engine, not a real phone:** nobody has checked an actual iPhone or Android yet.

**Fixes worth an interview story**
- Plans were saved without a version, so when a count changed from squares to plants, old plans quietly meant something else. Now each has a version, old counts are reset, and the page says so once.
- A reviewer checked every guide claim against its source and found two that said the opposite. Reading the source isn't enough; the sentence has to be checked against it.
- Clicking °C while a page was still opening was undone by the server's late reply. A reviewer found it by slowing the first request, and a test now does the same.
- A shared link with hundreds of moved corn blocks would have hung the server for everyone. The layout tried every size square by square; now it works out the room once, and links are capped.
- The selected option was frost blue because Dash colors its own controls. Listing every element by its drawn color found eight more. The words went next: blue ones looked like links.

**Freeze note:** the safe date and the fall average use the last 30 years. The spring average uses 10, because `model.py` has no 30-year one, and the note says so. The briefing and the year band now use the 30-year fall date too. Where more than a third of falls had no freeze by December 31 (Astoria, 14 of 30), the page gives that share instead of an average, and the year band has no fall shading. The count is a new table, `fall_freezes`; no planting date uses it.

**Decision needed:** when to merge `planner-move`. My pick: after trying the "Moving plants" check in `docs/PLANNER_REVIEW.md`.
**Risks:** a link made between the spacing change and this one, growing out with its own counts, looks the same as an old one, so its counts are reset too. 76 of 284 spacings are estimates. No gardener has reviewed the spacing or the planting rules.

**Next 20-minute task:** the checks in `docs/PLANNER_REVIEW.md`, on a real phone.

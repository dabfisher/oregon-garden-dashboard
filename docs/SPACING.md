# Plant spacing

`data/plant_spacing.csv` says how many of each plant fit in a square foot, and where the number came from. It loads into the database as `plant_spacing`. Check it with `python scripts/check_spacing.py`.

It replaces `square_feet_needed` in `plants.csv`, which is **deprecated**: nobody recorded where those numbers came from, and none was smaller than one square, so a single carrot took a whole square foot.

## Columns
| Column | Meaning |
|---|---|
| `ground_per_sq_ft` | Plants per square foot in a bed, with no support. 16 is sixteen to a square; 0.5 is one plant per 2 squares; 0.11 is one per 9. |
| `vertical_per_sq_ft` | The same on a trellis, stake or cage. Blank if the plant doesn't climb or a support saves no room. |
| `in_row_in`, `between_rows_in` | Published spacing in inches, where there is one. The middle of a range. |
| `source`, `source_url` | Where the counts came from. If two are listed, the second is for the trellis count. |
| `confidence` | **sourced** (93): a chart gives this count. **derived** (115): worked out from published inches. **estimated** (76): no source we could use; judged from the plant's size. |
| `notes` | How the number was reached, and where charts disagree. |

For a sourced or derived plant, `confidence` describes the ground count. Its trellis count usually comes from a chart too. The exceptions are squash and melons (see below), sweet pea (same as its ground count), and berries and grapes (worked out from row length).

**One phrase in `notes` changes the layout:** a plant whose note says "so it pollinates" (the four corns) is always planned as a block of at least 4 squares.

## Which source wins
1. **Square foot charts,** which follow Mel Bartholomew's method: UC Master Gardeners first, then Kentucky, Wisconsin and Washington State Extension. Phipps Conservatory, a botanic garden and not an Extension service, fills one gap.
2. **Oregon State Extension** for spacing in inches: EC 871 for vegetables, and its berry and grape guides.
3. **Other Extension guides:** NC State for herbs, Georgia for perennials, Purdue for annual flowers, Illinois and UC for bulbs, Penn State for celeriac.
4. **An estimate,** if nothing lists the plant.

Every linked page was opened and read on 2026-12-23. NC State's square foot chart had moved, so it was missed at first; its new address is used for cucumber. Oklahoma State's herb table isn't used, because it blocks automated reading.

The order has a few exceptions, where the first chart's count suits a smaller plant than most people grow: onion, turnip, potato and mustard greens. For cucumber on a trellis, NC State's chart is used because it says it means a trellis. They're all listed below.

## How inches become counts
- **12 inches or less** follows the charts' own rule: 3 inches is 16 to a square, 4 is 9, 6 is 4, and 12 is 1. In between, the wider spacing counts, so 5 inches is 4 to a square. We added 2 to a square for 7 to 8.5 inches.
- **More than 12 inches** is area: 144 divided by the spacing squared. So 18 inches is 0.44.
- **Vines on the ground** (cucumber, squash, melon, pumpkin) are 144 ÷ (inches in the row × inches between rows), from OSU. Winter squash is 36 × 60 inches, or 15 square feet, which is 0.067. Zucchini is a bush, but is worked out the same way.
- **Berries and grapes** use the in-row distance both ways, because their rows are 8 to 10 feet apart to leave room to walk.

## Where charts disagree
- **Tomato:** UC gives 1 per square, which assumes a staked plant. Kentucky gives about 1 per 3 squares. We use Kentucky's for the ground and UC's for a stake.
- **Potato:** UC gives 4, Kentucky and Wisconsin 1. We use 1.
- **Onion:** UC gives 16, which suits small bulbs; Kentucky 9. We use 9. **Turnip:** UC gives 4, three others 9. We use 9.
- **Mustard greens:** Kentucky gives 16, Phipps 9. We use 9.
- **Cilantro:** 1, 4, 4 or 9. We use 4.
- **Kale and collards:** Kentucky and Wisconsin give 1, Washington State 4. We use 1.
- **Chives and lavender:** charts fit more, but they stay for years, so we use OSU's and NC State's inches.
- **Squash and melons:** UC and Washington State give 1 per 2 squares, Kentucky about 1 per 3, and Wisconsin 1 each. None says it means a trellis. We use 1 per 2 on a trellis because the vine is off the ground, and OSU's row spacing without one. That choice is ours.
- **Cucumber on a trellis:** NC State and Washington State give 2, Kentucky 1. We use 2.

## Trellis counts, checked again
All 34 were compared with their sources on 2026-12-23. One changed:

| Plant | Was | Now | Why |
|---|---|---|---|
| Cucumber | 1 | 2 | [NC State's chart](https://growforit.ces.ncsu.edu/documents/1108477/2D-Square-Foot-Gardening.pdf): 8 inches apart, 2 per square, "on trellis". |

The other 33 stay as they were:
- **Match their chart:** tomatoes 1 (UC), pole bean 8 (Washington State), peas 9 (Kentucky), squash and melons 1 per 2 squares (UC). NC State and Washington State give 8 for peas on a trellis; Kentucky's 9 is our cited source.
- **Match their inches:** berries and grapes are 12 ÷ the inches in the row, and sweet pea is the same as on the ground.
- **No source to check:** Malabar spinach, ground cherry, tomatillo, luffa, bitter melon, scarlet runner bean and yardlong bean are estimates.

## Weak spots
- **76 plants are estimates,** mostly flowers, herbs and unusual greens. They are the first to check.
- **Vines may look too big.** Row spacing includes some walking room, and in a real bed vines can trail over the edge.
- **Shrubs, berries and grapes** don't really belong in a 4-foot bed. Their numbers mostly show that they won't fit.
- **Perennials keep growing.** Rosemary is listed at 12 inches and can reach several feet.
- **Ornamentals vary by type.** One number for iris, lupine or daffodil can't suit every kind.
- **Georgia's perennial spacing is tight,** because it is meant to fill a flower bed quickly.
- **No gardener has reviewed this table.**

How much water each plant needs is in its own table: see [WATER.md](WATER.md).

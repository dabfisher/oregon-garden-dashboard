# Planting rules

How `scripts/model.py` works out planting dates for each plant and city (table `planting_windows`). Written 2026-12-23. **Danny hasn't reviewed it yet**, and it isn't expert advice.

Change this file and `model.py` together.

## Sources
- **[OSU EM 9027](https://extension.oregonstate.edu/catalog/em-9027-growing-your-own)**, Growing Your Own: planting dates for four Oregon regions, and the fall planting formula.
- **[OSU EM 9128](https://extension.oregonstate.edu/catalog/pub/em-9128-growing-vegetables-central-oregon)**, Growing Vegetables in Central Oregon: frost dates, slow growth in cool nights.
- **[OSU EM 9473](https://extension.oregonstate.edu/catalog/pub/em-9473-central-oregon-vegetable-garden-calendar)**, Central Oregon vegetable calendar.
- **[OSU PNW 548 table](https://extension.oregonstate.edu/sites/extd8/files/documents/pnw548-supplement.pdf)**, winter vegetables west of the Cascades.
- **[OSU soil temperature advice](https://extension.oregonstate.edu/news/patience-pays-when-planting-vegetables-oregon)** and **[OSU EC 1227](https://extension.oregonstate.edu/catalog/ec-1227-grow-your-own-peppers)**, peppers.
- **[OSU spring bulbs](https://extension.oregonstate.edu/news/plant-spring-blooming-bulbs-fall-years-low-maintenance-color)** and **[EM 9536](https://extension.oregonstate.edu/catalog/em-9536-tips-growing-spring-flowering-bulbs-central-oregon)**, bulbs in Central Oregon. Read through search summaries only.
- **[OSU EC 871](https://extension.oregonstate.edu/catalog/pub/ec-871-vegetable-gardening-oregon)**, repeat sowings; **[EC 1304](https://extension.oregonstate.edu/catalog/ec-1304-growing-blueberries-your-home-garden)** and **[EC 1306](https://extension.oregonstate.edu/catalog/ec-1306-growing-raspberries-your-home-garden)**, berries. Read through search summaries only.
- **University of Idaho Extension**, for Kuna only: **[BUL 965](https://www.uidaho.edu/extension/publications/bul-0965)**, Spring Vegetable Planting Guide for Idaho (dates by hardiness zone); the **[Idaho Master Gardener Handbook, chapter 21](https://content-hub.uidaho.edu/api/public/content/e756c11a516e4f969985630dd2388413?v=5dd2bc1a)**, vegetable crops; and **[Fruits, vegetables and herbs](https://www.uidaho.edu/extension/horticulture/landscapes/edible)**. Used to check the dates, not to set the rules.

"Our choice" below means no source gives the number.

## Planting patterns
`planting_pattern` in `plants.csv` picks the rules. I assigned all 284 by hand from general gardening knowledge and the tables above.

| Pattern | Plants | Windows |
|---|---|---|
| `one_window` | 99 | One, with a last planting date (tomato, pepper, winter squash, corn) |
| `repeat_sowing` | 16 | One, sown again every 2 or 4 weeks (bush bean, radish, cucumber, basil) |
| `spring_and_fall` | 53 | Two (lettuce, pea, broccoli, carrot, beet) |
| `fall_planted` | 3 | Fall, for harvest next year (garlic, shallot, fava bean) |
| `perennial` | 90 | One in spring (berries, mint, asparagus) |
| `bulb` | 23 | Cool Season bulbs in fall (tulip); Warm Season in spring (dahlia) |

**Plants that fit two patterns:**
- **Lettuce** is `spring_and_fall`, not `repeat_sowing`: heat stops it in summer in most of our cities.
- **Radish and cilantro** are `repeat_sowing`. OSU sows radish March to September without a break. Both may bolt in hot weeks, which one long window doesn't show.
- **Daikon, Black and Watermelon Radish** are `spring_and_fall`, because they're mostly grown for fall.
- **Coriander** is `spring_and_fall` though it's the same plant as cilantro, because it's grown for seed.
- **Carrot and beet** are `spring_and_fall`. OSU also repeats sowings, so within a window you can sow more than once.

## Frost dates
| City | Late spring frost | Early fall frost | Average first freeze |
|---|---|---|---|
| Astoria | Mar 19 | Nov 22 | Dec 17 |
| Bend | May 26 | Sep 27 | Oct 14 |
| Eugene | Apr 19 | Oct 27 | Nov 12 |
| Helvetia | Apr 20 | Oct 30 | Nov 20 |
| Hood River | Apr 17 | Oct 30 | Nov 16 |
| Kuna | May 3 | Oct 14 | Oct 28 |
| Medford | Apr 24 | Oct 27 | Nov 8 |
| Portland | Apr 14 | Oct 31 | Nov 26 |

- **Spring uses the safer late-frost date:** in 9 of 10 years, based on the last 30 full years, the last freeze has passed by then. An average date means frost after planting about half the time.
- **It matches OSU better.** OSU gives June 1 for Bend (also a 90% date) and about May 1 for Medford. Our 10-year averages were May 9 and April 3.
- **30 years, not 10:** a 1-in-10 date from only 10 years depends on a single year.
- **Fall uses two dates.** Frost-tender (Warm Season) crops use the early date. Cool-season crops survive a light frost, so they use the average, as OSU's formula does.
- **The margin note at the top of the page shows the same safer date**, next to a 10-year average for spring and a 30-year average for fall. The year band shades frost up to the safer spring date and from the 30-year fall average. Where more than a third of those falls had no freeze by December 31 (Astoria), the page gives the share of years instead of an average and shades nothing in fall. The planting rules still count those years as December 31. Frost-tender plants wait for the safer date, not the average. The planting rules use the same 30-year fall average.

## Rules

### 1. First day outside
Columns: `min_viable_temp_f`, `ideal_temp_min_f`, `weeks_before_frost`, `growing_season`.

The first day that passes both checks:
- **Frost:** on or after the late spring frost date, minus `weeks_before_frost` when that's positive. Warm Season plants, and any with a minimum of 45°F or higher, never go out early. Negative values are ignored, because the frost date is already the safe one.
- **Soil:** the average soil temperature reaches the midpoint of the plant's minimum and ideal, but at least 45°F and at most 60°F. OSU says about 50°F for cool-season crops and at least 60°F for warm-season ones. The midpoint is our choice: a strict 60°F would start Portland tomatoes on May 30, but OSU says May.

### 2. Indoor start
Column: `weeks_indoor_before_transplant`. That many weeks before the first day outside. Plants with 365 or more `days_to_maturity` get none, because they're bought as crowns or bare roots.

The page stops saying "Start indoors" once seedlings couldn't be ready by the last planting date. After that it says to buy a seedling.

### 3. Last good planting date
Columns: `days_to_maturity`, `growing_season`, `ideal_temp_min_f`.

Count back `days_to_maturity` plus 14 days from:
- **Warm Season:** the early fall frost, or the last day average highs reach the plant's ideal minimum, whichever is first. Tomatoes stop ripening before frost kills them.
- **Cool Season:** the average first freeze.

The 14 days are OSU's "fall factor" for slower growth in short, cool days.

**How `days_to_maturity` is counted:** from transplanting for plants started indoors, from sowing for the rest. OSU's formula works the same way. `plants.csv` doesn't say which was meant, so this is an assumption.

### 4. Repeat sowings
Column: `repeat_every_weeks`. Sow again at that interval until the last planting date: 2 weeks for beans, radish, cilantro, dill and green onion (OSU suggests 14-day intervals), and 4 weeks for cucumber, summer squash and basil, which crop for longer (our choice).

### 5. Spring and fall windows
Columns: `max_viable_temp_f`, `days_to_maturity`.
- **Spring** ends early enough to mature before average highs pass the plant's maximum.
- **At risk of heat** (`risky_from`): spring then runs on until the crop would mature as highs pass the maximum by 5°F, and those extra days are marked as a gamble. Danny asked for this on 2026-12-24, to show the risk instead of hiding the dates. The 5°F is our choice, not a published limit. It fits the guides: Kuna lettuce gets April 5 to 29, at risk from April 12. Fall dates don't change.
- **Fall** ends on the last good planting date and opens up to 8 weeks earlier (our choice), but not so early that the crop matures in the heat.
- Where summers never get too hot, the two windows meet and form one long season.
- "Fall" means planted for a fall harvest, so in Bend that planting can start in May or June.

### 6. Fall-planted crops and spring-flowering bulbs
From when soil cools to 55°F until it reaches 40°F, or December 15 at the latest. The two temperatures are our choice, set to fit OSU's dates: October to November in western Oregon, late September to November in Central Oregon.

### 7. Perennials
Eight weeks from the first day outside (our choice). OSU says to plant berries in early spring. Fall planting also works in western Oregon but isn't shown: no plant on our list clearly needs it.

### 8. No workable window
A window under 7 days is dropped. A plant with none left shows one of two messages.

**"Marginal: choose early varieties and protect"** (Astoria only, 17 plants): most tomatoes, plus all peppers, pumpkin and winter squash. Our numbers rule these out, but EM 9027 gives planting dates for them on the coast. `osu_coast_warm_crop` in `plants.csv` marks them. Danny chose this wording on 2026-12-23.

**`is_vegetable` in `plants.csv`** only drives "Select all vegetables" in the picker, not any date. It leaves out berries, melons and grapes, plus four others listed as Vegetable/Fruit: millet, quinoa, ornamental corn and sunflower (seeds). Rhubarb counts as a vegetable. These were assigned by hand.

**"Season too short or cool":**
- **Astoria (17):** melons, eggplant, okra, sweet potato, lima bean and others. EM 9027 calls those five "not suitable" on the coast.
- **Bend (9):** Sweet Potato, Habanero, Butternut Squash, Cumin, Watermelon, Honeydew, Ornamental Corn, Luffa, Bitter Melon
- **Eugene and Helvetia (4 each):** Sweet Potato, Habanero, Cumin, Luffa
- **Portland and Hood River (3 each):** Habanero, Cumin, Luffa
- **Medford (1):** Luffa
- **Kuna:** none. Its summers are long and hot enough for every warm crop on the list.

Some slow, heat-sensitive crops have only a fall window. With the "at risk" days added on 2026-12-24, that's down to romaine and iceberg lettuce in Bend, and six crops in Kuna (see the spot check).

## Spot check
OSU regions: Portland and Medford use "western valleys" (Medford can run 7-10 days earlier and later). Bend uses the Central Oregon calendar.

"Close" means the start is within about 2 weeks and the end is reasonable. OSU lists recommended months; our end date is the last day that could still work, so it often runs later.

| Plant | City | Before | Now | OSU | Match |
|---|---|---|---|---|---|
| Tomato | Portland | Apr 20 to Jul 13 | May 16 to Jul 12 | May | Start close, **end late** (a) |
| Tomato | Bend | May 17 to Aug 9 | May 26 to Jun 30 | Late May to early Jun | Start close, **end late** (a) |
| Tomato | Medford | Apr 21 to Jul 14 | May 16 to Jul 25 | Mid-May to early Jun | Start close, **end late** (a) |
| Pepper | Portland | Apr 20 to Jul 13 | May 30 to Jun 27 | May to Jun | Close |
| Pepper | Bend | May 17 to Aug 9 | Jun 2 to Jun 13 | Mid-May to mid-Jun | Close |
| Pepper | Medford | Apr 21 to Jul 14 | May 29 to Jul 7 | Mid-May to early Jun | Close, **end late** (a) |
| Broccoli | Portland | Mar 27 to Aug 4 | Mar 15 to Aug 24 (two windows that meet) | Mar to Aug | Close |
| Broccoli | Bend | May 17 to Jul 27 | Apr 20 to Jul 12 (two that meet) | Apr, May, Aug | **No August** (b) |
| Broccoli | Medford | Apr 15 to Jul 8 | Mar 20 to Apr 21; Jun 12 to Aug 6 | Mar to Aug | **Gap** (c) |
| Lettuce | Portland | Mar 27 to Aug 4 | Mar 17 to May 9; Jul 30 to Sep 23 | Apr to Aug | **Gap, end late** (c) |
| Lettuce | Bend | May 17 to Jul 27 | Apr 28 to May 11; Jul 20 to Aug 11 | Apr to May | Close, **extra fall window** (d) |
| Lettuce | Medford | Apr 15 to Jul 8 | Mar 27 to Apr 26; Aug 11 to Sep 5 | Apr to Aug | **Gap** (c) |
| Pea | Portland | Mar 27 to Aug 4 | Mar 15 to May 15; Jul 20 to Sep 13 | Feb to May | **Starts late, extra fall window** (d, e) |
| Pea | Bend | May 17 to Jul 27 | Apr 20 to May 11; Jun 19 to Aug 1 | Mid-Apr to May | Close, **extra fall window** (d) |
| Pea | Medford | Apr 15 to Jul 8 | Mar 20 to Apr 28; Jul 16 to Aug 26 | Mid-Feb; midsummer for fall | **Starts late** (e) |
| Carrot | Portland | Mar 27 to Aug 4 | Mar 17 to Sep 3 (two windows that meet) | Mar to Jul 15 | **Ends 7 weeks late** (f) |
| Carrot | Bend | May 17 to Jul 27 | Apr 28 to Jul 22 (two that meet) | Mid-Apr to May, Aug to Sep | **Different later dates** (b) |
| Carrot | Medford | Apr 15 to Jul 8 | Mar 27 to May 1; Jun 22 to Aug 16 | Mar to Jul 25 | **Gap, ends 3 weeks late** (c, f) |
| Garlic | Portland | Mar 27 to Aug 4 | Oct 16 to Dec 15 | Sep to early Nov (EM 9027: to Feb) | Starts late, ends late (g) |
| Garlic | Bend | May 17 to Jul 27 | Oct 4 to Nov 9 | Mid-Oct to Nov | Close |
| Garlic | Medford | Apr 15 to Jul 8 | Oct 19 to Dec 14 | Sep to early Nov (EM 9027: to Feb) | Starts late, ends late (g) |
| Basil | Portland | Mar 30 to May 31 | May 16 to Aug 26 | No date; soil 60°F+ | Start about 2 weeks before 60°F soil |
| Basil | Bend | May 17 to Jul 18 | May 26 to Aug 14 | No date; soil 60°F+ | Close |
| Basil | Medford | Apr 15 to Jun 16 | May 16 to Sep 8 | No date; soil 60°F+ | Start about 2 weeks before 60°F soil |

**Why they differ**
- **(a)** OSU gives the best time; ours is the last date that could still ripen. Late plantings will give a smaller crop.
- **(b)** OSU's August plantings in Bend must mature after the first light freezes, or use protection. Our rule wants them mature by the average first freeze.
- **(c)** Our heat rule stops sowing in early summer. OSU doesn't, probably because gardeners use bolt-resistant varieties, shade and water.
- **(d)** Our fall window comes from OSU's formula, but its table lists none for this crop and area. Treat it as possible, not recommended.
- **(e)** We wait for 45°F soil. OSU allows peas in cold February soil.
- **(f)** **Biggest vegetable mismatch.** The formula says there's time, but growth slows more in fall than 14 days allows for. PNW 548 also stops at July for winter carrots.
- **(g)** We wait for soil to cool to 55°F. OSU allows September.

**Biggest mismatch overall, outside the 24 rows: tomatoes in Astoria.** We find no workable window; OSU lists May to June for the coast. The page says "Marginal" (rule 8). Our soil data only reaches 57.5°F there on June 18, too late for a 75-day tomato. OSU also says coastal air and soil may be too cool for warm crops, so varieties and protection matter. Cherry Tomato does get a window.

### Helvetia and Kuna (added 2026-12-24)
In both spot checks, spring dates are the safe days only. Cool-season crops can also be planted after them "at risk of heat" (rule 5), which closes part of the gap in (c).

Helvetia is compared with OSU's "western valleys, Portland to Roseburg", as Portland is. Kuna is compared with BUL 965's zone 7 column: the USDA map puts its ZIP code, 83634, in zone 7a. BUL 965 says its dates can be off by 1 to 3 weeks either way. Its dates cover spring only, but it says cool-season crops can be planted again in fall.

| Plant | City | Now | Extension guide | Match |
|---|---|---|---|---|
| Tomato | Helvetia | May 23 to Jul 11 | May | Start close, **end late** (a) |
| Pepper | Helvetia | Jun 1 to Jun 25 | May to Jun | Close |
| Lettuce | Helvetia | Mar 23 to May 14; Jul 24 to Sep 17 | Apr to Aug (leaf) | **Gap, end late** (c) |
| Pea | Helvetia | Mar 20 to May 21; Jul 14 to Sep 7 | Feb to May | **Starts late, extra fall window** (d, e) |
| Garlic | Helvetia | Oct 12 to Dec 8 | Sep to Feb | Starts late, inside the range (g) |
| Onion | Helvetia | Mar 23 to Jul 29 | Mar to May | Start close, **ends 2 months late** (h) |
| Tomato | Kuna | May 4 to Jul 17 | May 8 to 29 | Start close, **end late** (a) |
| Pepper | Kuna | May 11 to Jul 1 | May 15 to Jun 5 | Start close, **end late** (a) |
| Lettuce | Kuna | Apr 5 to 11, at risk to Apr 29; Jul 30 to Aug 25 | Apr 17 to May 15, as transplants; a second planting in fall | Close for seed, **mostly at risk** (i) |
| Pea | Kuna | Mar 30 to Apr 19; Jul 13 to Aug 15 | Mar 20 to Apr 10; again in fall, no dates | Close |
| Garlic | Kuna | Oct 17 to Nov 18 | "In fall", no dates | Agrees |
| Onion | Kuna | Apr 5 to Jul 6 | Apr 3 to 24 | Start close, **ends 10 weeks late** (h) |

- **(h)** Onions need long spring days to make bulbs, and our rules only count days to maturity. The same is true in every city.
- **(i)** Our lettuce needs to mature before average highs pass 75°F, and Kuna passes that on May 31. That leaves only April 5 to 11 to sow it safely, so until 2026-12-24 it had no spring window at all. Rule 5 now adds April 12 to 29 as "at risk of heat". The Idaho dates are for transplants, which go out later than seed. The handbook also tells gardeners to pick heat-resistant varieties. Six slow crops still get only a fall window in Kuna: romaine and iceberg lettuce, endive, escarole, frisee and radicchio.

## Missing data
Columns that would replace a guess:
- **Minimum soil temperature** for each plant. We estimate it from air temperatures.
- **Frost hardiness**, so hardy fall crops could run past the first freeze.
- **What `days_to_maturity` counts from**, and the real figure for perennials.
- **Bulb planting season.** We use `growing_season`.
- **Day-length needs.** Onions need long spring days, so our late planting dates for them are too late. OSU says March to May in western valleys.

## Data problems in `plants.csv`
- **Fixed:** Crocosmia was Cool Season, but its variety Crocosmia Lucifer was Warm Season. Both are now Warm Season, so they're planted in spring.
- **Worked around:** 55 Warm Season plants, including melons, squash and beans, are listed as going out 1 or 2 weeks before the last frost. Rule 1 overrides it.

## For Danny to check: 20 random plants
| ID | Plant | Pattern |
|---|---|---|
| 4 | Cucumber | `repeat_sowing` |
| 21 | Sweet Potato | `one_window` |
| 27 | Dill | `repeat_sowing` |
| 42 | Butternut Squash | `one_window` |
| 57 | Arugula | `spring_and_fall` |
| 71 | Chive | `perennial` |
| 81 | Winter Savory | `perennial` |
| 87 | Catnip | `perennial` |
| 96 | Coriander | `spring_and_fall` |
| 122 | Everbearing Strawberry | `perennial` |
| 137 | Viola | `spring_and_fall` |
| 172 | Russian Sage | `perennial` |
| 174 | Penstemon | `perennial` |
| 192 | Camassia | `bulb` |
| 195 | Freesia | `bulb` |
| 217 | Mustard Greens | `spring_and_fall` |
| 232 | Tulsi | `one_window` |
| 238 | Peppermint | `perennial` |
| 258 | Nantes Carrot | `spring_and_fall` |
| 284 | Yardlong Bean | `one_window` |

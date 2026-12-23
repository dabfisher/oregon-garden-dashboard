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

"Our choice" below means no source gives the number.

## Planting patterns
`planting_pattern` in `plants.csv` picks the rules. I assigned all 284 by hand from general gardening knowledge and the tables above.

| Pattern | Plants | Windows |
|---|---|---|
| `one_window` | 105 | One, with a last planting date (tomato, pepper, squash) |
| `repeat_sowing` | 18 | One, sown again every 2 weeks (carrot, beet, bush bean) |
| `spring_and_fall` | 45 | Two (lettuce, pea, broccoli, kale) |
| `fall_planted` | 3 | Fall, for harvest next year (garlic, shallot, fava bean) |
| `perennial` | 90 | One in spring (berries, mint, asparagus) |
| `ornamental_bulb` | 23 | Cool Season bulbs in fall (tulip); Warm Season in spring (dahlia) |

## Frost dates
| City | Late spring frost | Early fall frost | Average first freeze |
|---|---|---|---|
| Astoria | Mar 19 | Nov 22 | Dec 17 |
| Bend | May 26 | Sep 27 | Oct 14 |
| Eugene | Apr 19 | Oct 27 | Nov 12 |
| Hood River | Apr 17 | Oct 30 | Nov 16 |
| Medford | Apr 24 | Oct 27 | Nov 8 |
| Portland | Apr 14 | Oct 31 | Nov 26 |

- **Spring uses the safer late-frost date:** in 9 of the last 30 full years out of 10, the last freeze has passed by then. An average date means frost after planting about half the time.
- **It matches OSU better.** OSU gives June 1 for Bend (also a 90% date) and about May 1 for Medford. Our 10-year averages were May 9 and April 3.
- **30 years, not 10:** a 1-in-10 date from only 10 years depends on a single year.
- **Fall uses two dates.** Frost-tender (Warm Season) crops use the early date. Cool-season crops survive a light frost, so they use the average, as OSU's formula does.
- The page's "Average Last Freeze" card still shows the all-time average. Changing it is a separate roadmap item.

## Rules

### 1. First day outside
Columns: `min_viable_temp_f`, `ideal_temp_min_f`, `weeks_before_frost`, `direct_sow`.

The first day that passes both checks:
- **Frost:** on or after the late spring frost date, minus `weeks_before_frost` when that's positive. Frost-tender transplants (minimum 45°F or higher) never go out early. Negative values are ignored, because the frost date is already the safe one.
- **Soil:** the average soil temperature reaches the midpoint of the plant's minimum and ideal, but at least 45°F and at most 60°F. OSU says about 50°F for cool-season crops and at least 60°F for warm-season ones. The midpoint is our choice: a strict 60°F would start Portland tomatoes on May 30, but OSU says May.

### 2. Indoor start
Column: `weeks_indoor_before_transplant`. That many weeks before the first day outside. Plants with 365 or more `days_to_maturity` get none, because they're bought as crowns or bare roots.

### 3. Last good planting date
Columns: `days_to_maturity`, `growing_season`, `ideal_temp_min_f`.

Count back `days_to_maturity` plus 14 days from:
- **Warm Season:** the early fall frost, or the last day average highs reach the plant's ideal minimum, whichever is first. Tomatoes stop ripening before frost kills them.
- **Cool Season:** the average first freeze.

The 14 days are OSU's "fall factor" for slower growth in short, cool days.

**How `days_to_maturity` is counted:** from transplanting for plants started indoors, from sowing for the rest. OSU's formula works the same way. `plants.csv` doesn't say which was meant, so this is an assumption.

### 4. Repeat sowings
Every 2 weeks until the last planting date. OSU suggests 14-day intervals.

### 5. Spring and fall windows
Column: `max_viable_temp_f`.
- **Spring** ends early enough to mature before average highs pass the plant's maximum.
- **Fall** ends on the last good planting date and opens up to 8 weeks earlier (our choice), but not so early that the crop matures in the heat.
- Where summers never get too hot, the two windows meet and form one long season.
- "Fall" means planted for a fall harvest, so in Bend that planting can start in May or June.

### 6. Fall-planted crops and spring-flowering bulbs
From when soil cools to 55°F until it reaches 40°F, or December 15 at the latest. The two temperatures are our choice, set to fit OSU's dates: October to November in western Oregon, late September to November in Central Oregon.

### 7. Perennials
Eight weeks from the first day outside (our choice). OSU says to plant berries in early spring. Fall planting also works in western Oregon but isn't shown.

### 8. No workable window
A window under 7 days is dropped. A plant with none left shows one of two messages.

**"Marginal: choose early varieties and protect"** (Astoria only, 17 plants): most tomatoes, plus all peppers, pumpkin and winter squash. Our numbers rule these out, but EM 9027 gives planting dates for them on the coast. `osu_coast_warm_crop` in `plants.csv` marks them. Danny chose this wording on 2026-12-23.

**"Season too short or cool":**
- **Astoria (17):** melons, eggplant, okra, sweet potato, lima bean and others. EM 9027 calls those five "not suitable" on the coast.
- **Bend (8):** Sweet Potato, Habanero, Butternut Squash, Cumin, Watermelon, Honeydew, Luffa, Bitter Melon
- **Eugene (4):** Sweet Potato, Habanero, Cumin, Luffa
- **Portland and Hood River (3 each):** Habanero, Cumin, Luffa
- **Medford (1):** Luffa

Some long or heat-sensitive crops, such as endive, have only a fall window in Bend, Hood River or Medford.

## Spot check
OSU regions: Portland and Medford use "western valleys" (Medford can run 7-10 days earlier and later). Bend uses the Central Oregon calendar.

"Close" means the start is within about 2 weeks and the end is reasonable. OSU lists recommended months; our end date is the last day that could still work, so it often runs later.

| Plant | City | Before | Now | OSU | Match |
|---|---|---|---|---|---|
| Tomato | Portland | Apr 20 to Jul 13 | May 17 to Jul 13 | May | Start close, **end late** (a) |
| Tomato | Bend | May 17 to Aug 9 | May 28 to Jun 30 | Late May to early Jun | Start close, **end late** (a) |
| Tomato | Medford | Apr 21 to Jul 14 | May 17 to Jul 25 | Mid-May to early Jun | Start close, **end late** (a) |
| Pepper | Portland | Apr 20 to Jul 13 | May 30 to Jun 27 | May to Jun | Close |
| Pepper | Bend | May 17 to Aug 9 | Jun 2 to Jun 13 | Mid-May to mid-Jun | Close |
| Pepper | Medford | Apr 21 to Jul 14 | May 29 to Jul 8 | Mid-May to early Jun | Close, **end late** (a) |
| Broccoli | Portland | Mar 27 to Aug 4 | Mar 16 to Aug 24 (two windows that meet) | Mar to Aug | Close |
| Broccoli | Bend | May 17 to Jul 27 | Apr 20 to Jul 12 (two that meet) | Apr, May, Aug | **No August** (b) |
| Broccoli | Medford | Apr 15 to Jul 8 | Mar 20 to Apr 21; Jun 12 to Aug 6 | Mar to Aug | **Gap** (c) |
| Lettuce | Portland | Mar 27 to Aug 4 | Mar 17 to May 10; Jul 30 to Sep 23 | Apr to Aug | **Gap, end late** (c) |
| Lettuce | Bend | May 17 to Jul 27 | Apr 28 to May 11; Jul 20 to Aug 11 | Apr to May | Close, **extra fall window** (d) |
| Lettuce | Medford | Apr 15 to Jul 8 | Mar 27 to Apr 26; Aug 11 to Sep 5 | Apr to Aug | **Gap** (c) |
| Pea | Portland | Mar 27 to Aug 4 | Mar 16 to May 15; Jul 20 to Sep 13 | Feb to May | **Starts late, extra fall window** (d, e) |
| Pea | Bend | May 17 to Jul 27 | Apr 20 to May 12; Jun 19 to Aug 1 | Mid-Apr to May | Close, **extra fall window** (d) |
| Pea | Medford | Apr 15 to Jul 8 | Mar 20 to Apr 28; Jul 16 to Aug 26 | Mid-Feb; midsummer for fall | **Starts late** (e) |
| Carrot | Portland | Mar 27 to Aug 4 | Mar 17 to Sep 3 | Mar to Jul 15 | **Ends 7 weeks late** (f) |
| Carrot | Bend | May 17 to Jul 27 | Apr 28 to Jul 22 | Mid-Apr to May, Aug to Sep | **Different later dates** (b) |
| Carrot | Medford | Apr 15 to Jul 8 | Mar 27 to Aug 16 | Mar to Jul 25 | **Ends 3 weeks late** (f) |
| Garlic | Portland | Mar 27 to Aug 4 | Oct 16 to Dec 15 | Sep to early Nov (EM 9027: to Feb) | Starts late, ends late (g) |
| Garlic | Bend | May 17 to Jul 27 | Oct 5 to Nov 10 | Mid-Oct to Nov | Close |
| Garlic | Medford | Apr 15 to Jul 8 | Oct 19 to Dec 14 | Sep to early Nov (EM 9027: to Feb) | Starts late, ends late (g) |
| Basil | Portland | Mar 30 to May 31 | May 17 to Aug 27 | No date; soil 60°F+ | Start about 2 weeks before 60°F soil |
| Basil | Bend | May 17 to Jul 18 | May 28 to Aug 14 | No date; soil 60°F+ | Close |
| Basil | Medford | Apr 15 to Jun 16 | May 17 to Sep 8 | No date; soil 60°F+ | Start about 2 weeks before 60°F soil |

**Why they differ**
- **(a)** OSU gives the best time; ours is the last date that could still ripen. Late plantings will give a smaller crop.
- **(b)** OSU's August plantings in Bend must mature after the first light freezes, or use protection. Our rule wants them mature by the average first freeze.
- **(c)** Our heat rule stops sowing in early summer. OSU doesn't, probably because gardeners use bolt-resistant varieties, shade and water.
- **(d)** Our fall window comes from OSU's formula, but its table lists none for this crop and area. Treat it as possible, not recommended.
- **(e)** We wait for 45°F soil. OSU allows peas in cold February soil.
- **(f)** **Biggest vegetable mismatch.** The formula says there's time, but growth slows more in fall than 14 days allows for. PNW 548 also stops at July for winter carrots.
- **(g)** We wait for soil to cool to 55°F. OSU allows September.

**Biggest mismatch overall, outside the 24 rows: tomatoes in Astoria.** We find no workable window; OSU lists May to June for the coast. The page says "Marginal" (rule 8). Our soil data only reaches 57.5°F there on June 18, too late for a 75-day tomato. OSU also says coastal air and soil may be too cool for warm crops, so varieties and protection matter. Cherry Tomato does get a window.

## Missing data
Columns that would replace a guess:
- **Minimum soil temperature** for each plant. We estimate it from air temperatures.
- **Frost hardiness**, so hardy fall crops could run past the first freeze.
- **What `days_to_maturity` counts from**, and the real figure for perennials.
- **Repeat interval**, instead of 2 weeks for everything.
- **Bulb planting season.** We use `growing_season`.
- **Day-length needs.** Onions need long spring days, so our late planting dates for them are too late. OSU says March to May in western valleys.

## Data problems in `plants.csv`
- **Fixed:** Crocosmia was Cool Season, but its variety Crocosmia Lucifer was Warm Season. Both are now Warm Season, so they're planted in spring.
- **Worked around:** Watermelon, Cantaloupe and Honeydew are listed as going out a week before the last frost. Rule 1 overrides it.

## For Danny to check: 20 random plants
| ID | Plant | Pattern |
|---|---|---|
| 4 | Cucumber | `one_window` |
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
| 192 | Camassia | `ornamental_bulb` |
| 195 | Freesia | `ornamental_bulb` |
| 217 | Mustard Greens | `spring_and_fall` |
| 232 | Tulsi | `one_window` |
| 238 | Peppermint | `perennial` |
| 258 | Nantes Carrot | `repeat_sowing` |
| 284 | Yardlong Bean | `one_window` |

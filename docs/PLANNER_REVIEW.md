# Planner and saving: review

For Danny, 2026-12-23. Two pull requests: #17 (tabs, saving, shared links) and #18 (the planner). The target was the Planner picture in your zip, "D. Planner tab (v1) + save". `docs/design/planner.html` didn't exist. I left the zip where it was and didn't commit it.

## Check it in 5 minutes
On https://oregon-garden-dashboard.onrender.com:

1. **Pick a city and three plants** on This week, then close the browser tab. Open the site again: they should still be there.
2. **Open Planner.** Your three plants are in the bed. Change the size and a count. The sentence, the drawing and the list should agree.
3. **Make it too full:** set a tomato's count to 12. The sentence turns ochre and says by how much, and the reason is under the bed.
4. **Click "Copy link to this plan"** and open it in a private window. You should see the same city, plants and bed.
5. **On your phone:** open the link. On an iPhone, tap Share, then "Add to Home Screen". On Android, use the browser menu.
6. **Click "Start over"** when you're done. It asks first.

## Pictures
| | Desktop | Phone |
|---|---|---|
| Planner with the 20 starter plants | [picture](images/planner/starter-desktop.png) | [picture](images/planner/starter-phone.png) |
| A bed that fits, as in your design | [picture](images/planner/fits-desktop.png) | [picture](images/planner/fits-phone.png) |
| An over-full bed | [picture](images/planner/over-desktop.png) | [picture](images/planner/over-phone.png) |
| A shared link opened fresh | [picture](images/planner/link-desktop.png) | [picture](images/planner/link-phone.png) |

## How it works
- **Saving** is in the browser, with no account. The browser sends the saved plan to the server when a page opens, and the server builds the page from it. So a default can't be saved over your plan while the page loads.
- **A link** holds everything: `?city=bend&plants=1,2,14&bed=4x8&n=1:2`. The part after `?` disappears once it's read. Otherwise reloading or bookmarking would bring the old plan back over later changes.
- **The layout** puts tall plants on the north rows, then bigger plants before smaller ones, each in the first free place. If something is left out but there are enough squares, it tries three other orders before giving up.

## Where it differs from the picture or your brief
- **The date stays at the top.** Your picture leaves it out, but the dates on This week depend on it.
- **Numbers on small squares.** A name won't fit in one square on a phone, so the block shows the plant's number in the list.
- **Tall plants don't always get the north edge.** If the bed only works another way, fitting everything wins.
- **Tall plants** aren't only those with `needs_support`. Corn, sunflowers and a few others are listed in `planner.py`, because `plants.csv` has no height column and you asked for no new columns.
- **"In this bed" is in alphabetical order,** except that a plant you add goes at the end until you reopen the page.
- **Dots on the ruler:** two dates a day apart become one longer dot.
- **The arrow beside the city** was already live from #16.

## Not sure about
- **The first thing people see is "over by 15 squares".** The 20 starter plants need 47 squares and a 4 by 8 bed has 32. It's true, but a gentler start might be a smaller starter bed.
- **Opening someone's link replaces your saved plan,** as you asked. The page says so, but there's no way back. "Go back to my own plan" is in the Parking lot.
- **Where `square_feet_needed` came from.** The page says "this site's plant list". I found no source for the numbers in the repo. One square is the minimum, so a single carrot takes a whole square.
- **To take a plant out of the bed,** set its count to 0, or unpick it on This week.
- **Safari can clear saved data** after about a week without a visit, and an iPhone home screen app keeps its own copy. "How this works" says to keep the link.

## Tests
294 checks pass and 2 are skipped by design. A real browser saves a plan, reopens it, changes it with a second tab open, adds a plant and types a count straight after. I also typed quickly in Edge 63 times with no mismatch, and repeated it with server replies delayed by up to 2 seconds.

## What the reviewers found
### Tabs, saving and links (8 findings, all fixed)
| # | Finding | Fix |
|---|---|---|
| 1 | **A second open tab saved its old plan over a newer one,** and brought back a plan after "Start over" | The other tab reloads as soon as the plan changes |
| 2 | Opening a link replaced a saved plan without saying so | The page says so |
| 3 | No test would have noticed if saving stopped working | A real browser now saves, reopens and changes a plan |
| 4 | "Copy link" lost the keyboard's place and wasn't announced | Works from the keyboard and is announced |
| 5 | With saving blocked, "Start over" did nothing and the page still said "Saved" | Both fixed |
| 6 | "They'll be here next time" promised too much | Reworded |
| 7 | If the server failed, the page was blank | It shows the heading and says to reload |
| 8 | Both tabs had the same browser title | The Planner has its own |

### The planner
9 findings, all fixed, with two limits noted below.

| # | Finding | Fix |
|---|---|---|
| 1 | **Typing while an added plant loaded could leave the drawing wrong** | Rows are added in the browser, not by the server |
| 2 | **A count typed at that moment was lost,** and so was the cursor | Same fix |
| 3 | **Typing 150 saved 0** and said everything fit | It keeps the last good count and says so |
| 4 | Plants that fit were refused | Other layouts are tried first |
| 5 | "Over by 4" while 14 squares were free made no sense | It says both, and says when a bed is too narrow |
| 6 | Big beds on a phone were mostly unlabeled | A list by row, under the drawing |
| 7 | Corn could end up south of squash and shade it | The tallest plants go first, and the wording promises less |
| 8 | Screen reader wording, a faint focus mark, no hint on removing a plant | Fixed |
| 9 | The tests missed all of this | Tests added |

- **Limit:** four orders aren't every order, so a tight bed can still be refused when a cleverer layout exists. The page then says "this layout has no room", not that it can't be done.
- **Limit:** clearing a box right after typing something unusable, such as -3, keeps the last good count instead of 0. The page says which count it kept.

**Fixing these turned up one more, in saving:** opening a tab saved the plan it had just read, which could overwrite a newer one and reload the other tab while you typed. Now a page saves only after a change, or when it was opened from a link.

---

# Spacing data: review

Pull request 1 of 3, 2026-12-23. The page doesn't change yet; the planner starts using these numbers in the next one.

`data/plant_spacing.csv` gives every plant a count per square foot, with its source. 93 come straight from a chart, 115 are worked out from published inches, and 76 are estimates. [SPACING.md](SPACING.md) explains the rules and weak spots.

## Check it in 5 minutes
1. Run `python scripts/check_spacing.py`. It should say "no problems" and list the 20 biggest changes.
2. Open [data/plant_spacing.csv](../data/plant_spacing.csv) and pick three plants you know. Click each `source_url` and find the number.
3. Filter `confidence` to "estimated" and skim the notes. Those 76 are the ones to doubt.

## Biggest changes
| Plants | Before | Now |
|---|---|---|
| Carrots, radishes, arugula, parsnips, green onions | 1 to a square | 16 to a square |
| Beans, beets, spinach, garlic, onions | 1 to a square | 9 to a square |
| Lettuce, basil, chard, corn | 1 (chard 2 squares each) | 4 to a square |
| Broccoli, cabbage, cauliflower, eggplant | 4 squares each | 1 square each |
| Cucumber | 9 squares each | about 2 on the ground, 1 on a trellis |

## Not sure about
- **Potatoes** are 1 to a square, but UC's chart says 4.
- **Squash and melons on a trellis** use the charts' 1 per 2 squares, but no chart says it means a trellis. That's our reading.
- **A vine's space comes from farm-style rows,** as you asked, so it may look too big in a bed.

## What the reviewer found
It compared every row with its source. No numbers or links were invented. Fixed:
- Plain peas used a count that Kentucky gives only with a trellis. They now cite Wisconsin, and pole beans cite Washington State.
- Five "estimates" were listed in sources I already had, such as canna (3 feet, not 18 inches) and celeriac.
- Iceberg lettuce had leaf lettuce's inches, and daffodils skipped the source used for other bulbs.
- The checks missed made-up errors, such as lavender at 4 to a square. They now recompute every derived count from its inches and allow each source only one address.
- `SPACING.md` now lists every place where I didn't follow the source order.

A wrong count copied from a chart can still slip through unless it's one of the 14 plants the tests check by name.

---

# Grow up: review

Pull request 2 of 3, 2026-12-23. The planner now uses the sourced spacing, and "Grow up" puts climbers on a trellis, or on their own stakes and cages.

| | Desktop | Phone |
|---|---|---|
| Starter plants, Grow out | [picture](images/grow-up/out-desktop.png) | [picture](images/grow-up/out-phone.png) |
| Starter plants, Grow up | [picture](images/grow-up/up-desktop.png) | [picture](images/grow-up/up-phone.png) |
| Vines, Grow out | [picture](images/grow-up/vines-out-desktop.png) | [picture](images/grow-up/vines-out-phone.png) |
| The same plants, on a trellis | [picture](images/grow-up/vines-up-desktop.png) | [picture](images/grow-up/vines-up-phone.png) |
| Free-standing, with 10 tomatoes | [picture](images/grow-up/free-desktop.png) | [picture](images/grow-up/free-phone.png) |

## Check it in 5 minutes
1. Run the app and open `/planner`. The 20 starter plants fit, with 1 square free. Before, they were over by 15.
*Since the Polish changes below, step 1 shows 18 starter plants, step 2 has 6 squares free, and the trellis line is ink.*

2. Click "Grow up: on a trellis". Cucumber, tomato and pea move to the north row under a green line, and 7 squares are free. The counts don't change.
3. Change carrots to 40. They take 3 squares, marked 16, 16 and 8.
4. Set carrots back to 16 and tomato to 10. The page says the trellis is full. Click "Grow up: free-standing": all 10 fit, and the green line goes.
5. Reload: the mode is still "Grow up: free-standing". Copy the link and open it in a private window: the same bed appears.

## How it works
- **A count is now plants, not squares.** Each plant starts with enough to fill its space once, such as 16 carrots or 1 tomato.
- **A plan saved before this change reads differently.** "Carrot 3" used to mean 3 squares and now means 3 carrots. The planner had been live for a few hours, so I didn't convert old plans.
- **Part of a square takes a whole one,** and a big plant takes a near-square block: a cucumber on the ground needs 2.25 squares, so it gets 2 by 2.
- **On a trellis, a plant takes one row only.** The trellis is as long as the bed, and extra climbers are left out and named.

## Not sure about
- **Free-standing applies to every climber in the bed.** You can't put cucumbers on the trellis and stake the tomatoes in the same plan.
- **Sweet corn starts as one square of 4.** It pollinates better in a bigger block, and the planner doesn't say so.
- **On a phone, small squares show a number and not the count.** The list below has it.
- **The CSV export's "Sq Ft"** now uses the new spacing too: one plant's space, grown out, before rounding up to whole squares.

## What the reviewer found
It laid out 6,000 random beds in both modes and found no overlaps, lost plants or wrong totals. Fixed:
- With a full trellis, the page could say plants were "not in the right shape". It now names each limit: the trellis, the bed's size, or the space left.
- "This bed is too small" also appeared when only the trellis was too short.
- Opening a page could save the plan again if a saved count matched the plant's starting count.
- The speed test now covers Grow up, and two claims in this review were wrong.

---

# Dark mode: review

Pull request 3 of 3, 2026-12-23. The light theme's colors are the same as before; phone tabs are 1px smaller, to fit the theme beside them.

| | Desktop | Phone |
|---|---|---|
| This week | [picture](images/dark/week-dark-desktop.png) | [picture](images/dark/week-dark-phone.png) |
| Planner, Grow up | [picture](images/dark/planner-dark-desktop.png) | [picture](images/dark/planner-dark-phone.png) |

## Check it in 5 minutes
1. Run the app. The page matches your device, and "Auto" is underlined at the top right.
2. Click "Dark". Everything changes at once: scroll to the plant picker and the two charts at the bottom.
3. Reload. It stays dark, with no white flash. "How this works" and the Planner are dark too.
4. Open a second tab and click "Light" there. The first tab follows without reloading.
5. Click "Auto", then switch your device between light and dark. The page follows.

## How it works
- **Colors are written once,** in `theme.py`, as a light and a dark set of CSS variables. A test fails if the Python or CSS uses any other color. The home screen file and the icons have to hold their own copies, which are checked too.
- **No flash:** a short script at the top of the page reads the saved choice before anything is drawn.
- **Contrast:** a test checks each text color on the backgrounds it's used on, in both themes. That list is kept by hand, so a new pairing has to be added to it. I also measured all the text on the open pages in Edge, and nothing was under 4.5 to 1.
- **A shared link doesn't carry the theme.** It's saved with your plan, but the person opening a link keeps their own.

## A bug this turned up
The new browser test failed because a second open tab put an old plan back over a newer one. Dash's own saving component keeps a copy and rewrites it when the page redraws. The page now writes the plan itself, and only when it changes: 6 of 6 runs lost work before, 0 of 6 after. The live site still has the bug until this is merged, though it should be rarer there.

## Limits
- **The home screen icon stays light.** Phones copy it when the site is added, and a website can't change it later. The browser tab's icon does switch.
- **On phones narrower than 360px** the theme moves to its own line.
- **Printing in dark mode** would print a dark page, if the browser prints backgrounds.

## What the reviewer found
Dark mode worked in every part of the page it tried. Fixed:
- If the saved plan was corrupted, an old tab could still win over a newer one.
- On tablets, the theme dropped to a line of its own.
- The tests missed several deliberate breaks, such as charts that didn't switch, a saved theme ignored on load, and named colors. They now check the colors actually drawn, and I repeated those three breaks to confirm they fail.

---

# Polish: review

One pull request, 2026-12-23: seven fixes to the live site.

| | Desktop | Phone |
|---|---|---|
| The starter bed | [picture](images/polish/starter-desktop.png) | [picture](images/polish/starter-phone.png) |
| Too many tomatoes for the trellis | [picture](images/polish/trellis-desktop.png) | [picture](images/polish/trellis-phone.png) |
| Corn in a bed too narrow for it | [picture](images/polish/corn-narrow-desktop.png) | [picture](images/polish/corn-narrow-phone.png) |
| A link from before the spacing change | [picture](images/polish/old-link-desktop.png) | [picture](images/polish/old-link-phone.png) |
| Scrolled to the end of a long list | [picture](images/polish/bed-in-view-desktop.png) | stacked, as before |

## Check it in 5 minutes
1. Open the Planner in a private window. 18 starter plants fit exactly, and corn is a 2 by 2 block.
2. Scroll down the list. The bed stays beside it.
3. Click "Grow up: on a trellis". It turns bold, not blue. Set tomato to 10: the page says how many fit on the trellis and how many don't.
4. Make the bed 1 by 8. The page says corn needs a block at least 2 by 2 feet.
5. Add `?city=bend&plants=1,11&bed=4x8&n=1:2,11:3` to the Planner's address. Carrots go back to 16, and a line at the top says why.
6. Open it on your phone. Nobody has done that yet.

## What changed
1. **Messages** count what was planted: "8 of 10 tomatoes fit on the trellis; 2 don't". The same goes for a plant that partly fits elsewhere in the bed.
2. **Cucumber** is 2 to a square on a trellis, from NC State's chart. The other 33 trellis counts were checked and stay: [SPACING.md](SPACING.md).
3. **Corn** takes at least 4 squares side by side, in a block at least 2 deep and close to square. So does any plant whose note in `plant_spacing.csv` says "so it pollinates".
4. **Blue** is only for frost and freezing nights. Focus rings, hovers, rain bars, the watering date and the chart's "Low" line were blue too, and are ink or gray now. **Green** is only for plants, so the trellis line and the picker's checkboxes are ink.
5. **The bed stays in view** beside the list on wide screens. A bed taller than the window rests on its bottom edge, so its south rows can be seen.
6. **Saved plans and links have a version.** Older counts are reset, once, with a note.
7. **The browser tests** run in Firefox and WebKit too, with a new one for a desktop window.

## Not sure about
- **Rain bars in ink.** They were blue on purpose, for rain. You asked for no blue except frost, so I changed them. It's one line in `almanac.css` to undo.
- **Links made earlier today,** after the spacing change but before this, can't be told from older ones if they grow out and have their own counts. Those counts are reset too.
- **The starter bed leaves out garlic and spinach.** I chose them because they share the least of the season with the rest.

## What the reviewer found
It laid out about 67,000 random beds and found no overlaps, lost plants or wrong totals. Fixed:
- **Corn was refused squares it could have had,** in square beds: 28 corn in a 3 by 3 bed planted only 24. It now fills any bed it's alone in, and a test tries every size up to 8 by 8.
- "The trellis is full" could be said with a foot still free. It now says there's no room left on it for that plant.
- The note about counts could appear when the only counts were for plants that no longer exist.
- Two lines in this document were out of date or overstated.

## Added on December 24
- **No accent color on words,** in light or dark: blue words in a sentence looked like links. The frost phrase is in italics, freezing lows are shaded, and "Your picks fit" is gray. Light pictures: Portland ([desktop](images/polish/week-portland-desktop.png), [phone](images/polish/week-portland-phone.png)) and Astoria ([desktop](images/polish/week-astoria-desktop.png), [phone](images/polish/week-astoria-phone.png)). Dark pictures: [This week](images/dark/week-dark-desktop.png) ([phone](images/dark/week-dark-phone.png)) and [Planner](images/dark/planner-dark-desktop.png) ([phone](images/dark/planner-dark-phone.png)).
- **The fall freeze in Astoria.** 14 of its last 30 falls had no freeze by December 31, so an average date meant little. The page says "about half", and the year has no fall shading there.
- **Rain and frost notes:** the briefing and the rain chart cover the same five weeks, and the frost note names its periods.

A reviewer found one more colored word, "Soil" in the temperature chart's tooltip. It's fixed, and a test checks the tooltips.

To check: open This week in Astoria, then Bend, in both themes. Only links and text buttons should be underlined, and no words should be blue, green or ochre.

# Celsius

°F · °C sits beside the colors at the top of every page. It changes every temperature on the site, is saved with the plan, and travels in a shared link. The data and the planting rules stay in °F.

## 5-minute check
1. On This week, click **°C**. The soil label in the year, the ten days and the temperature chart all change. Hover the chart: it says °C too.
2. Reload, then open How this works. Both stay in °C. The soil line there says 7°C to 16°C.
3. Export the plant dates. The CSV has a Temperature Unit column.
4. Copy the plan's link and open it in a private window. It opens in °C.
5. Click **°F** to go back. Try it on a phone: °F · °C sits beside the name.

Pictures in °C: This week ([desktop](images/celsius/week-desktop.png), [phone](images/celsius/week-phone.png)) and Planner ([desktop](images/celsius/planner-desktop.png), [phone](images/celsius/planner-phone.png)).

## Good to know
- **°C is worked out from the whole °F number,** so 0°C is always 32°F and both units agree about which nights freeze. A shown °C can be up to about 0.7 off the exact value.
- **The two guides have no temperatures yet.** New ones write `{temp:50F}`, and a test fails on a plain "50°F".
- **There are no Field notes** in this project, so nothing there was converted.

# Moving plants

Tap a plant in the bed, then tap where it goes. The rest fill in around it. Moves are saved, and travel in the shared link.

## 5-minute check
1. In the Planner, tap a tomato. It's outlined, and the squares it can go to are shaded. Tap one. The tomato moves and gets a small mark.
2. Tap it, then tap it again, or press Escape. Nothing changes.
3. With a keyboard: Tab to a plant, press Enter, use the arrows, then Enter again.
4. Change its count or the bed's size. It stays where you put it, unless it no longer fits; then a line under the bed says so.
5. Try each **Arrange by**. Moved plants stay. Then click **Auto arrange**: they all go back.
6. Move one, reload, and open the copied link in a private window. The move is still there.

Pictures, with corn on its way to a new place: desktop ([light](images/moving/desktop-light.png), [dark](images/moving/desktop-dark.png)) and phone ([light](images/moving/phone-light.png), [dark](images/moving/phone-dark.png)).

## Good to know
- **Corn moves as one block,** so it's never split into too few squares to pollinate.
- **On a trellis, climbers only move along the north edge.**
- **A move never turns a block.** Only squares it fits in the way it's lying are offered.
- **"Auto arrange" only shows once something has been moved.**
- **Planting time** is when each plant first goes outside in your city. Plants with no planting window go last.
- **If plants wouldn't fit in the order you chose,** another order is tried, so the bed can look different from what you asked for.
- **The starter bed is full,** so nothing in it can move. Tapping a plant says so. Letting two plants swap places would fix that, but it's a new feature.
- **In a very tight bed, a move can push another plant out.** The line above the bed says which. The reviewer saw it in about 1 of 9,000 random moves.

## What the reviewer found
It tried about 170,000 random moves and found no overlaps or lost plants. Fixed:
- **A crafted link could hang the site.** Hundreds of moved corn blocks took minutes to lay out. A bed now holds 100 moves at most, and the worst case tested takes under a second.
- **Two quick moves of one plant lost the first.** The second now waits until the first is drawn.
- Corn that was partly left out could be offered a place and then refused it.
- The line above the bed went out of date after a count changed or Auto arrange, and Auto arrange dropped the keyboard's place.

# Beds, paths and water groups

A plan can have up to 8 beds. Each has a name, size, way of growing, arrangement and plants. Empty squares can be marked as a path or kept empty, and plants can be grouped by how much water they need.

## 5-minute check
1. In the Planner, click **Add a bed**. Bed 2 appears below, and the line at the top counts both.
2. Under **Add a plant**, pick one. It asks which bed. Choose Bed 2.
3. Tap an empty square. It's hatched as a path, and no plant goes there. Tap it again to clear it. Try **kept empty** too. From the keyboard: Tab to the empty squares, move with the arrows, press Enter.
4. Under **Arrange by**, choose **Water need**, then change the side the water comes from. The thirstiest plants move to that side.
5. Click **Remove** on a bed, then **Undo**. It comes back as it was.
6. Rename a bed, reload, and open the copied link in a private window. Everything is still there.

Pictures: desktop ([light](images/beds/desktop-light.png), [dark](images/beds/desktop-dark.png)) and phone ([light](images/beds/phone-light.png), [dark](images/beds/phone-dark.png)).

## Good to know
- **Plants from This week go in the first bed,** unless another bed has them. One plant can be in several beds.
- **Removing a bed keeps its plants picked.** The first bed lists them with a count of 0, so nothing gets crowded out.
- **Making a bed smaller leaves out the marked squares outside it,** and a line under the bed says so. They come back if you make it bigger again before you reload.
- **Grouping by water isn't exact.** A big plant can reach into another group's rows, and climbers on a trellis stay north whatever they need. If the groups can't fit, another order is used and the page says so.
- **The starter bed mixes high and low water plants,** so it shows the note about separate beds.
- **A very long plan can't be a link.** Past 3,000 characters the page says so and hides the copy button. The plan is still saved in the browser.
- **74 of the 284 water needs are estimates.** See [WATER.md](WATER.md).

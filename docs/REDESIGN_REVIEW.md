# Redesign review: the almanac

For Danny, 2026-12-23. Built on the `redesign` branch, pull request #15. The target was design A in your `Garden almanac redesign.html`. `docs/design/almanac.html` didn't exist, so I used that file. I left it where it was and didn't commit it.

## Check it in 5 minutes
```powershell
git switch redesign
.venv\Scripts\Activate.ps1
python scripts/ingest_forecast.py   # today's forecast; changes data/weather_raw.csv
python scripts/model.py
python dashboard/app.py             # http://127.0.0.1:8050
```
Afterwards, `git restore data/weather_raw.csv` puts the old forecast file back.

1. **Read the top without scrolling.** Does it tell you what to do this week?
2. **Click the city name** and choose Bend. Everything below should change.
3. **Pick Tomato, Broccoli and Garlic** under "Your plants", then scroll up. The sentences, the list and the year should now be about those three.
4. **Hover over a green bar** in "The year" to see its dates. On a phone, tap it.
5. **Export the CSV**, then open "How this works".
6. **Phone:** press F12, then Ctrl+Shift+M, choose a phone and reload.

It's December, so the page is quiet. The pretend-May pictures show a busy week.

## Before and after
| | Portland | Bend |
|---|---|---|
| Desktop, today | [picture](images/redesign/today-desktop-portland.png) | [picture](images/redesign/today-desktop-bend.png) |
| Phone, today | [picture](images/redesign/today-phone-portland.png) | [picture](images/redesign/today-phone-bend.png) |
| Desktop, pretend May 20 | [picture](images/redesign/may-desktop-portland.png) | [picture](images/redesign/may-desktop-bend.png) |
| Phone, pretend May 20 | [picture](images/redesign/may-phone-portland.png) | [picture](images/redesign/may-phone-bend.png) |

Also: [Portland in May before anything is picked](images/redesign/may-starter-portland.png) and [How this works](images/redesign/about.png). The May pictures use December's weather, made warmer and drier. Only the planting advice in them is real.

## Section by section
1. **Masthead and 2. Headline:** as in the design. The city has no arrow, only the underline.
3. **Briefing:** two to four sentences plus watering, built from the same statuses as before.
4. **Next six weeks:** "Now" rows come first, one per kind of job, with each plant's deadline. The dates follow. "Sow again" gets a dated row only the first time; after that it's under "Now".
5. **The year:** the frost shading ends on the safer spring date (Portland April 14) and starts on the 10-year average first fall freeze.
6. **Your plants:** pollinators are words. On a phone, the Season and Sow columns are hidden so the rest fit; the season filter still works. Export now works before you pick anything. "Select all vegetables and fruit" picks 148 plants, because the data keeps the two as one type. Past 20 plants, "The year" folds the rest behind "Show all".
7. **Weather:** blue bars had enough rain, ochre needed water. "Last five weeks" says "four" when only four full weeks have data, which happens from Thursday to Sunday.
8. **Sun and soil:** I kept it, as two small charts near the bottom. The year band already shows soil, but daylight, today's sunrise and sunset, and the average highs and lows appear nowhere else.
9. **Footer** and 10. **How this works:** the second page is plain HTML, so it doesn't start the dashboard.

## Where it differs from the design or your brief
- **Ochre text is slightly darker** (`#955E19`). Your `#A86B1E` is only 4.2 to 1 on the background, and you asked for 4.5. Lines and bars use yours.
- **"Why April 14", not April 9.** The mockup's dates were samples.
- **No "Order seeds" row.** The mockup has one, but nothing in the data says when to order.
- **Lettuce shows two windows,** not "sow every 3 weeks", because that's what the planting rules say.
- **Sections 3 to 5 run wider than 720px** where the mockup does.

## What's gone
- **The per-plant status cards.** Their advice is now in the six-week list and the year. A plant with nothing to do for six weeks only shows in the year.
- **Weekly average highs and lows** for the last month.

## Not sure about
- With 20 starter plants, "The year" is long on a phone, and the picker comes after it.
- Without an arrow, some people may not notice the city can be changed.
- "Frost likely" shading starts at an average date in fall, so some years freeze earlier.

## Tests
222 checks pass on Windows, 2 skipped by design. New ones:
- Every indoor and outdoor date in the planting table appears in the six-week list, for every city and month.
- The briefing reads properly in every city and month.
- Each plant gets its own frost warning.
- The design rules: no emoji, stray colors, shadows or gradients, and nothing under 12px.
- The phone test now covers `/about` too.

## What the reviewer found
A separate reviewer agent checked the diff against your brief and swept 430 days in all six cities. It found no crashes. All 11 numbered findings are fixed:

| # | Finding | Fix |
|---|---|---|
| 1 | **Tender plants could get the wrong freeze date.** One plant's warning was used for the whole row, so tomato could be told May 28 when it would freeze on May 21. I introduced this. | Each plant uses its own limit, soonest first, with a test |
| 2 | At 0.96 inches, the text said "No watering" but the bar said "water lightly" | Both use the rounded number |
| 3 | With an old forecast, the winter rain total left days out | No total unless every day has data |
| 4 | "Plant for fall" didn't say sow or transplant | It does now |
| 5 | "From about April 4" in May looked like a missed date | Says "next year" |
| 6 | "Too late for seeds" had been dropped | Back, in the six-week list |
| 7 | Dahlia tubers were called seeds | Reworded |
| 8 | The rain caption was wrong in March, when winter weeks are mixed in | Reworded |
| 9 | A caption said "left" and "right", but the charts stack on a phone | Reworded |
| 10 | "Spring and fall" showed for plants with only one window in that city | Says "spring only" or "fall only" |
| 11 | Plants couldn't be picked by keyboard (also true on the live site) | Arrow keys and Space work |

It also noted that very long rows weren't cut short, and that quiet weeks were hidden while anything could be planted. Both are changed: a row names at most 12 plants, and gaps of three weeks or more are always listed.

**Not changed:** Astoria's "Marginal" message shows only in "The year", not in the briefing.

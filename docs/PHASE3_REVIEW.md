# Phase 3 review

For Danny, 2026-12-23. Everything is on the `phase-3` branch, and nothing is live. Commits are named by item, such as "phase3 #4". Item 6 has two, because the first one's phone test failed, and the reviewer's fixes are in a last one.

## Start here (5 minutes)
```powershell
git switch phase-3
.venv\Scripts\Activate.ps1
pip install -r requirements.txt     # adds dash-ag-grid
python scripts/ingest_forecast.py   # optional: today's forecast; changes data/weather_raw.csv
python scripts/model.py
python dashboard/app.py             # http://127.0.0.1:8050
```
If you ran the ingest, `git restore data/weather_raw.csv` puts the old file back.

**It's December, so most lists are empty.** The two "pretend May" pictures show a busy week.

## Decisions for you
1. **Plant patterns.** Check the 20 random plants at the end of [PLANTING_RULES.md](PLANTING_RULES.md).
2. **Plants with no window.** Your brief says every plant has at least one window. 34 plants in Astoria (and 1 to 9 in other cities) don't have one. They show a reason instead, as you chose on December 23. **My pick:** keep it.
3. **"Sow again" is a guess.** The app doesn't know when you last sowed, so it shows from one interval after the window opens until it closes.

## Before and after
| | Portland | Bend |
|---|---|---|
| Desktop | [picture](images/phase3/desktop-portland.png) | [picture](images/phase3/desktop-bend.png) |
| Phone, 375px | [picture](images/phase3/phone-portland.png) | [picture](images/phase3/phone-bend.png) |
| Pretend May 20 (after only) | [picture](images/phase3/pretend-may-portland.png) | [picture](images/phase3/pretend-may-bend.png) |

- The May pictures use December's weather, made warmer and drier. Only the planting advice in them is real.
- The plant picker looks empty in the phone pictures. That's a flaw in full-page screenshots; it works on screen.

## Item by item

### 1. Per-plant planting windows
- **Changed:** most of this went live earlier today (#13). New here: carrots and beets have spring and fall windows, corn has one, and cucumber, summer squash, basil, radish and cilantro repeat. Repeat intervals are in `plants.csv`. Warm-season seeds now wait for the safer frost date.
- **Check:** pick Carrot, Corn and Garlic, then compare the chart with the CSV export.
- **Not sure about:** Portland carrots end September 3, but OSU stops July 15. Radish and cilantro show one long window, though both can bolt in hot weeks.

### 2. Honest "What to plant this week"
- **Changed:** each card shows one status and a reason instead of "7/7 ✓". The forecast only adds a frost warning.
- **Check:** pick Tomato. In December it says "Too late this year. Next starts around Apr 5".
- **Not sure about:** a plant can need two things at once, so broccoli's card can add "Also: start indoors" for fall.
- **Wording:** cards say "Sow outside", "Transplant outside" or "Plant outside", whichever fits the plant.

### 3. Watering signal
- **Changed:** rain bars are colored by watering status, with labels and a caption. November to February says "Not needed in winter".
- **Also fixed:** part weeks are left out. They always looked dry, so they would have said "Needed" whatever the weather.
- **Check:** in December every bar is blue. The May pictures show the other colors.

### 4. Lead with the answer
- **Changed:** "This week in [city]" is at the top, with four lists and a watering line. A "Coming up" line shows what starts in the next 7 days, or whatever starts first.
- **Before you pick plants, it uses these 20:** Tomato, Pepper, Zucchini, Cucumber, Bush Bean, Sweet Corn, Potato, Onion, Carrot, Beet, Radish, Lettuce, Spinach, Kale, Broccoli, Pea, Garlic, Basil, Cilantro, Parsley. The list is in `dashboard/callbacks/this_week.py`.
- **Check:** load the page, then pick Tomato. The label changes to "Your plants".

### 5. Plant picker
- **Changed:** a searchable, sortable grid (`dash-ag-grid`) with five columns that fit.
- **Also fixed:** picks now survive filtering. The old table remembered row numbers, so a filter could swap your plants for others.
- **Check:** pick Kale, filter by Warm, and Kale's card stays. Then export the CSV.

### 6. Phone layout
- **Changed:** the sidebar goes under the main column, and charts have fewer labels. The page was 746px wide on a 375px phone; now it fits.
- **Check:** open the page, press F12, then Ctrl+Shift+M, choose a phone and reload.
- **Not sure about:** the plant picker is far down the page on a phone. Turning the phone sideways keeps the phone-style charts until you reload.

### 7. Chart cleanup
- **Changed:** Seasonal Conditions is now two charts, Daylight and Temperature. Legends sit above the plots, date labels are inside them, and nothing is cut off.
- **Check:** scroll down the page and hover over each chart.

### 8. Daylight saving sun times
- **Changed:** sun times are moved to the build year in UTC, then read back as Pacific time. That needs no new package. Leap years now have a February 29.
- **Check:** run `pytest -k clock_changes`. It builds 2027 and 2028 and confirms the only two jumps are on the right Sundays.
- **Side effect:** past leap days had pushed some averages a day off. Fixing that moved some planting dates by 1 to 3 days.

### 9. Freeze card
- **Changed:** it shows the 10-year average last spring freeze, the 9-in-10-years date, and the 10-year average first fall freeze.
- **Check:** Portland should show March 21, April 14 and November 29.
- **Not sure about:** the 9-in-10 date uses 30 years, because 10 years is too few for a 1-in-10 event. The card says so.

### 10. Polish
- **Changed:** no text is under 11px, and small text meets the 4.5 to 1 contrast standard. The orange title block is slightly darker because of that.
- **Also fixed:** the city box was sometimes blank when the page loaded. That's on the live site too: 1 in 14 loads when I tested the old version. After the fix it was 0 in 24.

## Tests
191 checks pass on Windows. Two tests are skipped because they need a known build year. New ones:
- **Phone:** a real browser opens the page at 375px and checks for sideways scrolling and small text. It uses the Edge or Chrome already installed.
- **All year:** every plant's status is worked out in every city through the year, for three build years.
- **Frost:** no warm-season plant is ever sent outside before the safer frost date.

## What the reviewer found
A separate reviewer agent checked the whole diff against `CLAUDE.md`, the roadmap and the rules doc. It found no wrong planting dates. All ten findings are fixed:

| # | Finding | Fix |
|---|---|---|
| 1 | An old saved forecast showed as "Last 30 Days" if the weather API was down after a deploy. I introduced this. | Old weeks are left out, with a test |
| 2 | "This week" only covered today, so kale opening tomorrow wasn't mentioned | "Coming up" covers the next 7 days, with a test |
| 3 | Watering could say "add about 0.0 in" | Rounds first, with a test |
| 4 | The watering line and rain chart could disagree in weeks that cross into or out of winter | Both go by the week's Monday |
| 5 | Dahlia and canna tubers were called seeds | New wording, with a test |
| 6 | Some sunrise and sunset hovers were a minute early | Uses the same time format as the top bar |
| 7 | Three errors in the rules doc | Corrected |
| 8 | The phone test ran with an empty forecast chart | It now waits for all five charts to have data |
| 9 | A missing temperature would crash the forecast chart (already on `main`) | Days with missing temperatures are skipped |
| 10 | Low contrast when hovering over Export, unused CSS, and a gap in `CLAUDE.md` | Fixed |

**Still not tested automatically:** labels overlapping inside a chart. I checked those by eye.

## Interview stories
1. **A crash hidden by the calendar.** "This week" crashed in May but worked in December, because nothing repeats in winter. Previewing a pretend date exposed it, and now a test runs the whole year.
2. **The clock moves, not the sun.** Reusing one year of sun times is fine in UTC but wrong in local time, because daylight saving starts on a different date each year.

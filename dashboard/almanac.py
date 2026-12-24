# almanac.py
# Turns planting statuses and dates into the page's words. No Dash code.

from datetime import timedelta

from dashboard.planting_status import (
    ACTIVE, FOR_FALL, OUTSIDE, SOW_AGAIN, START_INDOORS, at_risk, day, deadline, outside_label,
)
from dashboard.units import temp

# Shown until someone picks plants: 20 common vegetables and herbs
COMMON_PLANTS = [
    "Tomato", "Pepper", "Zucchini", "Cucumber", "Bush Bean", "Sweet Corn", "Potato",
    "Onion", "Carrot", "Beet", "Radish", "Lettuce", "Spinach", "Kale", "Broccoli",
    "Pea", "Garlic", "Basil", "Cilantro", "Parsley",
]

# Oregon's rainy season: beds don't need watering, however dry one week is.
WINTER_MONTHS = (11, 12, 1, 2)

# Words in plant names that keep their capital in a sentence
PROPER_WORDS = {
    "Anaheim", "Asiatic", "Brussels", "Chantenay", "Chioggia", "Cuban", "Danvers", "French",
    "Greek", "Hamburg", "Henry", "Imperator", "Jerusalem", "Johns", "King", "Lucifer", "Malabar",
    "Mexican", "Nantes", "New", "Oriental", "Roma", "Russian", "Shasta", "Siberian", "St.",
    "Susan", "Thai", "Vietnamese", "Zealand",
}
MOST_NAMES = 12  # in one row of the six-week list; the reason beside it names them all
NUMBER_WORDS = ["No", "One", "Two", "Three", "Four", "Five", "Six", "Seven", "Eight", "Nine", "Ten"]


def plants_shown(selected):
    """The picked plants, or the starter list before anything is picked."""
    return selected or COMMON_PLANTS


# All 20 need 34 squares and the first bed has 32, so these wait. They share the least of
# the season with the rest: garlic is planted in fall, and spinach is over by summer.
NOT_IN_FIRST_BED = ["Garlic", "Spinach"]


def bed_plants(picked):
    """The plants in the Planner, in the order it lists them."""
    return picked or sorted(set(COMMON_PLANTS) - set(NOT_IN_FIRST_BED))


def in_beds(picked, beds):
    """The plants in each bed. The first has every picked plant that no other bed has, plus
    any it shares. assets/beds.js works this out the same way."""
    if not picked:
        return [bed_plants([]) if number == 0 else [] for number in range(len(beds))]
    elsewhere = {p for bed in beds[1:] for p in bed.get("plants", [])}
    return [[p for p in picked if p in bed.get("plants", []) or (number == 0 and p not in elsewhere)] for number, bed in enumerate(beds)]


def in_prose(name):
    return " ".join(w if w in PROPER_WORDS else w.lower() for w in name.split())


# Plants people count one by one. The rest read well as they are: "4 basil", "2 zucchini".
COUNTED = {
    "Tomato": "Tomatoes", "Potato": "Potatoes", "Radish": "Radishes", **{word: word + "s" for word in [
        "Pepper", "Jalapeno", "Habanero", "Cucumber", "Bean", "Pea", "Carrot", "Beet", "Cabbage", "Onion", "Turnip",
        "Rutabaga", "Parsnip", "Leek", "Shallot", "Pumpkin", "Melon", "Watermelon", "Cantaloupe", "Eggplant", "Grape",
        "Artichoke", "Tomatillo", "Luffa", "Sunflower", "Marigold", "Zinnia", "Dahlia", "Tulip", "Daffodil"]},
}


def amount(n, name):
    """'2 cherry tomatoes', '1 tomato' or '4 basil'."""
    *first, last = name.split()
    if n != 1:
        last = last[:-1] + "ies" if last.endswith("erry") or last == "Lily" else COUNTED.get(last, last)
    return f"{n} {in_prose(' '.join([*first, last]))}"


def name_list(names, most=None):
    """'kale, pea and beet', or 'kale, pea and 6 more' when most is 2."""
    names = [in_prose(n) for n in names]
    if most and len(names) > most + 1:
        names = names[:most] + [f"{len(names) - most} more"]
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} and {names[-1]}"


def capitalize(text):
    return text[:1].upper() + text[1:]


def long_day(d):
    return f"{d:%B} {d.day}"


def number_word(n):
    return NUMBER_WORDS[n] if n < len(NUMBER_WORDS) else str(n)


def next_events(plan, today):
    """[(date, 'indoors' or 'outside', name), ...] still to come, soonest first.
    Dates that have passed come round again next year, on about the same day."""
    events = []
    for entry in plan:
        for w in entry["windows"]:
            for kind, d in (("indoors", w["indoor_start"]), ("outside", w["outdoor_start"])):
                if d:
                    events.append((d if d > today else d + timedelta(days=365), kind, entry["plant"]["common_name"]))
    return sorted(events)


# ── Briefing ──────────────────────────────────────────────────────────────────
def briefing(plan, frost, today, unit="F"):
    """[(sentence, is it about frost), ...]: what to do now, frost, what's next.
    frost is (city, *helpers.frost)."""
    events = next_events(plan, today)
    if not events:
        return [("None of these plants has a good planting window here.", False), frost_sentence(frost, today)]

    going_out = [e for e in plan if any(s in ACTIVE and s != START_INDOORS for s, _ in e["actions"])]
    indoors = [e["plant"]["common_name"] for e in plan if any(s == START_INDOORS for s, _ in e["actions"])]
    soon = [e for e in events if e[1] == "outside" and e[0] <= today + timedelta(days=6)]
    told = None  # the next event, if the first sentence already covers it

    sentences = []
    if len(going_out) > 3:
        open_windows = [(w, e) for e in going_out for w in e["windows"]
                        if w["outdoor_start"] <= today <= w["last_planting_date"]]
        newest = sorted(open_windows, key=lambda pair: pair[0]["outdoor_start"], reverse=True)[:3]
        names = name_list([e["plant"]["common_name"] for _, e in newest])
        text = f"{number_word(len(going_out))} crops can go in the ground now, most recently {names}."
        # Not a deadline if the plant's fall window opens right after
        closing = [(w["last_planting_date"], e["plant"]["common_name"]) for w, e in open_windows
                   if not any(timedelta(0) < other["outdoor_start"] - w["last_planting_date"] <= timedelta(days=7)
                              for other in e["windows"])]
        if closing:
            last, name = min(closing)
            text += f" The first to close is {in_prose(name)}, on {long_day(last)}."
        sentences.append((text, False))
    elif going_out:
        sentences.append((f"{capitalize(name_list([e['plant']['common_name'] for e in going_out]))} "
                          "can go in the ground now.", False))
    elif soon:
        told = soon[0][0]
        sentences.append((f"Nothing goes in the ground until {long_day(told)}, when it's time for "
                          f"{name_list([n for d, _, n in soon if d == told], 3)}.", False))
    else:
        sentences.append(("Nothing goes in the ground this week.", False))

    gamble = [e["plant"]["common_name"] for e in going_out if at_risk(e["windows"], today)]
    if gamble:
        sentences.append((f"It's late for {name_list(gamble, 3)}: planted now, they may mature in the heat."
                          if len(gamble) > 1 else
                          f"It's late for {in_prose(gamble[0])}: planted now, it may mature in the heat.", False))

    freezing = by_freeze(going_out)
    if freezing:
        # Plants have different limits, so each group gets its own date, soonest first
        groups = [f"on {name_list(names, 2)}: {temp(low, unit)} forecast {day(d)}" for (d, low), names in freezing[:2]]
        sentences.append((f"Hold off {'; and '.join(groups)}.", True))
    elif any(e["warning"] for e in going_out):
        sentences.append(("There's no forecast right now, so check for frost before you plant.", True))
    else:
        sentences.append(frost_sentence(frost, today))

    if indoors:
        sentences.append((f"Start {name_list(indoors, 3)} indoors now.", False))
    else:
        when, kind, _ = events[0]
        if when != told:
            names = name_list([n for d, k, n in events if (d, k) == (when, kind)], 3)
            lead = "Next to start indoors" if kind == "indoors" else "Next to go outside"
            # In May, "from about April 4" would read as a date that was missed
            next_year = " next year" if when.year > today.year and (when - today).days > 90 else ""
            sentences.append((f"{lead}: {names}, from about {long_day(when)}{next_year}.", False))
    return sentences


def by_freeze(plan):
    """[((date, low), [plant names]), ...], soonest first, for plants a forecast freeze would hurt."""
    groups = {}
    for entry in plan:
        if entry["freeze"]:
            groups.setdefault(entry["freeze"], []).append(entry["plant"]["common_name"])
    return sorted(groups.items())


def share_of_years(part, years):
    """'about half', 'about two-thirds': the nearest plain fraction."""
    if part == years:
        return "all"
    fractions = [(1 / 3, "a third"), (2 / 5, "two-fifths"), (1 / 2, "half"), (3 / 5, "three-fifths"),
                 (2 / 3, "two-thirds"), (3 / 4, "three-quarters"), (9 / 10, "nine-tenths")]
    return "about " + min(fractions, key=lambda f: abs(f[0] - part / years))[1]


def no_fall_freeze(city, years, without):
    return f"In {share_of_years(without, years)} of the last {years} years, {city} had no fall freeze before January 1."


def frost_sentence(frost, today):
    """frost is what helpers.frost gives, with the city's name first."""
    city, safe, fall, years, without = frost
    if fall is None and today >= safe and today.month < 12:
        few = no_fall_freeze(city, years, without)
        return (few if today.month > 8 else f"Spring frost has usually passed. {few}"), True
    if today < safe or fall is None or today >= fall:
        return f"Frost stays likely until about {long_day(safe)}.", True
    return f"Spring frost has usually passed, and the first fall freeze averages {long_day(fall)}.", True


def watering(week, monday, state="OR"):
    """(what to do, why) for this week. week is (inches of rain, days it covers).
    Idaho's winters are dry, so there the reason isn't the rain.
    Winter goes by the week's Monday, as in the rain bars, so the two always agree."""
    if monday.month in WINTER_MONTHS:
        why = "Winter rain covers it." if state == "OR" else "Beds are dormant in winter."
        return "No watering", f"{why} Watering checks resume in March."
    if week[1] < 7:
        return "Check the soil before watering", "There's no rain data for this week."
    rain = round(week[0], 1)  # as shown, so it can't say "add about 0.0"
    if rain >= 1:
        return "No watering", f"{rain:.1f} inches of rain this week, including the forecast."
    return (f"Water about {1 - rain:.1f} inches",
            f"Rain covers {rain:.1f} of the 1 inch a garden needs this week, including the forecast.")


def watering_sentence(week, monday, total, coming, state="OR"):
    """total is (inches, first Monday, how many weeks), the same weeks as the rain chart;
    coming is (inches, last date) after this week. Either is None when days are missing."""
    what, why = watering(week, monday, state)
    if monday.month not in WINTER_MONTHS:
        return f"{what}. {why}" if week[1] < 7 else f"{what}: {why[0].lower()}{why[1:]}"
    if total is None:
        return "No watering: winter rain covers it." if state == "OR" else "No watering: beds are dormant in winter."
    rain, start, weeks = total
    since = f"the {number_word(weeks).lower()} weeks since {long_day(start)}" if weeks > 1 else "the week"
    more = f". About {coming[0]:.1f} more should fall by {long_day(coming[1])}" if coming and round(coming[0], 1) > 0 else ""
    if state != "OR":
        return f"No watering: beds are dormant in winter. Rain: {rain:.1f} inches in {since}, counting this week's forecast{more}."
    return f"No watering: {rain:.1f} inches of rain in {since}, counting this week's forecast{more}."


# ── The next six weeks ────────────────────────────────────────────────────────
def verb(plant, window, again=False):
    """('Start', 'indoors')-style words that go around the plant names."""
    word = outside_label(plant).split()[0]  # Sow, Transplant or Plant
    if again:
        return "Sow", "again"
    if plant["planting_pattern"] in ("fall_planted", "bulb") and window["window_type"] == "Fall":
        return "Plant", "for next year"
    return word, "outside, for fall" if window["window_type"] == "Fall" else "outside"


def open_now(plan, unit="F"):
    """What can be done today, one row per kind of job, with each plant's deadline."""
    jobs = {}
    for entry in plan:
        plant = entry["plant"]
        for status, reason in entry["actions"]:
            if status not in ACTIVE:
                continue
            if status == START_INDOORS:
                words = ("Start", "indoors")
            elif status == SOW_AGAIN:
                words = ("Sow", "again")
            elif status == FOR_FALL:
                next_year = plant["planting_pattern"] in ("fall_planted", "bulb")
                words = ("Plant", "for next year") if next_year else (reason.split()[0], "outside, for fall")
                reason = "By " + reason.split(" by ")[1].split(",")[0]
            else:
                words = (status.split()[0], "outside")
            jobs.setdefault(words, []).append((plant["common_name"], reason, entry if status != START_INDOORS else None))

    rows = []
    for (before, after), items in jobs.items():
        if len(items) == 1:
            why = items[0][1] + "."
        else:
            why = capitalize("; ".join(f"{in_prose(n)} {r[0].lower()}{r[1:]}" for n, r, _ in items)) + "."
        going_out = [entry for _, _, entry in items if entry]
        freezing = by_freeze(going_out)
        if freezing:
            warning = " ".join(f"{capitalize(name_list(names))}: wait, {temp(low, unit)} forecast {day(d)}." for (d, low), names in freezing)
        elif any(entry["warning"] for entry in going_out):
            warning = "No forecast right now: check for frost."
        else:
            warning = None
        rows.append({"kind": "indoors" if after == "indoors" else "outside", "dates": [], "when": "Now",
                     "what": f"{before} {name_list([n for n, _, _ in items], MOST_NAMES)} {after}", "why": why, "warning": warning})
    order = ["Start", "Sow", "Transplant", "Plant"]
    return sorted(rows, key=lambda r: (order.index(r["what"].split()[0]), "again" in r["what"]))


def six_weeks(plan, soil, safe, today, unit="F"):
    """Rows for the next six weeks, in date order. soil is {(month, day): average °F}."""
    end = today + timedelta(days=42)
    jobs = {}
    for entry in plan:
        plant, name = entry["plant"], entry["plant"]["common_name"]
        for w in entry["windows"]:
            if w["status"] != "ok":
                continue
            for shift in (timedelta(0), timedelta(days=365)):  # January's dates, seen from December
                start, last = w["outdoor_start"] + shift, w["last_planting_date"] + shift
                risky = w["risky_from"] + shift if w.get("risky_from") else None
                if w["indoor_start"] and today < w["indoor_start"] + shift <= end:
                    after = "indoors, for fall" if w["window_type"] == "Fall" else "indoors"
                    jobs.setdefault((w["indoor_start"] + shift, "Start", after), []).append(
                        (name, f"outside from {day(start)}", plant["weeks_indoor_before_transplant"]))
                if today < start <= end:
                    # Seeds started now wouldn't be ready by the last planting date
                    seeds_too_late = (w["indoor_start"] and plant["planting_pattern"] != "bulb"
                                      and today > last - (start - (w["indoor_start"] + shift)))
                    note = " (too late for seeds: buy a seedling)" if seeds_too_late else ""
                    jobs.setdefault((start, *verb(plant, w)), []).append((name, f"by {deadline({**w, 'outdoor_start': start, 'last_planting_date': last, 'risky_from': risky}, today)}{note}", None))
                every = w["repeat_every_weeks"]
                # Only the first repeat: after that it's in the "Now" row, not a new date
                if every and today < (again := start + timedelta(weeks=every)) <= min(end, last):
                    jobs.setdefault((again, "Sow", "again"), []).append((name, f"every {every} weeks until {day(last)}", None))

    rows = []
    for (date, before, after), items in sorted(jobs.items()):
        reasons = {reason for _, reason, _ in items}
        shared = reasons.pop() if len(reasons) == 1 else None
        each = capitalize("; ".join(f"{in_prose(n)} {reason}" for n, reason, _ in items))
        if before == "Start":
            weeks = {w for _, _, w in items}
            why = f"{weeks.pop():g} weeks indoors, then {shared}." if shared and len(weeks) == 1 else f"{each}."
        elif after == "again":
            why = f"{capitalize(shared) if shared else each}."
        else:
            frost = "Spring frost has usually passed. " if (date.month, date.day) == (safe.month, safe.day) else ""
            why = (f"{frost}Soil averages {temp(soil[(date.month, date.day)], unit)} by then. "
                   f"{f'Plant {shared}' if shared else each}.")
        rows.append({"kind": "indoors" if before == "Start" else "outside", "dates": [date], "when": day(date),
                     "what": f"{before} {name_list([n for n, _, _ in items], MOST_NAMES)} {after}", "why": why, "warning": None})
    return rows


def with_empty_weeks(rows, today, open_now=False):
    """Adds a row for each run of weeks with nothing in it, so a gap reads as a
    fact and not as missing data. When some plants can go in now anyway, only
    gaps of three weeks or more are worth a row."""
    busy = {min((d - today).days // 7, 5) for row in rows for d in row["dates"]}
    empty, start = [], None
    for week in range(7):
        if week < 6 and week not in busy:
            start = week if start is None else start
        elif start is not None:
            first, last = today + timedelta(weeks=start), today + timedelta(days=week * 7 - (week < 6))
            if open_now and week - start < 3:
                start = None
                continue
            empty.append({"kind": "empty", "dates": [], "sort": first, "when": f"{day(first)} to {day(last)}",
                          "what": "Nothing new to start or plant" if open_now else "Nothing to start or plant",
                          "why": "No planting date falls in these weeks.", "warning": None})
            start = None
    result = [{"sort": r["dates"][0], **r} for r in rows] + empty
    return sorted(result, key=lambda r: r["sort"])

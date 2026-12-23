# almanac.py
# Turns planting statuses and dates into the page's words. No Dash code.

from datetime import timedelta

from dashboard.planting_status import (
    ACTIVE, FOR_FALL, OUTSIDE, SOW_AGAIN, START_INDOORS, day, outside_label,
)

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
NUMBER_WORDS = ["No", "One", "Two", "Three", "Four", "Five", "Six", "Seven", "Eight", "Nine", "Ten"]


def plants_shown(selected):
    """The picked plants, or the starter list before anything is picked."""
    return selected or COMMON_PLANTS


def in_prose(name):
    return " ".join(w if w in PROPER_WORDS else w.lower() for w in name.split())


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
def briefing(plan, frost, today):
    """[(sentence, is it about frost), ...]: what to do now, frost, what's next.
    frost is (safer last spring freeze, average first fall freeze)."""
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

    warned = [e for e in going_out if e["warning"]]
    if warned and "wait" in warned[0]["warning"]:
        names = name_list([e["plant"]["common_name"] for e in warned], 2)
        sentences.append((f"Hold off on {names}: {warned[0]['warning'].removesuffix(': wait')}.", True))
    elif warned:
        sentences.append(("There's no forecast right now, so check for frost before you plant.", True))
    else:
        sentences.append(frost_sentence(frost, today))

    if indoors:
        sentences.append((f"Start {name_list(indoors, 3)} indoors now.", False))
    else:
        when, kind, _ = events[0]
        if when != told:
            names = name_list([n for d, k, n in events if (d, k) == (when, kind)], 3)
            lead = "The next seeds to start indoors" if kind == "indoors" else "Next to go outside"
            sentences.append((f"{lead}: {names}, from about {long_day(when)}.", False))
    return sentences


def frost_sentence(frost, today):
    safe, fall = frost
    if today < safe or today >= fall:
        return f"Frost stays likely until about {long_day(safe)}.", True
    return f"Spring frost has usually passed, and the first fall freeze averages {long_day(fall)}.", True


def watering(week, monday):
    """(what to do, why) for this week. week is (inches of rain, days it covers).
    Winter goes by the week's Monday, as in the rain bars, so the two always agree."""
    if monday.month in WINTER_MONTHS:
        return "No watering", "Winter rain covers it. Watering checks resume in March."
    if week[1] < 7:
        return "Check the soil before watering", "There's no rain data for this week."
    rain = round(week[0], 1)  # as shown, so it can't say "add about 0.0"
    if rain >= 1:
        return "No watering", f"{rain:.1f} inches of rain this week, including the forecast."
    return (f"Water about {1 - rain:.1f} inches",
            f"Rain covers {rain:.1f} of the 1 inch a garden needs this week, including the forecast.")


def watering_sentence(week, monday, fallen, coming):
    """fallen is (inches, first date) up to yesterday; coming is inches over the next ten days."""
    what, why = watering(week, monday)
    if monday.month not in WINTER_MONTHS:
        return f"{what}. {why}" if week[1] < 7 else f"{what}: {why[0].lower()}{why[1:]}"
    if fallen[0] is None:
        return "No watering: winter rain covers it."
    more = f", and the next ten days bring about {coming:.1f} more" if coming and round(coming, 1) > 0 else ""
    return f"No watering: {fallen[0]:.1f} inches of rain have fallen since {long_day(fallen[1])}{more}."

# planting_status.py
# What to do with each plant on a given day, worked out from its planting windows

from datetime import timedelta
from itertools import groupby

from dashboard.units import temp

START_INDOORS = "Start indoors"
SOW_AGAIN = "Sow again"
FOR_FALL = "Plant for fall"
TOO_LATE = "Too late this year"
OUTSIDE = ("Sow outside", "Transplant outside", "Plant outside")

ACTIVE = (START_INDOORS, SOW_AGAIN, FOR_FALL) + OUTSIDE


def day(d):
    """May 7, not May 07."""
    return f"{d:%b} {d.day}"


def outside_label(plant):
    if plant["planting_pattern"] in ("perennial", "bulb"):
        return "Plant outside"
    return "Sow outside" if plant["direct_sow"] else "Transplant outside"


def deadline(window, today):
    """'May 25', or 'May 9, or by May 25 at risk of heat' where the last days are a gamble."""
    last, risky = window["last_planting_date"], window.get("risky_from")
    if not risky:
        return day(last)
    if max(today, window["outdoor_start"]) >= risky:
        return f"{day(last)}, at risk of heat"
    return f"{day(risky - timedelta(days=1))}, or by {day(last)} at risk of heat"


def at_risk(windows, today):
    """Planted today, would it mature in days that are a little too hot for it?"""
    return any(w.get("risky_from") and w["risky_from"] <= today <= w["last_planting_date"] for w in windows)


def plant_actions(plant, windows, today):
    """[(status, reason), ...] for one plant. The first is its main status.

    There can be a second: broccoli's fall seeds are started indoors while its
    spring planting is still open, and one status alone would hide that.
    """
    label = outside_label(plant)
    if windows[0]["status"] != "ok":
        reason = windows[0]["status"]
        return [(reason.split(":")[0].capitalize(), reason.partition(": ")[2].capitalize())]

    # Dahlias and cannas are started indoors as tubers, not seeds
    tuber = plant["planting_pattern"] == "bulb"
    outside, indoors, upcoming = [], [], []
    for w in windows:
        start, last, indoor = w["outdoor_start"], w["last_planting_date"], w["indoor_start"]
        fall = w["window_type"] == "Fall"
        if start <= today <= last:
            every = w["repeat_every_weeks"]
            if fall:
                next_year = plant["planting_pattern"] in ("fall_planted", "bulb")
                outside.append((FOR_FALL, f"{label} by {day(last)}" + (", for next year" if next_year else "")))
            elif every and today >= start + timedelta(weeks=every):
                outside.append((SOW_AGAIN, f"Every {every} weeks until {day(last)}"))
            else:
                outside.append((label, f"By {deadline(w, today)}"))
        elif today < start:
            # Seeds started after this wouldn't be ready by the last planting date
            if indoor and indoor <= today <= last - (start - indoor):
                indoors.append((START_INDOORS, f"To transplant from {day(start)}" + (", for fall" if fall else "")))
            elif indoor and today < indoor:
                upcoming.append((indoor, "Start indoors" if tuber else "Start seeds indoors"))
            elif indoor:
                upcoming.append((start, label if tuber else "Too late for seeds: transplant a bought seedling"))
            else:
                upcoming.append((start, label))

    if outside or indoors:
        return outside + indoors
    if upcoming:
        when, what = min(upcoming)
        return [(f"Not yet: starts {day(when)}", what)]
    return [(TOO_LATE, f"Next starts around {day(next_start(windows, today))}")]


def next_start(windows, today):
    """The next date anything starts, or None. After the last one of the year,
    that's next year's first, on about the same date."""
    starts = [d for w in windows for d in (w["indoor_start"], w["outdoor_start"]) if d]
    if not starts:
        return None
    later = [d for d in starts if d > today]
    # 365 days on is close enough for "around", and safe on Feb 29
    return min(later) if later else min(starts) + timedelta(days=365)


def first_freeze(plant, forecast):
    """(date, low) of the first night too cold for this plant, or None."""
    limit = min(32, plant["min_viable_temp_f"])
    return next(((date, low) for date, low in forecast if low <= limit), None)


def frost_warning(plant, forecast):
    """The forecast never changes the status; it only adds 'wait'.

    Freezing is the limit for tender plants. Hardier ones use their own minimum,
    so garlic doesn't get a warning for a light frost.
    """
    freeze = first_freeze(plant, forecast)
    return f"{temp(freeze[1])} forecast {day(freeze[0])}: wait" if freeze else None


def load_plants(con, city, names):
    """[(plant, its windows), ...] in name order."""
    # Plain rows, not a DataFrame: pandas turns an empty interval into NaN, which
    # counts as true and breaks the date maths
    result = con.execute("""
        SELECT p.common_name, p.plant_family, p.planting_pattern, p.direct_sow,
               p.weeks_indoor_before_transplant, p.min_viable_temp_f,
               p.attracts_bees, p.attracts_butterflies, p.attracts_hummingbirds,
               w.window_type, w.indoor_start, w.outdoor_start, w.last_planting_date, w.risky_from,
               w.repeat_every_weeks, w.status
        FROM plants p
        JOIN planting_windows w USING (plant_id)
        WHERE w.city = ? AND list_contains(?, p.common_name)
        ORDER BY p.common_name, w.outdoor_start
    """, [city, list(names)])
    columns = [c[0] for c in result.description]
    rows = [dict(zip(columns, row)) for row in result.fetchall()]
    groups = [list(g) for _, g in groupby(rows, key=lambda r: r["common_name"])]
    return [(windows[0], windows) for windows in groups]


def week_plan(con, city, names, today):
    """One entry per plant, in name order: its details, actions and any warning."""
    forecast = con.execute("""
        SELECT date::DATE, temp_min FROM six_weeks_weather
        WHERE city = ? AND date >= ? AND date < ? AND temp_min IS NOT NULL
        ORDER BY date
    """, [city, today, today + timedelta(days=10)]).fetchall()

    plan = []
    for plant, windows in load_plants(con, city, names):
        actions = plant_actions(plant, windows, today)
        goes_outside = actions[0][0] in ACTIVE and actions[0][0] != START_INDOORS
        warning = None
        if goes_outside:
            warning = frost_warning(plant, forecast) if forecast else "No forecast: check for frost"
        plan.append({"plant": plant, "windows": windows, "actions": actions, "warning": warning, "freeze": first_freeze(plant, forecast) if goes_outside else None,
                     "next_start": next_start(windows, today)})
    return plan

# saved_plan.py
# What someone comes back to: their city, picked plants and bed. It's saved in the
# browser and carried in a shared link. Both can hold anything (an old version, a
# typo, a plant since removed), so everything is checked here. No Dash code.

from urllib.parse import parse_qs

from dashboard.almanac import plants_shown

DEFAULT_CITY = "Portland"
MAX_WIDTH, MAX_LENGTH = 20, 40  # feet
MAX_COUNT = 999

# Saved with every plan and link. Raise it when old plans need changing to make sense.
# 1 (never written down): a count was how many squares. 2: a count is how many plants.
# 3: added the unit. Older plans have none, so they open in °F.
# 4: added where moved blocks go, and what the bed is arranged by. Older plans have neither.
VERSION = 4

ARRANGE = ["height", "size", "time"]  # the first is the default
MOST_PLACES = 100  # moved blocks in a bed: more than anyone would place by hand. A link can hold any number, and each takes time to lay out


def counts_are_squares(saved, plant_ids):
    """Whether this plan has counts from version 1, for plants that still exist. For a few hours plans were saved without a
    version though their counts were plants: those have a mode, which version 1 didn't."""
    bed = saved.get("bed") if isinstance(saved, dict) else None
    if not isinstance(bed, dict) or not isinstance(bed.get("counts"), dict):
        return False
    return bool(bed["counts"].keys() & plant_ids.keys()) and str(saved.get("version") or 1) == "1" and "mode" not in bed


def whole(value, low, high):
    """value as a whole number from low to high, or None."""
    try:
        number = int(str(value))
    except ValueError:
        return None
    return number if low <= number <= high else None


def places(at, plant_ids):
    """{name: [[row, col, feet along the bed], ...]} for the blocks someone moved. planner.py
    checks whether each still fits."""
    kept, room = {}, MOST_PLACES
    for name, spots in (at.items() if isinstance(at, dict) else ()):
        if name in plant_ids and isinstance(spots, list):
            spots = [[whole(spot[0], 0, MAX_WIDTH - 1), whole(spot[1], 0, MAX_LENGTH - 1), whole(spot[2], 1, MAX_LENGTH)]
                     for spot in spots[:room] if isinstance(spot, list) and len(spot) == 3]
            if spots := [spot for i, spot in enumerate(spots) if None not in spot and spot not in spots[:i]]:
                kept[name] = spots
                room -= len(spots)
    return kept


def clean(saved, cities, plant_ids):
    """A complete plan from whatever was saved. Anything unusable falls back to its default.
    Version 1 counts are dropped, so each plant goes back to its starting count.
    plant_ids is {name: plant_id} for every plant there is."""
    saved = saved if isinstance(saved, dict) else {}
    plants = saved.get("plants") if isinstance(saved.get("plants"), list) else []
    bed = saved.get("bed") if isinstance(saved.get("bed"), dict) else {}
    counts = bed.get("counts") if isinstance(bed.get("counts"), dict) and not counts_are_squares(saved, plant_ids) else {}
    counts = {name: whole(n, 0, MAX_COUNT) for name, n in counts.items() if name in plant_ids}
    return {
        "city": saved.get("city") if saved.get("city") in list(cities) else DEFAULT_CITY,
        "unit": "C" if saved.get("unit") == "C" else "F",
        "plants": sorted({p for p in plants if isinstance(p, str) and p in plant_ids}),
        "bed": {
            "width": whole(bed.get("width"), 1, MAX_WIDTH) or 4,
            "length": whole(bed.get("length"), 1, MAX_LENGTH) or 8,
            "mode": bed["mode"] if bed.get("mode") in ("up", "free") else "out",
            # The browser leaves out a count that is still the plant's starting one
            "counts": {name: n for name, n in counts.items() if n is not None},
            # Only there when they're used, so a plain plan and its link stay short
            **({"arrange": bed["arrange"]} if bed.get("arrange") in ARRANGE[1:] else {}),
            **({"at": at} if (at := places(bed.get("at"), plant_ids)) else {}),
        },
    }


# ── Shared links ──────────────────────────────────────────────────────────────
# ?city=bend&plants=1,2,14&bed=4x8&grow=up&n=1:2,2:2&by=size&at=1:0.4.2,2:3.0.1&t=c&v=4
# Plants are plant_ids from plants.csv. n is how many of each, unless it's the plant's starting count.
# at is where moved blocks go: the row and column of the north-west corner, and how far it reaches along the bed.
def slug(city):
    return city.lower().replace(" ", "-")


def to_link(plan, plant_ids):
    """The query for a link that holds the whole plan."""
    parts = [f"city={slug(plan['city'])}"]
    if plan["plants"]:
        parts.append(f"plants={','.join(str(i) for i in sorted(plant_ids[p] for p in plan['plants']))}")
    bed = plan["bed"]
    parts.append(f"bed={bed['width']}x{bed['length']}")
    if bed["mode"] != "out":
        parts.append(f"grow={bed['mode']}")
    shown = plants_shown(plan["plants"])
    counts = sorted((plant_ids[p], n) for p, n in bed["counts"].items() if p in shown)
    if counts:
        parts.append(f"n={','.join(f'{i}:{n}' for i, n in counts)}")
    if "arrange" in bed:
        parts.append(f"by={bed['arrange']}")
    spots = [f"{plant_ids[p]}:{'.'.join(map(str, spot))}" for p in shown for spot in bed.get("at", {}).get(p, [])]
    if spots:
        parts.append(f"at={','.join(spots)}")
    if plan["unit"] == "C":
        parts.append("t=c")
    parts.append(f"v={VERSION}")
    return "?" + "&".join(parts)


def from_link(query, cities, plant_ids):
    """What a link says, for clean() to check, or None if the address doesn't hold a plan.
    Unknown ids are dropped."""
    given = {key: values[0] for key, values in parse_qs((query or "").lstrip("?")).items()}
    names = {str(i): name for name, i in plant_ids.items()}
    width, _, length = given.get("bed", "").partition("x")
    counts = dict(pair.split(":", 1) for pair in given.get("n", "").split(",") if ":" in pair)
    plan = {
        "city": {slug(c): c for c in cities}.get(given.get("city", "").lower()),
        "plants": [names[i] for i in given.get("plants", "").split(",") if i in names],
        "bed": {"width": width, "length": length, "counts": {names[i]: n for i, n in counts.items() if i in names}},
        "version": given.get("v"),
        "unit": given.get("t", "").upper(),
    }
    plan["bed"]["arrange"] = given.get("by", "").lower()
    plan["bed"]["at"] = {}
    for part in given.get("at", "").split(","):
        i, _, spot = part.partition(":")
        if i in names:
            plan["bed"]["at"].setdefault(names[i], []).append(spot.split("."))
    if "grow" in given:
        plan["bed"]["mode"] = given["grow"].lower()
    # ?utm_source=... or a mangled link shouldn't wipe what's saved
    is_plan = plan["city"] or plan["plants"] or plan["bed"]["counts"] or (
        whole(width, 1, MAX_WIDTH) and whole(length, 1, MAX_LENGTH))
    return plan if is_plan else None

# saved_plan.py
# What someone comes back to: their city, picked plants and beds. It's saved in the
# browser and carried in a shared link. Both can hold anything (an old version, a
# typo, a plant since removed), so everything is checked here. No Dash code.

from urllib.parse import parse_qs, quote

from dashboard.almanac import plants_shown
from dashboard.planner import EDGES

DEFAULT_CITY = "Portland"
MAX_WIDTH, MAX_LENGTH = 20, 40  # feet
MAX_COUNT = 999

# Saved with every plan and link. Raise it when old plans need changing to make sense.
# 1 (never written down): a count was how many squares. 2: a count is how many plants.
# 3: added the unit. Older plans have none, so they open in °F.
# 4: added where moved blocks go, and what the bed is arranged by. Older plans have neither.
# 5: several beds instead of one, with names, marked squares and the side the water is on. An older plan opens as one bed.
VERSION = 5

ARRANGE = ["height", "size", "time", "water"]  # the first is the default
MOST_BEDS = 8
MAX_NAME = 30  # letters
MAX_LINK = 3000  # characters. The server refuses an address of about 4,000, and some apps lengthen one by rewriting its commas
MOST_PLACES = 100  # moved blocks in a plan: more than anyone would place by hand. A link can hold any number, and each takes time to lay out


def beds_of(saved):
    """The beds in a saved plan, unchecked. Before version 5 there was only one."""
    if not isinstance(saved, dict):
        return []
    beds = saved["beds"] if isinstance(saved.get("beds"), list) else [saved.get("bed")]
    return [bed for bed in beds[:MOST_BEDS] if isinstance(bed, dict)]


def counts_are_squares(saved, plant_ids):
    """Whether this plan has counts from version 1, for plants that still exist. For a few hours plans were saved without a
    version though their counts were plants: those have a mode, which version 1 didn't."""
    bed = next(iter(beds_of(saved)), {})
    if not isinstance(bed.get("counts"), dict):
        return False
    return bool(bed["counts"].keys() & plant_ids.keys()) and str(saved.get("version") or 1) == "1" and "mode" not in bed


def whole(value, low, high):
    """value as a whole number from low to high, or None."""
    try:
        number = int(str(value))
    except ValueError:
        return None
    return number if low <= number <= high else None


def places(at, plant_ids, room):
    """{name: [[row, col, feet along the bed], ...]} for the blocks someone moved. planner.py
    checks whether each still fits. room is how many more this plan may have."""
    kept = {}
    for name, spots in (at.items() if isinstance(at, dict) else ()):
        if name in plant_ids and isinstance(spots, list):
            spots = [[whole(spot[0], 0, MAX_WIDTH - 1), whole(spot[1], 0, MAX_LENGTH - 1), whole(spot[2], 1, MAX_LENGTH)]
                     for spot in spots[:room] if isinstance(spot, list) and len(spot) == 3]
            if spots := [spot for i, spot in enumerate(spots) if None not in spot and spot not in spots[:i]]:
                kept[name] = spots
                room -= len(spots)
    return kept


def squares(marked, width, length, taken=()):
    """The squares inside this bed, as [[row, col], ...], each once."""
    found = [[whole(at[0], 0, width - 1), whole(at[1], 0, length - 1)]
             for at in (marked[:MAX_WIDTH * MAX_LENGTH] if isinstance(marked, list) else ()) if isinstance(at, list) and len(at) == 2]
    return [list(at) for at in sorted({tuple(at) for at in found if None not in at} - {tuple(at) for at in taken})]


def clean_bed(bed, number, plant_ids, picked, room, old_counts):
    """One bed, with only what's usable."""
    counts = bed.get("counts") if isinstance(bed.get("counts"), dict) and not old_counts else {}
    counts = {name: whole(n, 0, MAX_COUNT) for name, n in counts.items() if name in plant_ids}
    width, length = whole(bed.get("width"), 1, MAX_WIDTH) or 4, whole(bed.get("length"), 1, MAX_LENGTH) or 8
    name = " ".join(bed["name"].split())[:MAX_NAME].strip() if isinstance(bed.get("name"), str) else ""
    plants = bed.get("plants") if isinstance(bed.get("plants"), list) else []
    path = squares(bed.get("path"), width, length)
    extra = {
        # Only there when they're used, so a plain plan and its link stay short
        "arrange": bed.get("arrange") if bed.get("arrange") in ARRANGE[1:] else None,
        "water": bed.get("water") if bed.get("water") in EDGES[1:] else None,
        "at": places(bed.get("at"), plant_ids, room),
        "path": path,
        "keep": squares(bed.get("keep"), width, length, path),
        "plants": sorted({p for p in plants if isinstance(p, str) and p in picked}),
    }
    return {
        "name": name or f"Bed {number}",
        "width": width,
        "length": length,
        "mode": bed["mode"] if bed.get("mode") in ("up", "free") else "out",
        # The browser leaves out a count that is still the plant's starting one
        "counts": {name: n for name, n in counts.items() if n is not None},
        **{key: value for key, value in extra.items() if value},
    }


def clean(saved, cities, plant_ids):
    """A complete plan from whatever was saved. Anything unusable falls back to its default.
    Version 1 counts are dropped, so each plant goes back to its starting count.
    plant_ids is {name: plant_id} for every plant there is."""
    old_counts = counts_are_squares(saved, plant_ids)
    found = beds_of(saved) or [{}]
    saved = saved if isinstance(saved, dict) else {}
    plants = saved.get("plants") if isinstance(saved.get("plants"), list) else []
    plants = sorted({p for p in plants if isinstance(p, str) and p in plant_ids})
    beds, room = [], MOST_PLACES
    for number, bed in enumerate(found, 1):
        beds.append(clean_bed(bed, number, plant_ids, plants, room, old_counts))
        room -= sum(map(len, beds[-1].get("at", {}).values()))
    return {
        "city": saved.get("city") if saved.get("city") in list(cities) else DEFAULT_CITY,
        "unit": "C" if saved.get("unit") == "C" else "F",
        "plants": plants,
        "beds": beds,
    }


# ── Shared links ──────────────────────────────────────────────────────────────
# ?city=bend&plants=1,2,14&bed=4x8&grow=up&n=1:2,2:2&by=size&at=1:0.4.2,2:3.0.1&path=0.3,1.3&bed2=3x6&in2=14&t=c&v=5
# Plants are plant_ids from plants.csv. n is how many of each, unless it's the plant's starting count.
# at is where moved blocks go: the row and column of the north-west corner, and how far it reaches along the bed.
# path and keep are marked squares, by row and column: 0.3-5 is three squares along a row. by=water works from
# the side in water. The first bed's parts have no number. The rest have theirs: bed2, n2, name2. in2 is the
# plants in bed 2; every other plant is in the first bed.
def slug(city):
    return city.lower().replace(" ", "-")


def runs(marked):
    """[[0, 3], [0, 4], [1, 3]] as '0.3-4,1.3'."""
    said = []
    for row, col in sorted(marked):
        if said and said[-1][0] == row and said[-1][2] == col - 1:
            said[-1][2] = col
        else:
            said.append([row, col, col])
    return ",".join(f"{row}.{first}" if first == last else f"{row}.{first}-{last}" for row, first, last in said)


def from_runs(text):
    marked = []
    for part in text.split(","):
        row, _, cols = part.partition(".")
        first, _, last = cols.partition("-")
        first = whole(first, 0, MAX_LENGTH - 1)
        last = whole(last, 0, MAX_LENGTH - 1) if last else first
        if first is not None and last is not None:
            marked += [[row, col] for col in range(first, last + 1)]
    return marked


def to_link(plan, plant_ids):
    """The query for a link that holds the whole plan."""
    def ids(plants):
        return ",".join(str(i) for i in sorted(plant_ids[p] for p in plants))

    parts = [f"city={slug(plan['city'])}"]
    if plan["plants"]:
        parts.append(f"plants={ids(plan['plants'])}")
    shown = plants_shown(plan["plants"])
    for number, bed in enumerate(plan["beds"], 1):
        n = "" if number == 1 else number
        parts.append(f"bed{n}={bed['width']}x{bed['length']}")
        if bed["name"] != f"Bed {number}":
            parts.append(f"name{n}={quote(bed['name'], safe='')}")
        if inside := [p for p in bed.get("plants", []) if p in plan["plants"]]:
            parts.append(f"in{n}={ids(inside)}")
        if bed["mode"] != "out":
            parts.append(f"grow{n}={bed['mode']}")
        if counts := sorted((plant_ids[p], count) for p, count in bed["counts"].items() if p in shown):
            parts.append(f"n{n}={','.join(f'{i}:{count}' for i, count in counts)}")
        if "arrange" in bed:
            parts.append(f"by{n}={bed['arrange']}")
        if "water" in bed:
            parts.append(f"water{n}={bed['water']}")
        if spots := [f"{plant_ids[p]}:{'.'.join(map(str, spot))}" for p in shown for spot in bed.get("at", {}).get(p, [])]:
            parts.append(f"at{n}={','.join(spots)}")
        parts += [f"{key}{n}={runs(bed[key])}" for key in ("path", "keep") if bed.get(key)]
    if plan["unit"] == "C":
        parts.append("t=c")
    parts.append(f"v={VERSION}")
    return "?" + "&".join(parts)


def from_link(query, cities, plant_ids):
    """What a link says, for clean() to check, or None if the address doesn't hold a plan.
    Unknown ids are dropped."""
    given = {key: values[0] for key, values in parse_qs((query or "").lstrip("?")).items()}
    names = {str(i): name for name, i in plant_ids.items()}

    def plants(key):
        return [names[i] for i in given.get(key, "").split(",") if i in names]

    beds, sized = [], False
    for number in range(1, MOST_BEDS + 1):
        n = "" if number == 1 else str(number)
        if n and f"bed{n}" not in given:
            break
        width, _, length = given.get(f"bed{n}", "").partition("x")
        sized = sized or bool(whole(width, 1, MAX_WIDTH) and whole(length, 1, MAX_LENGTH))
        counts = dict(pair.split(":", 1) for pair in given.get(f"n{n}", "").split(",") if ":" in pair)
        at = {}
        for part in given.get(f"at{n}", "").split(","):
            i, _, spot = part.partition(":")
            if i in names:
                at.setdefault(names[i], []).append(spot.split("."))
        beds.append({
            "name": given.get(f"name{n}"), "width": width, "length": length, "plants": plants(f"in{n}"),
            "counts": {names[i]: count for i, count in counts.items() if i in names},
            "arrange": given.get(f"by{n}", "").lower(), "water": given.get(f"water{n}", "").lower(), "at": at,
            "path": from_runs(given.get(f"path{n}", "")), "keep": from_runs(given.get(f"keep{n}", "")),
            **({"mode": given[f"grow{n}"].lower()} if f"grow{n}" in given else {}),
        })
    plan = {
        "city": {slug(c): c for c in cities}.get(given.get("city", "").lower()),
        "plants": plants("plants"),
        "beds": beds,
        "version": given.get("v"),
        "unit": given.get("t", "").upper(),
    }
    # ?utm_source=... or a mangled link shouldn't wipe what's saved
    return plan if plan["city"] or plan["plants"] or beds[0]["counts"] or sized else None

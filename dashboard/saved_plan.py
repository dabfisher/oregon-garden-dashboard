# saved_plan.py
# What someone comes back to: their city, picked plants and bed. It's saved in the
# browser and carried in a shared link. Both can hold anything (an old version, a
# typo, a plant since removed), so everything is checked here. No Dash code.

DEFAULT_CITY = "Portland"
MAX_WIDTH, MAX_LENGTH = 20, 40  # feet
MAX_COUNT = 99


def whole(value, low, high):
    """value as a whole number from low to high, or None."""
    try:
        number = int(str(value))
    except ValueError:
        return None
    return number if low <= number <= high else None


def clean(saved, cities, plant_ids):
    """A complete plan from whatever was saved. Anything unusable falls back to its default.
    plant_ids is {name: plant_id} for every plant there is."""
    saved = saved if isinstance(saved, dict) else {}
    plants = saved.get("plants") if isinstance(saved.get("plants"), list) else []
    bed = saved.get("bed") if isinstance(saved.get("bed"), dict) else {}
    counts = bed.get("counts") if isinstance(bed.get("counts"), dict) else {}
    counts = {name: whole(n, 0, MAX_COUNT) for name, n in counts.items() if name in plant_ids}
    return {
        "city": saved.get("city") if saved.get("city") in list(cities) else DEFAULT_CITY,
        "plants": sorted({p for p in plants if isinstance(p, str) and p in plant_ids}),
        "bed": {
            "width": whole(bed.get("width"), 1, MAX_WIDTH) or 4,
            "length": whole(bed.get("length"), 1, MAX_LENGTH) or 8,
            "counts": {name: n for name, n in counts.items() if n is not None},
        },
    }

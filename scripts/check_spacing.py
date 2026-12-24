# check_spacing.py
# Checks data/plant_spacing.csv and data/plant_water.csv, and prints a summary. Fails if anything is wrong.
#   python scripts/check_spacing.py

import sys
from pathlib import Path

import pandas as pd

DATA = Path(__file__).resolve().parent.parent / "data"
CONFIDENCE = ["sourced", "derived", "estimated"]
WATER_NEEDS = ["low", "medium", "high"]


def count_from_inches(in_row, between_rows=None):
    """Plants per square foot from published inches: see docs/SPACING.md."""
    if between_rows:
        return 144 / in_row / between_rows
    for inches, count in [(3, 16), (4, 9), (6, 4), (8.5, 2), (12, 1)]:
        if in_row <= inches:
            return count
    return 144 / in_row ** 2


def checker(table, found):
    """A function that adds a sentence to found, naming the plants in the bad rows."""
    def check(bad, what):
        if bad.any():
            found.append(f"{what}: plant_id {', '.join(str(i) for i in table.loc[bad, 'plant_id'])}")
    return check


def source_problems(table, plants, name):
    """What's wrong with the plants listed and where their numbers came from. The same rules for both tables."""
    found = []
    check = checker(table, found)
    ids = set(plants["plant_id"])
    if missing := sorted(ids - set(table["plant_id"])):
        found.append(f"no {name} row: plant_id {', '.join(map(str, missing))}")
    check(~table["plant_id"].isin(ids), "not in plants.csv")
    check(table["plant_id"].duplicated(), "listed twice")

    sourced = table["confidence"] != "estimated"
    check(~table["confidence"].isin(CONFIDENCE), "unknown confidence")
    check(sourced & ~table["source_url"].str.startswith("https://", na=False), "no source_url")
    check(sourced & table["source"].isna(), "no source name")
    check(~sourced & table["source_url"].notna(), "estimated, but names a source")
    check(table["notes"].isna(), "no note")

    # Each source has one address, so a link pasted beside the wrong name shows up
    links = {}
    for names, urls in table.loc[table["source_url"].notna(), ["source", "source_url"]].fillna("").values:
        for source, url in zip(names.split("; "), urls.split("; "), strict=False):
            links.setdefault(source, set()).add(url)
    return found + [f"{source} has {len(urls)} addresses" for source, urls in links.items() if len(urls) > 1]


def water_problems(water, plants):
    """Everything wrong with the water table, as sentences."""
    found = source_problems(water, plants, "water")
    checker(water, found)(~water["water_need"].isin(WATER_NEEDS), "water_need isn't low, medium or high")
    return found


def problems(spacing, plants):
    """Everything wrong with the spacing table, as sentences."""
    found = source_problems(spacing, plants, "spacing")
    check = checker(spacing, found)

    ground, vertical = spacing["ground_per_sq_ft"], spacing["vertical_per_sq_ft"]
    # 0.02 is one plant in 50 squares; 16 is the most a square foot chart plants
    check(~ground.between(0.02, 16), "ground_per_sq_ft is missing or outside 0.02 to 16")
    check(vertical.notna() & ~vertical.between(0.02, 16), "vertical_per_sq_ft is outside 0.02 to 16")
    check(vertical < ground, "takes more room on a trellis than on the ground")
    for column in ["in_row_in", "between_rows_in"]:
        check(spacing[column].notna() & ~spacing[column].between(1, 144), f"{column} is outside 1 to 144 inches")

    # A derived count must match its inches, either as rows or as plants spaced evenly
    def matches(row):
        by_area = count_from_inches(row["in_row_in"], row["between_rows_in"]) if pd.notna(row["between_rows_in"]) else None
        return any(n and abs(n - row["ground_per_sq_ft"]) < 0.002 for n in (count_from_inches(row["in_row_in"]), by_area))

    check((spacing["confidence"] == "derived") & ~spacing.apply(matches, axis=1), "ground_per_sq_ft doesn't match its inches")
    return found


def biggest_changes(spacing, plants, n=20):
    """The plants whose space changed most from the old square_feet_needed, as a ratio."""
    both = plants.merge(spacing, on="plant_id")
    both["now"] = 1 / both["ground_per_sq_ft"]
    ratio = both["now"] / both["square_feet_needed"]
    both["change"] = ratio.where(ratio >= 1, 1 / ratio)
    return both.sort_values(["change", "plant_id"], ascending=[False, True]).head(n)


if __name__ == "__main__":
    spacing = pd.read_csv(DATA / "plant_spacing.csv")
    plants = pd.read_csv(DATA / "plants.csv")
    if found := problems(spacing, plants):
        sys.exit("plant_spacing.csv has problems:\n  " + "\n  ".join(found))

    water = pd.read_csv(DATA / "plant_water.csv")
    if found := water_problems(water, plants):
        sys.exit("plant_water.csv has problems:\n  " + "\n  ".join(found))

    print("Water needs: " + ", ".join(f"{(water['water_need'] == need).sum()} {need}" for need in WATER_NEEDS))
    print("  " + ", ".join(f"{(water['confidence'] == c).sum()} {c}" for c in CONFIDENCE))
    print(f"\nSpacing: {len(spacing)} plants, no problems")
    counts = spacing["confidence"].value_counts()
    print("  " + ", ".join(f"{counts.get(c, 0)} {c}" for c in CONFIDENCE))
    print(f"  {spacing['vertical_per_sq_ft'].notna().sum()} have a count for a trellis, stake or cage")
    print("\n20 biggest changes, in square feet per plant")
    for _, p in biggest_changes(spacing, plants).iterrows():
        print(f"  {p['common_name']:<22} {p['square_feet_needed']:>3} -> {p['now']:<6.3g} {p['confidence']}")

# check_spacing.py
# Checks data/plant_spacing.csv and prints a summary. Fails if anything is wrong.
#   python scripts/check_spacing.py

import sys
from pathlib import Path

import pandas as pd

DATA = Path(__file__).resolve().parent.parent / "data"
CONFIDENCE = ["sourced", "derived", "estimated"]


def count_from_inches(in_row, between_rows=None):
    """Plants per square foot from published inches: see docs/SPACING.md."""
    if between_rows:
        return 144 / in_row / between_rows
    for inches, count in [(3, 16), (4, 9), (6, 4), (8.5, 2), (12, 1)]:
        if in_row <= inches:
            return count
    return 144 / in_row ** 2


def problems(spacing, plants):
    """Everything wrong with the spacing table, as sentences."""
    found = []

    def check(bad, what):
        if bad.any():
            found.append(f"{what}: plant_id {', '.join(str(i) for i in spacing.loc[bad, 'plant_id'])}")

    ids = set(plants["plant_id"])
    if missing := sorted(ids - set(spacing["plant_id"])):
        found.append(f"no spacing row: plant_id {', '.join(map(str, missing))}")
    check(~spacing["plant_id"].isin(ids), "not in plants.csv")
    check(spacing["plant_id"].duplicated(), "listed twice")

    ground, vertical = spacing["ground_per_sq_ft"], spacing["vertical_per_sq_ft"]
    # 0.02 is one plant in 50 squares; 16 is the most a square foot chart plants
    check(~ground.between(0.02, 16), "ground_per_sq_ft is missing or outside 0.02 to 16")
    check(vertical.notna() & ~vertical.between(0.02, 16), "vertical_per_sq_ft is outside 0.02 to 16")
    check(vertical < ground, "takes more room on a trellis than on the ground")
    for column in ["in_row_in", "between_rows_in"]:
        check(spacing[column].notna() & ~spacing[column].between(1, 144), f"{column} is outside 1 to 144 inches")

    sourced = spacing["confidence"] != "estimated"
    check(~spacing["confidence"].isin(CONFIDENCE), "unknown confidence")
    check(sourced & ~spacing["source_url"].str.startswith("https://", na=False), "no source_url")
    check(sourced & spacing["source"].isna(), "no source name")
    check(~sourced & spacing["source_url"].notna(), "estimated, but names a source")
    check(spacing["notes"].isna(), "no note")

    # Each source has one address, so a link pasted beside the wrong name shows up
    links = {}
    for names, urls in spacing.loc[spacing["source_url"].notna(), ["source", "source_url"]].fillna("").values:
        for name, url in zip(names.split("; "), urls.split("; "), strict=False):
            links.setdefault(name, set()).add(url)
    found += [f"{name} has {len(urls)} addresses" for name, urls in links.items() if len(urls) > 1]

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

    print(f"{len(spacing)} plants, no problems")
    counts = spacing["confidence"].value_counts()
    print("  " + ", ".join(f"{counts.get(c, 0)} {c}" for c in CONFIDENCE))
    print(f"  {spacing['vertical_per_sq_ft'].notna().sum()} have a count for a trellis, stake or cage")
    print("\n20 biggest changes, in square feet per plant")
    for _, p in biggest_changes(spacing, plants).iterrows():
        print(f"  {p['common_name']:<22} {p['square_feet_needed']:>3} -> {p['now']:<6.3g} {p['confidence']}")

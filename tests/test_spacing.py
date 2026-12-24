"""Checks on data/plant_spacing.csv and data/plant_water.csv, and that the checks catch bad rows."""

import sys
from pathlib import Path

import duckdb
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from check_spacing import biggest_changes, problems, water_problems

SPACING = pd.read_csv(ROOT / "data" / "plant_spacing.csv")
WATER = pd.read_csv(ROOT / "data" / "plant_water.csv")
PLANTS = pd.read_csv(ROOT / "data" / "plants.csv")


def test_the_spacing_table_is_sound():
    assert problems(SPACING, PLANTS) == []


@pytest.mark.parametrize("plant_id, column, value, said", [
    (1, "ground_per_sq_ft", None, "ground_per_sq_ft is missing"),
    (1, "ground_per_sq_ft", 40, "outside 0.02 to 16"),
    (1, "vertical_per_sq_ft", 0.1, "more room on a trellis"),
    (1, "in_row_in", 2000, "in_row_in"),
    (1, "source_url", None, "no source_url"),
    (1, "confidence", "guess", "unknown confidence"),
    (69, "source_url", "https://example.com", "estimated, but names a source"),
    (1, "notes", None, "no note"),
    (85, "ground_per_sq_ft", 4, "doesn't match its inches"),
    (187, "in_row_in", 36, "doesn't match its inches"),
    (5, "source_url", "https://example.com", "has 2 addresses"),
    (1, "plant_id", 2, "listed twice"),
    (1, "plant_id", 9999, "not in plants.csv"),
])
def test_bad_rows_are_caught(plant_id, column, value, said):
    bad = SPACING.copy()
    bad.loc[bad["plant_id"] == plant_id, column] = value
    assert any(said in problem for problem in problems(bad, PLANTS))


def test_a_missing_plant_is_caught():
    assert problems(SPACING[SPACING["plant_id"] != 1], PLANTS) == ["no spacing row: plant_id 1"]


@pytest.mark.parametrize("name, ground, vertical", [
    ("Carrot", 16, None), ("Lettuce", 4, None), ("Bush Bean", 9, None), ("Broccoli", 1, None),
    ("Cabbage", 1, None), ("Jalapeno", 1, None), ("Potato", 1, None), ("Garlic", 9, None), ("Radish", 16, None), ("Pea", 9, 9),
    ("Tomato", 0.33, 1), ("Cucumber", 0.444, 2), ("Pole Bean", 0.444, 8), ("Pumpkin", 0.042, None),
])
def test_well_known_counts(name, ground, vertical):
    """Read from the charts by hand, so a shifted row or column can't slip in."""
    row = SPACING.set_index("plant_id").loc[PLANTS.set_index("common_name").loc[name, "plant_id"]]
    assert row["ground_per_sq_ft"] == ground
    assert pd.isna(row["vertical_per_sq_ft"]) if vertical is None else row["vertical_per_sq_ft"] == vertical


def test_trellis_counts_match_their_sources():
    """Read from each cited chart by hand. On wires, a berry or grape takes its row length by 1 foot."""
    by_name = SPACING.merge(PLANTS[["plant_id", "common_name"]]).set_index("common_name")
    climbers = by_name[by_name["vertical_per_sq_ft"].notna() & (by_name["confidence"] != "estimated")]
    wires = climbers[climbers["notes"].str.contains("On wires|trellised hedgerow")]
    assert len(wires) == 7
    assert (wires["vertical_per_sq_ft"] - 12 / wires["in_row_in"]).abs().max() < 0.001
    charts = {
        2: ["Cucumber", "Sweet Pea"], 8: ["Pole Bean"], 9: ["Pea", "Snap Pea", "Snow Pea", "Shelling Pea"],
        1: ["Tomato", "Cherry Tomato", "Roma Tomato", "Heirloom Tomato"],
        0.5: ["Winter Squash", "Acorn Squash", "Butternut Squash", "Delicata Squash", "Spaghetti Squash", "Kabocha Squash",
              "Watermelon", "Cantaloupe", "Honeydew"],
    }
    expected = {name: count for count, names in charts.items() for name in names}
    assert climbers.drop(wires.index)["vertical_per_sq_ft"].to_dict() == expected


def test_vines_on_the_ground_match_the_published_rows():
    """A derived vine is 144 square inches over (in the row x between rows)."""
    vines = SPACING[SPACING["notes"].str.contains("Vine on the ground")]
    assert len(vines) == 11
    worked_out = 144 / vines["in_row_in"] / vines["between_rows_in"]
    assert (worked_out - vines["ground_per_sq_ft"]).abs().max() < 0.001


def test_biggest_changes_are_ranked():
    top = biggest_changes(SPACING, PLANTS)
    assert len(top) == 20 and top["change"].is_monotonic_decreasing


def test_the_database_has_the_spacing():
    con = duckdb.connect(str(ROOT / "data" / "weather.db"), read_only=True)
    rows, matched, blanks = con.execute("""
        SELECT COUNT(*), COUNT(p.plant_id), COUNT(*) FILTER (s.vertical_per_sq_ft IS NULL)
        FROM plant_spacing s LEFT JOIN plants p USING (plant_id)
    """).fetchone()
    con.close()
    assert rows == matched == len(PLANTS)
    assert blanks == SPACING["vertical_per_sq_ft"].isna().sum()  # still blank, not zero


def test_the_water_table_is_sound():
    assert water_problems(WATER, PLANTS) == []


@pytest.mark.parametrize("plant_id, column, value, said", [
    (1, "water_need", "wet", "isn't low, medium or high"),
    (1, "water_need", None, "isn't low, medium or high"),
    (1, "source_url", None, "no source_url"),
    (1, "source_url", "https://example.com", "has 2 addresses"),
    (48, "source_url", "https://example.com", "estimated, but names a source"),
    (1, "confidence", "guess", "unknown confidence"),
    (1, "notes", None, "no note"),
    (1, "plant_id", 2, "listed twice"),
    (1, "plant_id", 9999, "no water row: plant_id 1"),
])
def test_bad_water_rows_are_caught(plant_id, column, value, said):
    bad = WATER.copy()
    bad.loc[bad["plant_id"] == plant_id, column] = value
    assert any(said in problem for problem in water_problems(bad, PLANTS))


@pytest.mark.parametrize("need, names", [
    ("low", ["Tomato", "Bush Bean", "Zucchini", "Watermelon", "Rosemary", "Lavender", "Asparagus", "Grape", "Zinnia"]),
    ("medium", ["Carrot", "Pepper", "Cucumber", "Potato", "Basil", "Garlic", "Strawberry", "Raspberry", "Hosta"]),
    ("high", ["Lettuce", "Sweet Corn", "Broccoli", "Kale", "Pea", "Onion", "Celery", "Spinach", "Mint", "Blueberry"]),
])
def test_well_known_water_needs(need, names):
    """Read from the sources by hand, so a shifted row can't slip in."""
    by_name = WATER.merge(PLANTS[["plant_id", "common_name"]]).set_index("common_name")["water_need"]
    assert {name: by_name[name] for name in names} == dict.fromkeys(names, need)


def test_the_database_has_the_water_needs():
    con = duckdb.connect(str(ROOT / "data" / "weather.db"), read_only=True)
    matched, needs = con.execute("SELECT COUNT(p.plant_id), LIST(DISTINCT water_need ORDER BY water_need) FROM plant_water JOIN plants p USING (plant_id)").fetchone()
    con.close()
    assert matched == len(PLANTS) and needs == ["high", "low", "medium"]

"""The bed planner's layout, for made-up plants and beds. No app, no database."""

import time
from pathlib import Path

import pandas as pd
import pytest

from dashboard.planner import FOOTPRINTS, TALL, plan_bed

TOMATO, PEPPER = ("Tomato", 4, True), ("Pepper", 2, True)
BASIL, LETTUCE, SQUASH = ("Basil", 1, False), ("Lettuce", 1, False), ("Zucchini", 9, False)
PLANTS = pd.read_csv(Path(__file__).resolve().parent.parent / "data" / "plants.csv")


def bed(width, length, *plants):
    """Plans a bed, and checks what must always be true."""
    plan = plan_bed(width, length, [(*plant, count) for plant, count in plants])
    squares = [(r, c) for b in plan["blocks"]
               for r in range(b["row"], b["row"] + b["deep"]) for c in range(b["col"], b["col"] + b["across"])]
    assert len(squares) == len(set(squares)), "two plants share a square"
    assert all(0 <= r < width and 0 <= c < length for r, c in squares), "a plant is outside the bed"
    assert plan["free"] == width * length - len(squares)
    assert len(plan["blocks"]) + sum(p["count"] for p in plan["left_out"]) == sum(count for _, count in plants)
    return plan


def rows_of(plan, name):
    return [b["row"] for b in plan["blocks"] if b["name"] == name]


def test_the_bed_in_the_design():
    plan = bed(4, 8, (BASIL, 4), (LETTUCE, 6), (PEPPER, 2), (TOMATO, 2))
    assert (plan["free"], plan["over"], plan["left_out"]) == (10, 0, [])
    places = [(b["name"], b["row"], b["col"]) for b in plan["blocks"]]
    assert places[:4] == [("Tomato", 0, 0), ("Tomato", 0, 2), ("Pepper", 0, 4), ("Pepper", 0, 5)]
    assert places[4:8] == [("Basil", 0, 6), ("Basil", 0, 7), ("Basil", 1, 6), ("Basil", 1, 7)]
    assert rows_of(plan, "Lettuce") == [2] * 6


def test_exact_fit():
    plan = bed(4, 4, (TOMATO, 4))
    assert (plan["free"], plan["over"], plan["left_out"]) == (0, 0, [])


def test_over_by_five():
    plan = bed(2, 4, (TOMATO, 2), (LETTUCE, 5))
    assert (plan["free"], plan["over"]) == (0, 5)
    assert plan["left_out"] == [{"name": "Lettuce", "count": 5, "reason": "no room left", "too_big": False}]


def test_block_too_big_for_a_narrow_bed():
    plan = bed(2, 20, (SQUASH, 1), (LETTUCE, 1))
    assert (plan["free"], plan["over"]) == (39, 0)
    assert plan["left_out"] == [
        {"name": "Zucchini", "count": 1, "reason": "needs 3 by 3 feet, and the bed is 2 by 20", "too_big": True}]


def test_enough_squares_but_the_wrong_shape():
    """8 of 9 squares wanted, but one 2 by 2 block leaves no room for another."""
    plan = bed(3, 3, (("Broccoli", 4, False), 2))
    assert (plan["free"], plan["over"]) == (5, 0)
    assert plan["left_out"] == [{"name": "Broccoli", "count": 1, "reason": "no room left", "too_big": False}]


@pytest.mark.parametrize("width, length, plants", [
    (4, 6, [(TOMATO, 2), (SQUASH, 1)]),
    (3, 5, [(TOMATO, 1), (PEPPER, 1), (SQUASH, 1)]),
])
def test_another_order_is_tried_before_giving_up(width, length, plants):
    """Tall plants along the north edge leave no 3 by 3 space, but another layout does."""
    assert bed(width, length, *plants)["left_out"] == []


def test_nothing_in_the_bed():
    for plants in ([], [(TOMATO, 0)]):
        assert bed(4, 8, *plants) == {"blocks": [], "left_out": [], "free": 32, "over": 0}


def test_one_square_bed():
    assert bed(1, 1, (LETTUCE, 1))["free"] == 0
    assert bed(1, 1, (LETTUCE, 3))["over"] == 2
    assert bed(1, 1, (PEPPER, 1))["left_out"][0]["reason"] == "needs 1 by 2 feet, and the bed is 1 by 1"


def test_two_square_plants_turn_to_fit():
    assert bed(1, 4, (PEPPER, 2))["free"] == 0
    assert bed(4, 1, (PEPPER, 2))["free"] == 0


def test_tall_plants_go_north():
    plan = bed(8, 4, (LETTUCE, 4), (("Broccoli", 4, False), 2), (("Snap Pea", 1, True), 4), (("Sweet Corn", 1, False), 4))
    assert max(rows_of(plan, "Snap Pea") + rows_of(plan, "Sweet Corn")) < min(rows_of(plan, "Broccoli"))
    # Corn is taller than a trellised squash, so it stays north of it
    plan = bed(8, 4, (("Winter Squash", 16, True), 1), (("Sweet Corn", 1, False), 4))
    assert max(rows_of(plan, "Sweet Corn")) < min(rows_of(plan, "Winter Squash"))


def test_big_before_small():
    plan = bed(8, 4, (LETTUCE, 4), (("Broccoli", 4, False), 2))
    assert max(rows_of(plan, "Broccoli")) < min(rows_of(plan, "Lettuce"))


def test_every_plant_has_a_footprint():
    assert set(PLANTS["square_feet_needed"]) <= set(FOOTPRINTS)
    for squares, (across, deep) in FOOTPRINTS.items():
        assert across * deep == squares
    assert TALL <= set(PLANTS["common_name"])


@pytest.mark.parametrize("count", [1, 99])
def test_the_biggest_bed_is_quick(count):
    plants = [((p.common_name, p.square_feet_needed, p.needs_support), count) for p in PLANTS.itertuples()]
    start = time.perf_counter()
    bed(20, 40, *plants)
    assert time.perf_counter() - start < 2

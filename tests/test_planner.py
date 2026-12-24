"""The bed planner's layout, for made-up plants and beds. No app, no database."""

import time
from pathlib import Path
from random import Random

import pandas as pd
import pytest

from dashboard.planner import TALL, plan_bed, space, spaces, squares_for

DATA = Path(__file__).resolve().parent.parent / "data"
PLANTS = pd.read_csv(DATA / "plants.csv").merge(pd.read_csv(DATA / "plant_spacing.csv"), on="plant_id")


def space_of(p):
    """As helpers.plant_spaces works it out."""
    return spaces(p.ground_per_sq_ft, None if pd.isna(p.vertical_per_sq_ft) else p.vertical_per_sq_ft, "so it pollinates" in p.notes)


def plant(name, per_sq_ft, needs_support=False, trellis=False):
    return name, space(per_sq_ft, trellis), needs_support


# Made-up counts, to try each block size
TOMATO, PEPPER = plant("Tomato", 0.25, True), plant("Pepper", 0.5, True)
BASIL, LETTUCE, SQUASH = plant("Basil", 1), plant("Lettuce", 1), plant("Zucchini", 0.11)
BROCCOLI, CARROT = plant("Broccoli", 0.25), plant("Carrot", 16)
CUCUMBER_UP, MELON_UP = plant("Cucumber", 1, True, trellis=True), plant("Cantaloupe", 0.5, True, trellis=True)


def bed(width, length, *plants, fixed=None, arrange="height", **more):
    """Plans a bed, and checks what must always be true."""
    plan = plan_bed(width, length, [(*plant, count) for plant, count in plants], fixed, arrange, **more)
    squares = [(r, c) for b in plan["blocks"]
               for r in range(b["row"], b["row"] + b["deep"]) for c in range(b["col"], b["col"] + b["across"])]
    assert len(squares) == len(set(squares)), "two plants share a square"
    assert all(0 <= r < width and 0 <= c < length for r, c in squares), "a plant is outside the bed"
    marked = {(r, c) for r, c in more.get("marked", ()) if r < width and c < length}
    assert not marked & set(squares), "a plant is on a square kept clear"
    assert plan["free"] == width * length - len(squares) - len(marked)
    planted = sum(b["plants"] for b in plan["blocks"])
    assert planted + sum(p["count"] for p in plan["left_out"]) == sum(count for _, count in plants)
    assert all(b["row"] == 0 and b["deep"] == 1 for b in plan["blocks"] if b["trellis"]), "a trellis away from the north edge"
    return plan


CORN = ("Sweet Corn", spaces(4, None, needs_block=True)["out"], False)


def corn_shape(plan):
    """(feet along the bed, feet deep, squares) of the corn"""
    corn = [b for b in plan["blocks"] if b["name"] == "Sweet Corn"]
    rows, cols = {b["row"] for b in corn}, {b["col"] for b in corn}
    return max(cols) - min(cols) + 1, max(rows) - min(rows) + 1, len(corn)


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
    assert plan["left_out"] == [{"name": "Lettuce", "count": 5, "reason": "no room left", "too_big": False, "trellis": False}]


def test_block_too_big_for_a_narrow_bed():
    plan = bed(2, 20, (SQUASH, 1), (LETTUCE, 1))
    assert (plan["free"], plan["over"]) == (39, 0)
    assert plan["left_out"] == [
        {"name": "Zucchini", "count": 1, "reason": "needs 3 by 3 feet, and the bed is 2 by 20", "too_big": True, "trellis": False}]


def test_enough_squares_but_the_wrong_shape():
    """8 of 9 squares wanted, but one 2 by 2 block leaves no room for another."""
    plan = bed(3, 3, (BROCCOLI, 2))
    assert (plan["free"], plan["over"]) == (5, 0)
    assert plan["left_out"] == [{"name": "Broccoli", "count": 1, "reason": "no room left", "too_big": False, "trellis": False}]


@pytest.mark.parametrize("width, length, plants", [
    (4, 6, [(TOMATO, 2), (SQUASH, 1)]),
    (3, 5, [(TOMATO, 1), (PEPPER, 1), (SQUASH, 1)]),
])
def test_another_order_is_tried_before_giving_up(width, length, plants):
    """Tall plants along the north edge leave no 3 by 3 space, but another layout does."""
    assert bed(width, length, *plants)["left_out"] == []


def test_five_zucchini_fit_if_one_is_turned():
    zucchini = plant("Zucchini", 0.167)
    assert bed(4, 8, (zucchini, 5))["left_out"] == []
    assert bed(4, 8, (zucchini, 6))["left_out"][0]["count"] == 1  # over, but still as full as it can be


def test_nothing_in_the_bed():
    for plants in ([], [(TOMATO, 0)]):
        assert bed(4, 8, *plants) == {"blocks": [], "left_out": [], "free": 32, "over": 0, "loose": [], "grouped": True}


def test_one_square_bed():
    assert bed(1, 1, (LETTUCE, 1))["free"] == 0
    assert bed(1, 1, (LETTUCE, 3))["over"] == 2
    assert bed(1, 1, (PEPPER, 1))["left_out"][0]["reason"] == "needs 1 by 2 feet, and the bed is 1 by 1"


def test_two_square_plants_turn_to_fit():
    assert bed(1, 4, (PEPPER, 2))["free"] == 0
    assert bed(4, 1, (PEPPER, 2))["free"] == 0


def test_tall_plants_go_north():
    plan = bed(8, 4, (LETTUCE, 4), (BROCCOLI, 2), (plant("Snap Pea", 1, True), 4), (plant("Sweet Corn", 1), 4))
    assert max(rows_of(plan, "Snap Pea") + rows_of(plan, "Sweet Corn")) < min(rows_of(plan, "Broccoli"))
    # Corn is taller than a trellised squash, so it stays north of it
    plan = bed(8, 4, (plant("Winter Squash", 0.067, True), 1), (plant("Sweet Corn", 1), 4))
    assert max(rows_of(plan, "Sweet Corn")) < min(rows_of(plan, "Winter Squash"))


def test_big_before_small():
    plan = bed(8, 4, (LETTUCE, 4), (BROCCOLI, 2))
    assert max(rows_of(plan, "Broccoli")) < min(rows_of(plan, "Lettuce"))


def test_sixteen_to_a_square():
    plan = bed(2, 2, (CARROT, 40))
    assert [b["plants"] for b in plan["blocks"]] == [16, 16, 8]  # part of a square takes a whole one
    assert plan["free"] == 1
    plan = bed(1, 2, (CARROT, 40))
    assert (plan["over"], plan["left_out"][0]["count"]) == (1, 8)


def test_a_vine_takes_nine_squares():
    plan = bed(3, 4, (SQUASH, 1), (LETTUCE, 3))
    assert (plan["blocks"][0]["across"], plan["blocks"][0]["deep"]) == (3, 3)
    assert plan["free"] == 0


@pytest.mark.parametrize("per_sq_ft, across, deep", [
    (16, 1, 1), (1, 1, 1), (0.922, 1, 1), (0.5, 1, 2), (0.444, 2, 2), (0.33, 2, 2), (0.25, 2, 2), (0.167, 2, 3),
    (0.115, 3, 3), (0.11, 3, 3), (0.067, 4, 4), (0.05, 4, 5), (0.042, 4, 6), (0.028, 6, 6), (0.02, 7, 8),
])
def test_fractions_round_up_to_a_block(per_sq_ft, across, deep):
    """One plant in 2.25 squares needs 3, and the nearest block is 2 by 2."""
    assert (space(per_sq_ft)["across"], space(per_sq_ft)["deep"]) == (across, deep)


def test_a_trellis_runs_along_the_north_edge():
    plan = bed(4, 8, (LETTUCE, 4), (plant("Sweet Corn", 1), 1), (CUCUMBER_UP, 3), (MELON_UP, 2))
    assert [(b["name"], b["across"]) for b in plan["blocks"][:5]] == [("Cantaloupe", 2)] * 2 + [("Cucumber", 1)] * 3
    assert rows_of(plan, "Sweet Corn") == [0]  # tall, so it takes the last north square


def test_a_full_trellis():
    plan = bed(4, 4, (CUCUMBER_UP, 6), (LETTUCE, 1))
    assert (plan["free"], plan["over"]) == (11, 0)
    assert plan["left_out"] == [
        {"name": "Cucumber", "count": 2, "reason": "no room left on the trellis", "too_big": False, "trellis": True}]
    assert bed(4, 4, (plant("Grape", 0.167, True, trellis=True), 1))["left_out"][0]["reason"] == (
        "needs 6 feet of trellis, and the bed is 4 long")


def test_free_standing_climbers_can_go_anywhere():
    cucumber = ("Cucumber", spaces(0.444, 1)["free"], False)
    plan = bed(4, 4, (cucumber, 6), (LETTUCE, 1))
    assert (plan["free"], plan["left_out"]) == (9, [])  # a trellis would hold only 4
    assert rows_of(plan, "Cucumber") == [0, 0, 0, 0, 1, 1]  # still north of the lettuce
    assert not any(b["trellis"] for b in plan["blocks"])


@pytest.mark.parametrize("count, shape", [
    (16, (2, 2, 4)), (17, (3, 2, 5)), (24, (3, 2, 6)), (28, (4, 2, 7)), (36, (3, 3, 9)), (40, (4, 3, 10)), (64, (4, 4, 16)),
])
def test_corn_grows_in_a_block(count, shape):
    """Side by side and nearly square, whatever else is in the bed."""
    plan = bed(4, 8, (CORN, count), (LETTUCE, 3), (BROCCOLI, 1))
    assert plan["left_out"] == [] and corn_shape(plan) == shape


def test_a_little_corn_still_takes_four_squares():
    plan = bed(4, 8, (CORN, 6))
    assert corn_shape(plan) == (2, 2, 4) and [b["plants"] for b in plan["blocks"]] == [2, 2, 1, 1]
    plan = bed(4, 8, (CORN, 2))  # not enough for one in each square, so it's drawn as one block
    assert plan["blocks"] == [{"name": "Sweet Corn", "plants": 2, "row": 0, "col": 0, "across": 2, "deep": 2, "trellis": False, "group": 0, "fixed": False}]
    assert [squares_for(CORN[1], n) for n in (0, 1, 16, 17)] == [0, 4, 4, 5]


def test_corn_fills_any_bed_it_is_alone_in():
    """A square bed once refused the last few: 28 corn in 3 by 3 feet."""
    for width in range(2, 9):
        for length in range(2, 9):
            for squares in range(4, width * length + 1):
                rows = -(-squares // length)
                plan = bed(width, length, (CORN, squares * 4))
                assert rows < 2 or plan["left_out"] == [], (width, length, squares)


def test_corn_says_why_it_cannot_be_planted():
    plan = bed(1, 20, (CORN, 16))
    assert plan["left_out"][0]["reason"] == "needs a block at least 2 by 2 feet to pollinate, and the bed is 1 by 20"
    # 5 squares are free, but not 4 in a block
    plan = bed(3, 3, (CORN, 16), (("Popcorn", *CORN[1:]), 16))
    assert plan["free"] == 5 and plan["left_out"][0]["reason"] == "needs 4 squares in a block to pollinate, and no such space is left"
    # Far too much: what's planted is still one block
    plan = bed(4, 4, (CORN, 100))
    assert corn_shape(plan) == (4, 4, 16) and plan["left_out"][0] == {
        "name": "Sweet Corn", "count": 36, "reason": "no room left beside the rest", "too_big": False, "trellis": False}


def test_corn_in_a_crowded_bed_is_never_split_up():
    """Whatever is left, corn is in blocks of 4 squares or more, or not in the bed."""
    for width in range(1, 7):
        for length in range(1, 9):
            for count in (1, 5, 16, 30, 50):
                plan = bed(width, length, (BROCCOLI, 2), (CORN, count), (CARROT, 20), (TOMATO, 1))
                cells = {(r, c) for b in plan["blocks"] if b["name"] == "Sweet Corn"
                         for r in range(b["row"], b["row"] + b["deep"]) for c in range(b["col"], b["col"] + b["across"])}
                while cells:
                    group, edge = set(), [cells.pop()]
                    while edge:
                        r, c = edge.pop()
                        group.add((r, c))
                        near = {(r + 1, c), (r - 1, c), (r, c + 1), (r, c - 1)} & cells
                        cells -= near
                        edge += near
                    assert len(group) >= 4, (width, length, count)


def test_the_corns_are_the_plants_that_need_a_block():
    needs = PLANTS[PLANTS["notes"].str.contains("so it pollinates")]
    assert set(needs["common_name"]) == {"Corn", "Sweet Corn", "Popcorn", "Ornamental Corn"}


def test_every_plant_fits_somewhere_in_every_mode():
    for p in PLANTS.itertuples():
        both = space_of(p)
        for mode in ("up", "free"):
            assert squares_for(both[mode], both["start"]) <= squares_for(both["out"], both["start"]), p.common_name
        for mode in ("out", "up", "free"):
            assert plan_bed(20, 40, [(p.common_name, both[mode], p.needs_support, both["start"])])["left_out"] == []
    assert TALL <= set(PLANTS["common_name"])


@pytest.mark.parametrize("mode", ["out", "up", "free"])
@pytest.mark.parametrize("count", [1, 999])
def test_the_biggest_bed_is_quick(count, mode):
    plants = [((p.common_name, space_of(p)[mode],
                p.needs_support), count) for p in PLANTS.itertuples()]
    start = time.perf_counter()
    bed(20, 40, *plants)
    assert time.perf_counter() - start < 2


# ── Moving blocks ─────────────────────────────────────────────────────────────
def moved(plan):
    """[(name, row, col, across, deep)] of the blocks someone placed"""
    return [(b["name"], b["row"], b["col"], b["across"], b["deep"]) for b in plan["blocks"] if b["fixed"]]


def test_a_moved_block_stays_and_the_rest_fill_in_around_it():
    plan = bed(4, 8, (TOMATO, 2), (BASIL, 3), fixed={"Tomato": [[2, 5, 2]]})
    assert moved(plan) == [("Tomato", 2, 5, 2, 2)]
    assert plan["left_out"] == [] and plan["loose"] == []
    assert len([b for b in plan["blocks"] if b["name"] == "Tomato"]) == 2


def test_two_blocks_cannot_share_a_square():
    plan = bed(4, 8, (TOMATO, 1), (BROCCOLI, 1), fixed={"Tomato": [[0, 0, 2]], "Broccoli": [[1, 1, 2]]})
    assert len(moved(plan)) == 1 and len(plan["loose"]) == 1
    assert plan["left_out"] == []  # it goes back to being placed automatically


@pytest.mark.parametrize("spot", [[3, 0, 2], [0, 7, 2], [19, 39, 2]])
def test_a_block_cannot_hang_off_the_edge(spot):
    plan = bed(4, 8, (TOMATO, 1), fixed={"Tomato": [spot]})
    assert moved(plan) == [] and plan["loose"] == ["Tomato"] and plan["left_out"] == []


def test_a_smaller_bed_puts_a_block_back():
    fixed = {"Tomato": [[2, 6, 2]], "Basil": [[0, 3, 1]]}
    assert bed(4, 8, (TOMATO, 1), (BASIL, 1), fixed=fixed)["loose"] == []
    plan = bed(4, 6, (TOMATO, 1), (BASIL, 1), fixed=fixed)
    assert plan["loose"] == ["Tomato"] and moved(plan) == [("Basil", 0, 3, 1, 1)] and plan["left_out"] == []


def test_a_lower_count_drops_a_place_quietly():
    plan = bed(4, 8, (BASIL, 1), fixed={"Basil": [[1, 1, 1], [2, 2, 1]]})
    assert moved(plan) == [("Basil", 1, 1, 1, 1)] and plan["loose"] == []


def test_a_turned_block_stays_turned():
    assert moved(bed(4, 8, (PEPPER, 1), fixed={"Pepper": [[1, 1, 2]]})) == [("Pepper", 1, 1, 2, 1)]
    assert moved(bed(4, 8, (PEPPER, 1), fixed={"Pepper": [[1, 1, 1]]})) == [("Pepper", 1, 1, 1, 2)]
    # Turned back where only the other way fits
    assert moved(bed(4, 8, (PEPPER, 1), fixed={"Pepper": [[3, 1, 1]]})) == [("Pepper", 3, 1, 2, 1)]


def test_a_climber_can_only_move_along_the_trellis():
    assert moved(bed(4, 8, (CUCUMBER_UP, 1), fixed={"Cucumber": [[0, 5, 1]]})) == [("Cucumber", 0, 5, 1, 1)]
    plan = bed(4, 8, (CUCUMBER_UP, 1), fixed={"Cucumber": [[2, 5, 1]]})
    assert moved(plan) == [] and plan["loose"] == ["Cucumber"]


@pytest.mark.parametrize("count", [1, 3, 16, 17, 24, 40])
def test_moved_corn_stays_in_one_block(count):
    plan = bed(5, 10, (CORN, count), (BASIL, 4), fixed={"Sweet Corn": [[1, 4, 2]]})
    corn = [b for b in plan["blocks"] if b["name"] == "Sweet Corn"]
    assert all(b["fixed"] for b in corn) and len({b["group"] for b in corn}) == 1
    assert min(b["row"] for b in corn) == 1 and min(b["col"] for b in corn) == 4
    assert sum(b["across"] * b["deep"] for b in corn) >= 4
    assert plan["left_out"] == []


def test_corn_never_grows_over_a_fixed_block_or_leaves_too_few_behind():
    plan = bed(4, 8, (CORN, 24), (BASIL, 1), fixed={"Sweet Corn": [[0, 0, 2]], "Basil": [[0, 2, 1]]})
    assert ("Basil", 0, 2, 1, 1) in moved(plan)
    groups = {}
    for b in plan["blocks"]:
        if b["name"] == "Sweet Corn":
            groups[b["group"]] = groups.get(b["group"], 0) + 1
    assert min(groups.values()) >= 4 and plan["left_out"] == []


def test_arrange_by():
    """Size puts the biggest first, and planting time puts what goes in first at the north-west."""
    plants = [(TOMATO, 1), (SQUASH, 1), (LETTUCE, 1)]
    assert bed(4, 8, *plants)["blocks"][0]["name"] == "Tomato"
    assert bed(4, 8, *plants, arrange="size")["blocks"][0]["name"] == "Zucchini"
    dated = [(*TOMATO, 1, 140), (*SQUASH, 1, 150), (*LETTUCE, 2, 75), (*BASIL, 1, 140), (*CARROT, 1, None)]
    plan = plan_bed(4, 8, dated, arrange="time")
    assert [b["name"] for b in plan["blocks"]] == ["Lettuce", "Lettuce", "Tomato", "Basil", "Zucchini", "Carrot"]


@pytest.mark.parametrize("arrange", ["height", "size", "time"])
def test_no_order_leaves_out_a_plant_another_would_fit(arrange):
    plants = [(TOMATO, 2), (SQUASH, 2), (LETTUCE, 6)]
    assert bed(4, 8, *plants, arrange=arrange)["left_out"] == []


def test_any_saved_places_give_a_sound_bed():
    """bed() checks for overlaps, the edges and lost plants, whatever the browser sends."""
    random = Random(1)
    plants = [(TOMATO, 2), (PEPPER, 2), (CORN, 20), (BASIL, 3), (CUCUMBER_UP, 2)]
    for _ in range(300):
        fixed = {plant[0]: [[random.randrange(6), random.randrange(10), random.randrange(1, 5)] for _ in range(random.randrange(4))]
                 for plant, _ in plants}
        bed(random.randrange(1, 6), random.randrange(1, 10), *plants, fixed=fixed, arrange=random.choice(["height", "size", "time"]))


def test_corn_that_is_partly_left_out_can_still_move():
    """4 of its 5 squares fit. The page offers a place for those 4, so it has to be taken."""
    muscari = next((p.common_name, space_of(p)["out"], False) for p in PLANTS.itertuples() if p.common_name == "Muscari")
    plants = [(("Ornamental Corn", CORN[1], False), 1), (muscari, 31), (CORN, 19)]
    fixed = {"Muscari": [[1, 5, 1], [1, 4, 1]]}
    assert [p["name"] for p in bed(2, 8, *plants, fixed=fixed)["left_out"]] == ["Sweet Corn"]
    plan = bed(2, 8, *plants, fixed={**fixed, "Sweet Corn": [[0, 6, 2]]})
    assert [spot for spot in moved(plan) if spot[0] == "Sweet Corn"] and plan["loose"] == []


def test_a_crafted_link_is_quick():
    """As many moved blocks as a link may hold, all of them corn with something in the way."""
    corns = [(name, CORN[1], False) for name in ("Corn", "Sweet Corn", "Popcorn", "Ornamental Corn")]
    fixed = {"Carrot": [[r, c, 1] for r in range(1, 20, 4) for c in range(0, 40, 8)]}
    fixed |= {name: [[r, c, 2] for r in range(3) for c in range(i, 40, 6)][:18] for i, (name, *_) in enumerate(corns)}
    plants = [(CARROT, 999), *[(corn, 999) for corn in corns], (TOMATO, 999), (SQUASH, 999)]
    started = time.perf_counter()
    bed(20, 40, *plants, fixed=fixed)
    assert time.perf_counter() - started < 5


# ── Squares kept clear, and water ─────────────────────────────────────────────
PATH = [(row, 3) for row in range(4)]  # straight across a 4 by 8 bed


@pytest.mark.parametrize("arrange", ["height", "size", "time", "water"])
def test_marked_squares_are_never_filled(arrange):
    plan = bed(4, 8, (TOMATO, 2), (LETTUCE, 20), arrange=arrange, marked=PATH)
    assert not plan["left_out"] and plan["free"] == 0
    full = bed(4, 8, (LETTUCE, 32), arrange=arrange, marked=PATH)
    assert full["over"] == 4 and full["left_out"][0]["count"] == 4


def test_a_moved_block_cannot_sit_on_a_marked_square():
    plan = bed(4, 8, (TOMATO, 1), fixed={"Tomato": [[0, 2, 2]]}, marked=PATH)
    assert plan["loose"] == ["Tomato"] and not plan["left_out"]


def test_marks_outside_a_smaller_bed_are_ignored():
    assert bed(2, 3, (LETTUCE, 6), marked=PATH)["free"] == 0


def lines_of(plan, name, along="row"):
    return {b[along] for b in plan["blocks"] if b["name"] == name}


@pytest.mark.parametrize("edge, along, wet, dry", [
    ("south", "row", {3}, {0}), ("north", "row", {0}, {3}), ("west", "col", {0}, {3}), ("east", "col", {3}, {0})])
def test_the_wettest_sit_nearest_the_water(edge, along, wet, dry):
    """Four of each, in a 4 by 4 bed, so each group fills one side."""
    plants = [(name, space(1), False, 4, None, need) for name, need in [("Bean", "low"), ("Basil", "medium"), ("Beet", "medium"), ("Kale", "high")]]
    plan = plan_bed(4, 4, plants, arrange="water", edge=edge)
    assert (lines_of(plan, "Kale", along), lines_of(plan, "Bean", along)) == (wet, dry)


def test_a_trellis_stays_north_whatever_the_water():
    pole, kale = ("Pole Bean", space(1, True), True, 3, None, "low"), ("Kale", space(1), False, 5, None, "high")
    plan = plan_bed(4, 4, [pole, kale], arrange="water", edge="north")
    assert lines_of(plan, "Pole Bean") == {0} and not plan["left_out"]


def test_two_beds_are_laid_out_on_their_own():
    """A different size and mode each, from the same plants."""
    out, up = ((*TOMATO[:1], space_of(PLANTS.set_index("common_name", drop=False).loc["Tomato"])[mode], True, 4) for mode in ("out", "up"))
    first, second = plan_bed(4, 8, [out]), plan_bed(2, 4, [up])
    assert first["free"] == 32 - squares_for(out[1], 4) and not first["left_out"]
    assert second["free"] == 4 and all(b["row"] == 0 for b in second["blocks"])


def test_any_marks_and_edge_give_a_sound_bed():
    random = Random(7)
    for _ in range(150):
        width, length = random.randint(1, 8), random.randint(1, 10)
        marks = [(random.randrange(10), random.randrange(12)) for _ in range(random.randint(0, 12))]
        plants = [(p, random.randint(0, 12)) for p in random.sample([TOMATO, PEPPER, BASIL, SQUASH, BROCCOLI, CARROT], 3)]
        bed(width, length, *plants, arrange="water", edge=random.choice(["north", "south", "east", "west"]), marked=marks,
            fixed={"Tomato": [[random.randrange(8), random.randrange(10), 2]]})

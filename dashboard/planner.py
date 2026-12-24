# planner.py
# Lays plants out in a bed of 1-foot squares. No Dash code.
# Rows run from north to south (the bed's width), columns along its length.

import math

# Blocks for plants that need more than one square, smallest first: (feet along the bed, feet deep)
SHAPES = [(1, 2), (2, 2), (2, 3), (3, 3), (3, 4), (4, 4), (4, 5), (4, 6), (5, 5), (5, 6), (6, 6), (6, 7), (7, 7), (7, 8)]

# Tall enough to shade others, though needs_support in plants.csv is false.
# plants.csv has no height column.
TALL = {"Corn", "Sweet Corn", "Popcorn", "Ornamental Corn", "Sunflower", "Sunflower (seeds)",
        "Jerusalem Artichoke", "Okra", "Amaranth", "Quinoa"}


def space(per_sq_ft, trellis=False):
    """How a plant fills squares, from its count in plant_spacing.csv: how many share
    a block, and the block's size. On a trellis a block is one row deep."""
    if per_sq_ft >= 1:
        return {"per": int(per_sq_ft), "across": 1, "deep": 1, "trellis": trellis}
    # Part of a square counts as a whole one. The 0.1 is for rounded counts: 0.11 is one in 9.
    squares = max(1, math.ceil(1 / per_sq_ft - 0.1))
    across, deep = (squares, 1) if trellis or squares == 1 else next(s for s in SHAPES if s[0] * s[1] >= squares)
    return {"per": 1, "across": across, "deep": deep, "trellis": trellis}


def spaces(ground, vertical):
    """A plant's space in each mode, and the count it starts with: one full block, grown out.
    The start is the same in every mode, so switching never changes what's in the bed.
    out: no supports. up: climbers on a trellis along the north edge. free: climbers on
    their own stakes or cages, anywhere in the bed."""
    out = {**space(ground), "supported": False}
    if not vertical:
        return {"out": out, "up": out, "free": out, "start": out["per"]}
    return {"out": out, "up": {**space(vertical, trellis=True), "supported": True},
            "free": {**space(vertical), "supported": True}, "start": out["per"]}


def squares_for(space, count):
    return math.ceil(count / space["per"]) * space["across"] * space["deep"]


def plan_bed(width, length, wanted):
    """wanted is [(name, space, needs_support, count)], and a count is plants, not squares.

    Plants on a trellis go along the north edge, where they shade the bed least.
    Then tall plants, for the same reason, and then bigger blocks before smaller
    ones, because small ones fit in the gaps. Each block takes the first free place,
    reading from the north-west corner.

    That can leave out a plant there is room for. If so, this tries turning the blocks,
    filling from the west end, and then ignoring height, and keeps the fullest layout.
    """
    def height(plant):
        return 0 if plant[0] in TALL else 1 if plant[2] or plant[1].get("supported") else 2

    def size(plant):
        return plant[1]["across"] * plant[1]["deep"]

    tall_first = sorted(wanted, key=lambda plant: (not plant[1]["trellis"], height(plant), -size(plant)))
    big_first = sorted(wanted, key=lambda plant: (not plant[1]["trellis"], -size(plant), height(plant)))
    over = max(0, sum(squares_for(space, count) for _, space, _, count in wanted) - width * length)
    plan = fill(width, length, tall_first)
    if plan["left_out"]:
        orders = [tall_first] if over else [tall_first, big_first]
        others = [fill(width, length, order, by_column, turned)
                  for order in orders for by_column in (False, True) for turned in (False, True)]
        plan = min([plan, *others], key=lambda p: (bool(p["left_out"]), p["free"]))
    return {**plan, "over": over}


def fill(width, length, order, by_column=False, turned=False):
    """Places plants in this order, row by row from the north or column by column from the
    west. turned tries a block's long side along the bed first."""
    taken = [[False] * length for _ in range(width)]
    blocks, left_out = [], []
    # Places only ever fill up, so each shape can carry on from its last place
    resume = {}

    def place(across, deep, trellis):
        for spot in range(resume.get((across, deep, trellis), 0), width * length):
            row, col = divmod(spot, width)[::-1] if by_column else divmod(spot, length)
            if trellis and row:
                continue
            if row + deep <= width and col + across <= length and not any(
                    taken[r][c] for r in range(row, row + deep) for c in range(col, col + across)):
                for r in range(row, row + deep):
                    taken[r][col:col + across] = [True] * across
                resume[across, deep, trellis] = spot
                return row, col
        resume[across, deep, trellis] = width * length
        return None

    for name, space, _, count in order:
        across, deep, trellis = space["across"], space["deep"], space["trellis"]
        shapes = [(across, deep)] if across == deep or trellis else [(across, deep), (deep, across)][::-1 if turned else 1]
        left = count
        while left:
            for shape in shapes:
                if spot := place(*shape, trellis):
                    plants = min(left, space["per"])
                    blocks.append({"name": name, "plants": plants, "row": spot[0], "col": spot[1],
                                   "across": shape[0], "deep": shape[1], "trellis": trellis})
                    left -= plants
                    break
            else:
                too_big = not any(a <= length and d <= width for a, d in shapes)
                if trellis:
                    reason = f"needs {across} feet of trellis, and the bed is {length} long" if too_big else "no room left on the trellis"
                else:
                    reason = f"needs {across} by {deep} feet, and the bed is {width} by {length}" if too_big else "no room left"
                left_out.append({"name": name, "count": left, "reason": reason, "too_big": too_big, "trellis": trellis})
                break

    used = sum(b["across"] * b["deep"] for b in blocks)
    return {"blocks": blocks, "left_out": left_out, "free": width * length - used}

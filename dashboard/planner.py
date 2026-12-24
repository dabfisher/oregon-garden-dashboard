# planner.py
# Lays plants out in a bed of 1-foot squares. No Dash code.
# Rows run from north to south (the bed's width), columns along its length.

import itertools
import math

# Blocks for plants that need more than one square, smallest first: (feet along the bed, feet deep)
SHAPES = [(1, 2), (2, 2), (2, 3), (3, 3), (3, 4), (4, 4), (4, 5), (4, 6), (5, 5), (5, 6), (6, 6), (6, 7), (7, 7), (7, 8)]

# Tall enough to shade others, though needs_support in plants.csv is false.
# plants.csv has no height column.
TALL = {"Corn", "Sweet Corn", "Popcorn", "Ornamental Corn", "Sunflower", "Sunflower (seeds)",
        "Jerusalem Artichoke", "Okra", "Amaranth", "Quinoa"}

# Corn is pollinated by wind, so it needs neighbors on every side: at least 2 by 2 squares.
# plant_spacing.csv says which plants need this, in their notes.
BLOCK = 4

WATER = ["high", "medium", "low"]  # the groups in plant_water.csv, wettest first
EDGES = ["south", "north", "east", "west"]  # where the water comes from. The first is the default


def scan(width, length, start):
    """Every square as (row, col), in the order places are tried: row by row from the north
    or south, or column by column from the west or east."""
    if start in ("north", "south"):
        return [(r, c) for r in (range(width) if start == "north" else reversed(range(width))) for c in range(length)]
    return [(r, c) for c in (range(length) if start == "west" else reversed(range(length))) for r in range(width)]


def space(per_sq_ft, trellis=False):
    """How a plant fills squares, from its count in plant_spacing.csv: how many share
    a block, and the block's size. On a trellis a block is one row deep."""
    if per_sq_ft >= 1:
        return {"per": int(per_sq_ft), "across": 1, "deep": 1, "trellis": trellis}
    # Part of a square counts as a whole one. The 0.1 is for rounded counts: 0.11 is one in 9.
    squares = max(1, math.ceil(1 / per_sq_ft - 0.1))
    across, deep = (squares, 1) if trellis or squares == 1 else next(s for s in SHAPES if s[0] * s[1] >= squares)
    return {"per": 1, "across": across, "deep": deep, "trellis": trellis}


def spaces(ground, vertical, needs_block=False):
    """A plant's space in each mode, and the count it starts with: one full block, grown out.
    The start is the same in every mode, so switching never changes what's in the bed.
    out: no supports. up: climbers on a trellis along the north edge. free: climbers on
    their own stakes or cages, anywhere in the bed. together is the fewest squares it can
    be planted in, side by side."""
    out = {**space(ground), "supported": False, "together": BLOCK if needs_block else 1}
    if not vertical:
        return {"out": out, "up": out, "free": out, "start": out["per"] * out["together"]}
    return {"out": out, "up": {**space(vertical, trellis=True), "supported": True, "together": 1},
            "free": {**space(vertical), "supported": True, "together": 1}, "start": out["per"]}


def squares_for(space, count):
    if not count:
        return 0
    return max(math.ceil(count / space["per"]), space.get("together", 1)) * space["across"] * space["deep"]


def block_shapes(squares):
    """(across, deep) of every block at least 2 squares wide that holds this many, squarest first."""
    for short in range(math.isqrt(squares), 1, -1):
        long = math.ceil(squares / short)
        yield long, short
        yield short, long
    # Last, a square with a few places empty: 7 squares of corn fill a 3 by 3 bed no other way
    side = math.isqrt(squares - 1) + 1
    if side * (side - 1) < squares < side * side:
        yield side, side


def plan_bed(width, length, wanted, fixed=None, arrange="height", marked=(), edge="south"):
    """wanted is [(name, space, needs_support, count, when, water)], and a count is plants, not
    squares. when is the day of the year it goes outside, water is high, medium or low, and
    both can be left off.

    marked is the squares someone keeps empty or uses as a path: [(row, col), ...]. Nothing
    is ever put there. One outside the bed is ignored.

    fixed is {name: [[row, col, across], ...]}: blocks someone moved, by their north-west
    corner and how far they reach along the bed. They go down first, and the rest fill in
    around them. One that's off the edge or on top of another goes back to being placed
    here, and its name is in the plan's "loose".

    arrange is height (tall to the north), size (biggest first), time (what goes in
    first sits together) or water (the same need sits together, the wettest nearest edge). By height, plants on a trellis go along the north edge, where they shade the bed least.
    Then tall plants, for the same reason, and then bigger blocks before smaller
    ones, because small ones fit in the gaps. Each block takes the first free place,
    reading from the north-west corner.

    That can leave out a plant there is room for. If so, this tries turning the blocks,
    filling from the west end, and then the other orders, and keeps the fullest layout.
    """
    def height(plant):
        return 0 if plant[0] in TALL else 1 if plant[2] or plant[1].get("supported") else 2

    def size(plant):
        return plant[1]["across"] * plant[1]["deep"] * plant[1].get("together", 1)

    def when(plant):
        return plant[4] if len(plant) > 4 and plant[4] is not None else 999

    def water(plant):
        return WATER.index(plant[5]) if len(plant) > 5 and plant[5] in WATER else 1

    fixed = fixed or {}
    marked = {(r, c) for r, c in marked if r < width and c < length}
    tall_first = sorted(wanted, key=lambda plant: (not plant[1]["trellis"], height(plant), -size(plant)))
    big_first = sorted(wanted, key=lambda plant: (not plant[1]["trellis"], -size(plant), height(plant)))
    first_in = sorted(wanted, key=lambda plant: (not plant[1]["trellis"], when(plant), height(plant), -size(plant)))
    # From the south, the first in a group is the farthest south, so its tall plants go last
    lean = -1 if edge == "south" else 1
    wettest = sorted(wanted, key=lambda plant: (not plant[1]["trellis"], water(plant), lean * height(plant), -size(plant)))
    wettest_big = sorted(wanted, key=lambda plant: (not plant[1]["trellis"], water(plant), -size(plant)))
    orders = {"height": [tall_first, big_first], "size": [big_first, tall_first], "time": [first_in, tall_first, big_first],
              "water": [wettest, wettest_big]}[arrange]
    over = max(0, sum(squares_for(plant[1], plant[3]) for plant in wanted) - (width * length - len(marked)))
    start = edge if arrange == "water" else "north"
    plan = fill(width, length, orders[0], fixed, start, marked=marked)
    if plan["left_out"]:
        if arrange == "water":
            # Keep the groups together if any way of filling from that edge works
            grouped = [fill(width, length, order, fixed, start, turned, marked) for order in orders for turned in (False, True)]
            if over or not all(p["left_out"] for p in grouped):
                return {**min([plan, *grouped], key=lambda p: (bool(p["left_out"]), p["free"])), "over": over, "grouped": True}
            orders = [tall_first, big_first]
        orders = orders[:1] if over else orders
        others = [fill(width, length, order, fixed, start, turned, marked)
                  for order in orders for start in ("north", "west") for turned in (False, True)]
        plan = min([plan, *others], key=lambda p: (bool(p["left_out"]), p["free"]))
        return {**plan, "over": over, "grouped": arrange != "water"}
    return {**plan, "over": over, "grouped": True}


def fill(width, length, order, fixed, start="north", turned=False, marked=()):
    """Places plants in this order, working from the start edge: see scan. turned tries a block's long side along the bed first. Blocks with the same
    "group" move as one: only corn has more than one block in a group."""
    taken = [[False] * length for _ in range(width)]
    for r, c in marked:
        taken[r][c] = True
    spots = scan(width, length, start)
    blocks, left_out, loose = [], [], []
    left_over = {}  # plants still to place, once the fixed blocks are down
    groups = itertools.count()
    # Places only ever fill up, so each shape can carry on from its last place
    resume = {}

    def place(across, deep, trellis):
        for spot in range(resume.get((across, deep, trellis), 0), width * length):
            row, col = spots[spot]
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

    def place_together(squares):
        """The cells for this many squares side by side, or as many as fit, down to BLOCK."""
        # widest[d][row][col]: how many columns are free from here east, in d rows running south
        runs = [[0] * (length + 1) for _ in range(width)]
        for r in range(width):
            for c in reversed(range(length)):
                runs[r][c] = 0 if taken[r][c] else runs[r][c + 1] + 1
        widest = {1: runs}
        for d in range(2, width + 1):
            widest[d] = [[min(w, below) for w, below in zip(widest[d - 1][r], runs[r + d - 1])] for r in range(width - d + 1)]
        most = {d: max(map(max, rows)) for d, rows in widest.items()}
        for n in range(squares, BLOCK - 1, -1):
            shapes = [s for s in block_shapes(n) if most.get(s[1], 0) >= s[0]]
            if shapes:
                across, deep = shapes[1 if turned and len(shapes) > 1 else 0]
                row, col = next((r, c) for r, c in spots if r + deep <= width and widest[deep][r][c] >= across)
                cells = [(row + i // across, col + i % across) for i in range(n)]
                for r, c in cells:
                    taken[r][c] = True
                return cells
        return []

    def add(name, plants, row, col, across, deep, trellis, group, by_hand):
        blocks.append({"name": name, "plants": plants, "row": row, "col": col, "across": across, "deep": deep,
                       "trellis": trellis, "group": group, "fixed": by_hand})

    def add_together(name, left, per, cells, by_hand=False):
        """Plants these cells with corn, and says how many went in."""
        group, plants = next(groups), min(left, len(cells) * per)
        if plants < len(cells):  # fewer plants than squares, so the block is drawn as one
            add(name, plants, *cells[0], 2, 2, False, group, by_hand)
        else:
            # Full squares, unless there are too few plants to fill the smallest block
            sparse = plants <= per * (len(cells) - 1)
            for i, (row, col) in enumerate(cells):
                n = plants // len(cells) + (i < plants % len(cells)) if sparse else min(per, plants - i * per)
                add(name, n, row, col, 1, 1, False, group, by_hand)
        return plants

    def take(cells):
        """Marks the cells, or says no if any is off the edge or already taken."""
        if not all(r < width and c < length and not taken[r][c] for r, c in cells):
            return False
        for r, c in cells:
            taken[r][c] = True
        return True

    def cells_of(row, col, across, squares):
        return [(row + i // across, col + i % across) for i in range(squares)]

    def fix(name, space, left, row, col, wide):
        """Puts one block where someone moved it, and says how many plants went in: 0 if it no longer fits.
        It keeps its shape if it can. After a change of count or mode it may need another."""
        per, across, deep = space["per"], space["across"], space["deep"]
        if row >= width or col >= length or taken[row][col]:
            return 0
        if space.get("together", 1) > 1:
            # The most squares that fit from this corner, for each width. Working it out once
            # matters: trying every size square by square let one long link hang the site.
            runs = [next((c - col for c in range(col, length) if taken[r][c]), length - col) for r in range(row, width)]
            most = {}
            for a in range(2, length - col + 1):
                rows = next((i for i, run in enumerate(runs) if run < a), len(runs))
                most[a] = rows * a + (runs[rows] if rows < len(runs) else 0)
            needed = max(math.ceil(left / per), BLOCK)
            sizes = range(min(needed, max(most.values(), default=0)), BLOCK - 1, -1)
            # Leaving behind too few to pollinate is the last resort
            for squares in sorted(sizes, key=lambda n: 0 < needed - n < BLOCK):
                for a, _ in sorted(block_shapes(squares), key=lambda shape: shape[0] != wide):
                    if squares <= most.get(a, 0) and take(cells := cells_of(row, col, a, squares)):
                        return add_together(name, left, per, cells, True)
            return 0
        if space["trellis"] and row:
            return 0
        shapes = [(across, deep)] if space["trellis"] else [(across, deep), (deep, across)]
        for a, d in sorted(shapes, key=lambda shape: shape[0] != wide):
            if take(cells_of(row, col, a, a * d)):
                add(name, min(left, per), row, col, a, d, space["trellis"], next(groups), True)
                return min(left, per)
        return 0

    # Corn last: it can change shape, and mustn't grow over another fixed block
    for name, space, _, count, *_ in sorted(order, key=lambda plant: plant[1].get("together", 1)):
        left = count
        for spot in fixed.get(name, []):
            if left:  # a lower count needs fewer blocks
                planted = fix(name, space, left, *spot)
                left -= planted
                if not planted:
                    loose.append(name)
        left_over[name] = left

    for name, space, _, count, *_ in order:
        left = left_over[name]
        if space.get("together", 1) > 1:
            per = space["per"]
            while left and (left == count or left > per * (BLOCK - 1)):
                cells = place_together(max(math.ceil(left / per), BLOCK))
                if not cells:
                    break
                left -= add_together(name, left, per, cells)
            if left:
                too_big = min(width, length) < 2
                reason = (f"needs a block at least 2 by 2 feet to pollinate, and the bed is {width} by {length}" if too_big else
                          "no room left beside the rest" if left < count else "needs 4 squares in a block to pollinate, and no such space is left")
                left_out.append({"name": name, "count": left, "reason": reason, "too_big": too_big, "trellis": False})
            continue
        across, deep, trellis = space["across"], space["deep"], space["trellis"]
        shapes = [(across, deep)] if across == deep or trellis else [(across, deep), (deep, across)][::-1 if turned else 1]
        while left:
            for shape in shapes:
                if spot := place(*shape, trellis):
                    plants = min(left, space["per"])
                    add(name, plants, *spot, *shape, trellis, next(groups), False)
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
    return {"blocks": blocks, "left_out": left_out, "free": width * length - len(marked) - used, "loose": sorted(set(loose))}

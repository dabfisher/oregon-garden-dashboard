# planner.py
# Lays plants out in a bed of 1-foot squares. No Dash code.
# Rows run from north to south (the bed's width), columns along its length.

# square_feet_needed in plants.csv -> (feet along the bed, feet deep)
FOOTPRINTS = {1: (1, 1), 2: (1, 2), 4: (2, 2), 9: (3, 3), 16: (4, 4)}

# Tall enough to shade others, though needs_support in plants.csv is false.
# plants.csv has no height column.
TALL = {"Corn", "Sweet Corn", "Popcorn", "Ornamental Corn", "Sunflower", "Sunflower (seeds)",
        "Jerusalem Artichoke", "Okra", "Amaranth", "Quinoa"}


def plan_bed(width, length, wanted):
    """wanted is [(name, squares each, needs_support, count)].

    Tall plants go first, so they take the north rows and don't shade the rest.
    Then bigger blocks before smaller ones, because small ones fit in the gaps.
    Each block takes the first free place, reading from the north-west corner.

    That can leave out a plant there is room for. If so, this tries filling from the
    west end, and then ignoring height, and keeps the first layout that fits everything.
    """
    def height(plant):
        return 0 if plant[0] in TALL else 1 if plant[2] else 2

    tall_first = sorted(wanted, key=lambda plant: (height(plant), -plant[1]))
    big_first = sorted(wanted, key=lambda plant: (-plant[1], height(plant)))
    over = max(0, sum(squares * count for _, squares, _, count in wanted) - width * length)
    plan = first = fill(width, length, tall_first)
    if not over and first["left_out"]:
        for order, by_column in [(tall_first, True), (big_first, False), (big_first, True)]:
            plan = fill(width, length, order, by_column)
            if not plan["left_out"]:
                break
        else:
            plan = first
    return {**plan, "over": over}


def fill(width, length, order, by_column=False):
    """Places plants in this order, row by row from the north or column by column from the west."""
    taken = [[False] * length for _ in range(width)]
    blocks, left_out = [], []
    # Places only ever fill up, so each shape can carry on from its last place
    resume = {}

    def place(across, deep):
        for spot in range(resume.get((across, deep), 0), width * length):
            row, col = divmod(spot, width)[::-1] if by_column else divmod(spot, length)
            if row + deep <= width and col + across <= length and not any(
                    taken[r][c] for r in range(row, row + deep) for c in range(col, col + across)):
                for r in range(row, row + deep):
                    taken[r][col:col + across] = [True] * across
                resume[across, deep] = spot
                return row, col
        resume[across, deep] = width * length
        return None

    for name, squares, _, count in order:
        across, deep = FOOTPRINTS[squares]
        shapes = [(across, deep)] if across == deep else [(across, deep), (deep, across)]
        for placed in range(count):
            for shape in shapes:
                if spot := place(*shape):
                    blocks.append({"name": name, "row": spot[0], "col": spot[1], "across": shape[0], "deep": shape[1]})
                    break
            else:
                too_big = not any(a <= length and d <= width for a, d in shapes)
                reason = f"needs {across} by {deep} feet, and the bed is {width} by {length}" if too_big else "no room left"
                left_out.append({"name": name, "count": count - placed, "reason": reason, "too_big": too_big})
                break

    used = sum(b["across"] * b["deep"] for b in blocks)
    return {"blocks": blocks, "left_out": left_out, "free": width * length - used}

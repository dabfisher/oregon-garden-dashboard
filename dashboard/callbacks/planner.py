# planner.py
# The Planner tab: the list of plants, the drawing of each bed, and what fits

import json
import math
from functools import lru_cache

from dash import ALL, callback, ClientsideFunction, clientside_callback, html, Input, Output, State

from dashboard import helpers
from dashboard.almanac import COMMON_PLANTS, NOT_IN_FIRST_BED, amount, capitalize, in_beds, name_list
from dashboard.planner import WATER, plan_bed


STARTER_NOTE = (f"{len(NOT_IN_FIRST_BED)} more of the starter plants don't fit when all {len(COMMON_PLANTS)} grow without supports in a 4 by 8 bed: "
                "garlic, which is planted in fall, and spinach, which is over by summer. You can add them here.")


UNGROUPED = "Grouped by water need, these plants wouldn't all fit, so they're arranged another way."


def every(kind):
    """This part of every bed."""
    return {"type": kind, "bed": ALL}


EACH_COUNT = {"type": "count", "bed": ALL, "plant": ALL}


# ── In the browser ────────────────────────────────────────────────────────────
# assets/beds.js does these. When the server rebuilt a list, a count typed while it was
# working was lost, so beds and rows are added and removed without it.

# A plant picked, or a tap or key that assets/move.js put in bed-asked
clientside_callback(
    ClientsideFunction("beds", "change"),
    Output("beds", "children"),
    Output("bed-store", "data", allow_duplicate=True),
    Output("selected-plants-store", "data", allow_duplicate=True),
    Output("bed-removed", "data"),
    Output("add-plant", "value"),
    Output("add-ask", "children"),
    Output("beds-said", "children"),
    Input("bed-asked", "data"),
    Input("add-plant", "value"),
    State("beds", "children"),
    State("bed-store", "data"),
    State("selected-plants-store", "data"),
    State("plant-spaces", "data"),
    State("templates", "data"),
    State("starter-plants", "data"),
    State("bed-removed", "data"),
    prevent_initial_call=True,
)

# Names, sizes, choices and counts
clientside_callback(
    ClientsideFunction("beds", "size"),
    Output("bed-store", "data", allow_duplicate=True),
    Output(every("bed-help"), "children"),
    Output(every("count-help"), "children"),
    Output(every("water-edge"), "style"),
    Output({**EACH_COUNT, "type": "each"}, "children"),
    Output({**EACH_COUNT, "type": "total"}, "children"),
    Input(every("bed-name"), "value"),
    Input(every("bed-width"), "value"),
    Input(every("bed-length"), "value"),
    Input(every("spacing"), "value"),
    Input(every("arrange"), "value"),
    Input(every("water"), "value"),
    Input(EACH_COUNT, "value"),
    State(every("bed-width"), "id"),
    State(EACH_COUNT, "id"),
    State("bed-store", "data"),
    State("plant-spaces", "data"),
    prevent_initial_call=True,
)

clientside_callback(
    ClientsideFunction("beds", "options"),
    Output("add-plant", "options"),
    Input("drawings", "data"),  # it's on the page, so this waits until the rest is too
    State("bed-store", "data"),
    State("selected-plants-store", "data"),
    State("plant-spaces", "data"),
    State("starter-plants", "data"),
)

clientside_callback(
    "function(removed) { return removed ? [{}, `Undo removing ${removed.bed.name}`] : [{display: 'none'}, 'Undo']; }",
    Output("undo-remove", "style"),
    Output("undo-remove", "children"),
    Input("bed-removed", "data"),
)

clientside_callback(
    ClientsideFunction("beds", "show"),
    Output(every("bed-squares"), "children"),
    Output(every("bed-fit"), "children"),
    Output(every("bed-fit"), "className"),
    Output(every("bed"), "children"),
    Output(every("bed-loose"), "children"),
    Output(every("bed-left-out"), "children"),
    Output(every("bed-trellis"), "children"),
    Output(every("bed-rows"), "className"),
    Output(every("bed-free"), "children"),
    Output(every("bed-groups"), "children"),
    Output(every("bed-mixed"), "children"),
    Output(every("starter-note"), "children"),
    Output(every("bed-side"), "style"),
    Output(every("auto-arrange"), "style"),
    Input("drawings", "data"),
    State(every("bed-width"), "id"),
)

# A new drawing ends any move that was under way, and gives the keyboard its place back
clientside_callback(
    "function() { window.bedMove?.drawn(); return window.dash_clientside.no_update; }",
    Output("beds", "title"),
    Input(every("bed"), "children"),
)


# ── The beds ──────────────────────────────────────────────────────────────────
# One reply draws every bed, and beds.js shares it out. Keep ALL out of this callback.
# With it, a late reply for "1" could land after the one for "12", and the bed showed
# the wrong count until the next change.
@callback(
    Output("drawings", "data"),
    Output("plan-summary", "children"),
    Input("bed-store", "data"),
    Input("selected-plants-store", "data"),
    State("is-phone", "data"),
    State("city-store", "data"),
)
def draw_beds(beds, picked, is_phone, city):
    con = helpers.get_con()
    facts = {
        "spaces": helpers.plant_spaces(con),
        "needs_support": dict(con.execute("SELECT common_name, needs_support FROM plants").fetchall()),
        # When each plant first goes outside here, for arranging by planting time
        "first_out": dict(con.execute("""
            SELECT common_name, DAYOFYEAR(MIN(outdoor_start)) FROM planting_windows JOIN plants USING (plant_id)
            WHERE city = ? GROUP BY common_name
        """, [city]).fetchall()),
        "water": dict(con.execute("SELECT common_name, water_need FROM plants JOIN plant_water USING (plant_id)").fetchall()),
    }
    con.close()
    drawn, totals = {}, {"squares": 0, "free": 0, "path": 0, "keep": 0}
    for number, (bed, names) in enumerate(zip(beds, in_beds(picked, beds))):
        starters = not picked and number == 0
        who = f"The {len(names)} starter plants" if starters else "Your picks" if len(beds) == 1 else "These plants"
        drawn[bed["id"]], counted = draw_bed(bed, names, who, starters, facts, is_phone)
        for key, n in counted.items():
            totals[key] += n
    summary = [count_of(len(beds), "bed"), count_of(totals["squares"], "square"), f"{totals['free'] or 'none'} free", *marks_said(totals)]
    return drawn, f"{', '.join(summary)}."


@lru_cache(maxsize=64)
def planned(asked):
    """plan_bed, remembering the latest beds, so changing one of several doesn't lay out the rest again."""
    return plan_bed(**json.loads(asked))


def draw_bed(bed, names, who, starters, facts, is_phone):
    """(what fills in each part of this bed: see show in assets/beds.js, its totals)"""
    spaces, water, width, length = facts["spaces"], facts["water"], bed["width"], bed["length"]
    counts = {name: bed["counts"].get(name, spaces[name]["start"]) for name in names}
    marks = {(row, col): kind for kind in ("path", "keep") for row, col in bed.get(kind, []) if row < width and col < length}
    arrange, edge = bed.get("arrange", "height"), bed.get("water", "south")
    plan = planned(json.dumps({
        "width": width, "length": length, "fixed": bed.get("at"), "arrange": arrange, "edge": edge, "marked": list(marks),
        "wanted": [(name, spaces[name][bed["mode"]], facts["needs_support"][name], counts[name], facts["first_out"].get(name), water[name]) for name in names],
    }))
    totals = {"squares": width * length, "free": plan["free"], **{kind: list(marks.values()).count(kind) for kind in ("path", "keep")}}

    fit, fits = fit_sentence(plan, who)
    said = marks_said(totals)
    drawing, numbered = draw(plan, width, length, names, is_phone, marks, bed["name"], edge if arrange == "water" else None)
    lost = sum(len(bed.get(kind, [])) for kind in ("path", "keep")) - len(marks)
    planted = {block["name"] for block in plan["blocks"]}
    in_bed = [name for name in names if name in planted]
    return {
        "squares": count_of(width * length, "square"),
        "fit": f"{fit} {capitalize(' and '.join(said))}." if said else fit,
        "class": "bed-fit fits" if fits else "bed-fit over",
        "bed": drawing,
        "loose": " ".join(filter(None, [loose_sentence(plan["loose"]), lost_sentence(lost), "" if plan["grouped"] else UNGROUPED])),
        "left_out": left_out_sentence(plan["left_out"]),
        "trellis": support_sentence(plan, spaces, bed["mode"]),
        "rows_class": "bed-rows numbered" if numbered else "bed-rows",
        "free": str(plan["free"]),
        "groups": water_groups(in_bed, water),
        "mixed": mixed_sentence(in_bed, water),
        "starters": STARTER_NOTE if starters else "",
        # About how tall the drawing is with its captions, so a deep bed can stay in view: see .bed-side
        "style": {"--tall": f"{math.ceil(width * square_size(width, length)) + 170}px"},
        "auto_style": {} if plan["loose"] or any(b["fixed"] for b in plan["blocks"]) else {"display": "none"},
    }, totals


def count_of(n, word):
    return f"{n} {word}{'' if n == 1 else 's'}"


def marks_said(totals):
    """['2 path squares', '1 square kept empty'], without any there are none of"""
    return [said for n, said in [(totals["path"], count_of(totals["path"], "path square")),
                                 (totals["keep"], f"{count_of(totals['keep'], 'square')} kept empty")] if n]


def lost_sentence(lost):
    if not lost:
        return ""
    return (f"{count_of(lost, 'marked square')} {'is' if lost == 1 else 'are'} outside the bed at this size, so {'it was' if lost == 1 else 'they were'} left out.")


def water_groups(names, water):
    groups = [(need, [name for name in names if water[name] == need]) for need in WATER]
    return [html.P([html.Strong(f"{need.capitalize()} water"), f" {name_list(inside)}"]) for need, inside in groups if inside]


def mixed_sentence(names, water):
    if not {"high", "low"} <= {water[name] for name in names}:
        return ""
    return ["This bed mixes plants that need a lot of water with ones that need little. A separate bed or drip zone for each would suit them better: see ",
            html.A("the watering guide", href="/guides/watering-drip-sprinklers-hand"), "."]


def loose_sentence(loose):
    if not loose:
        return ""
    one = len(loose) == 1
    return (f"{capitalize(name_list(loose, 3))} no longer fit{'s' if one else ''} where you put {'it' if one else 'them'}, "
            f"so {'it was' if one else 'they were'} placed for you.")


def support_sentence(plan, spaces, mode):
    """Which plants are held up, for the margin note."""
    if mode == "out":
        return ""
    held = list(dict.fromkeys(b["name"] for b in plan["blocks"] if spaces[b["name"]][mode]["supported"]))
    if mode == "up":
        return (f"The heavy line along the north edge is a trellis. On it: {name_list(held)}." if held
                else "Nothing in this bed is on a trellis.")
    return (f"On their own stakes, cages or poles: {name_list(held)}. They can stand anywhere." if held
            else "Nothing in this bed needs a stake or cage.")


def fit_sentence(plan, who):
    """(sentence, whether everything fits)"""
    def squares(n):
        return f"{n} square{'' if n == 1 else 's'}"

    planted = {}
    for block in plan["blocks"]:
        planted[block["name"]] = planted.get(block["name"], 0) + block["plants"]

    def some(p):
        """'8 of 10 tomatoes'"""
        return f"{planted[p['name']]} of {amount(planted[p['name']] + p['count'], p['name'])}"

    def room(plants):
        """'no room for kale', or 'room for only 1 of 2 broccoli' when some are planted"""
        none = [p["name"] for p in plants if p["name"] not in planted]
        part = [some(p) for p in plants if p["name"] in planted]
        said = [f"no room for {name_list(none, 3)}"] if none else []
        if part:
            said.append(f"room for only {' and '.join(part[:2])}")
        return " and ".join(said)

    def left(trellis, too_big):
        return [p for p in plan["left_out"] if (p["trellis"], p["too_big"]) == (trellis, too_big)]

    free, are = plan["free"], "is" if plan["free"] == 1 else "are"
    # Each limit is named on its own, because the answer to each is different
    said = []
    if too_long := left(True, True):
        said.append(f"The trellis is too short for {name_list([p['name'] for p in too_long], 3)}.")
    on_trellis = left(True, False)
    for p in on_trellis:
        if p["name"] in planted:
            said.append(f"{some(p)} fit{'s' if planted[p['name']] == 1 else ''} on the trellis; {p['count']} do{'es' if p['count'] == 1 else ''}n't.")
    if none := [p for p in on_trellis if p["name"] not in planted]:
        said.append(f"There's no room left on the trellis for {name_list([p['name'] for p in none], 3)}.")
    if too_big := left(False, True):
        said.append(f"This bed is too small for {name_list([p['name'] for p in too_big], 3)}.")
    if no_room := left(False, False):
        if plan["over"]:
            said.append(f"The bed is also over by {squares(plan['over'])}." if said else f"{who} are over by {squares(plan['over'])}.")
            if free:
                said.append(f"{free} {are} still free, but not in the right shape for {name_list([p['name'] for p in no_room], 3)}.")
        else:
            said.append(f"There's also {room(no_room)}." if said else
                        f"{squares(free)} {are} free, but this layout has {room(no_room)}.")
    elif free and any(p["trellis"] for p in plan["left_out"]):
        said.append(f"{squares(free)} {are} free in the rest of the bed.")
    if said:
        return " ".join(said), False
    if not plan["blocks"]:
        return "Nothing is in the bed yet.", True
    return (f"{who} fit, with {squares(plan['free'])} free." if plan["free"] else f"{who} fit exactly."), True


def left_out_sentence(left_out):
    reasons = {}
    for plant in left_out:
        reasons.setdefault(plant["reason"], []).append(amount(plant["count"], plant["name"]))
    return " ".join(f"Didn't fit ({reason}): {', '.join(plants)}." for reason, plants in reasons.items())


def square_size(width, length):
    """The most pixels a square takes on the screen."""
    return min(90, 720 / length, 900 / width)


def draw(plan, width, length, names, is_phone, marks, bed_name, water_side):
    """(the drawing, whether it uses numbers). A name that won't fit in its block
    becomes the plant's number in the list. A square of several plants says how many.
    marks is {(row, col): "path" or "keep"}. water_side is where the water is, if that matters."""
    # The server can't measure text, so these are safe guesses: the narrowest the bed
    # gets on the screen, and about 7px a letter
    square = min((330 if is_phone else 650) / length, 90, 900 / width)
    edge = 8 if square >= 24 else 3  # borders and padding, as in almanac.css
    numbered, blank = False, {}

    def label(block):
        nonlocal numbered
        room, lines, line = block["across"] * square - edge, 1, 0
        words = f"{block['name']} {block['plants']}" if block["plants"] > 1 else block["name"]
        for word in words.split():
            if len(word) * 7.2 > room:
                break
            if line and line + (len(word) + 1) * 7.2 > room:
                lines, line = lines + 1, 0
            line += (len(word) + 1) * 7.2
        else:
            if lines * 16 <= block["deep"] * square - 6:
                return words
        number = str(names.index(block["name"]) + 1)
        if len(number) * 7.2 <= room:
            numbered = True
            return number
        row = blank.setdefault(block["row"] + 1, {})
        row[block["name"]] = row.get(block["name"], 0) + block["plants"]
        return ""

    taken = {(r, c) for b in plan["blocks"] for r in range(b["row"], b["row"] + b["deep"])
             for c in range(b["col"], b["col"] + b["across"])}
    empty = [(r, c) for r in range(width) for c in range(length) if (r, c) not in taken]

    def square_at(r, c):
        mark = marks.get((r, c))
        now = {"path": "path. Press Enter to clear it", "keep": "kept empty. Press Enter to clear it", None: "empty. Press Enter to mark it"}[mark]
        # Only the first is a stop for the Tab key: the arrow keys reach the rest
        return html.Div(className=f"square marked {mark}" if mark else "square", style={"gridArea": f"{r + 1} / {c + 1}"}, role="button",
                        tabIndex=0 if (r, c) == empty[0] else -1,
                        **{"data-row": r, "data-col": c, "aria-label": f"Row {r + 1} from the north, column {c + 1}, {now}."})

    free = [square_at(r, c) for r, c in empty]
    # Corn is several blocks that move as one, so only the first is a stop for the Tab key
    groups = {}
    for b in plan["blocks"]:
        groups.setdefault(b["group"], []).append(b)

    def button(b):
        group = groups[b["group"]]
        first, plants = group[0], sum(g["plants"] for g in group)
        name = f"{b['name']}, {b['plants']}" if b["plants"] > 1 else b["name"]
        across = max(g["col"] + g["across"] for g in group) - first["col"]
        cells = sum(g["across"] * g["deep"] for g in group)
        said = (f"{amount(plants, b['name'])}, row {first['row'] + 1} from the north, column {first['col'] + 1}"
                f"{', placed by you' if b['fixed'] else ''}. Press Enter to move.")
        # assets/move.js reads the data to work out where this can go
        return html.Button(label(b), type="button", className="block placed" if b["fixed"] else "block",
                           title=f"{name}, placed by you" if b["fixed"] else name, tabIndex=0 if b is first else -1,
                           style={"gridArea": f"{b['row'] + 1} / {b['col'] + 1} / span {b['deep']} / span {b['across']}"},
                           **{"aria-label": said, "data-plant": b["name"], "data-group": b["group"], "data-row": first["row"], "data-col": first["col"],
                              "data-across": across, "data-cells": cells, "data-trellis": int(b["trellis"]), "data-fixed": int(b["fixed"]),
                              **({} if b is first else {"aria-hidden": "true"})})

    blocks = [button(b) for b in plan["blocks"]]

    on_trellis = [b for b in plan["blocks"] if b["trellis"]]
    trellis = bool(on_trellis)
    if trellis:
        west, east = min(b["col"] for b in on_trellis), max(b["col"] + b["across"] for b in on_trellis)
        blocks.append(html.Div(className="trellis", style={"gridArea": f"1 / {west + 1} / span 1 / span {east - west}"}))

    in_bed = {}
    for b in plan["blocks"]:
        in_bed[b["name"]] = in_bed.get(b["name"], 0) + b["plants"]
    summary = ", ".join(amount(n, name) for name, n in in_bed.items()) or "nothing planted"
    marked = "".join(f" {said}." for said in marks_said({kind: list(marks.values()).count(kind) for kind in ("path", "keep")}))
    size = {"maxWidth": f"{math.floor(length * square_size(width, length))}px"}
    drawing = [
        html.Div([html.Span(f"North{', with a trellis' if trellis else ''}{', water on this side' if water_side == 'north' else ''}", className="north"), html.Span(f"{length} ft")], className="bed-edge", style=size),
        html.Div(free + blocks, className="bed-grid" + (" small" if square < 24 else ""), role="group", **{"data-rows": width, "data-cols": length},
                 **{"aria-label": f"Plan of {bed_name}, {width} by {length} feet, from the north edge: {summary}.{' A trellis runs along the north edge.' if trellis else ''} {plan['free']} square{'' if plan['free'] == 1 else 's'} free.{marked}"},
                 style={**size, "aspectRatio": f"{length} / {width}", "gridTemplateColumns": f"repeat({length}, minmax(0, 1fr))",
                        "gridTemplateRows": f"repeat({width}, minmax(0, 1fr))"}),
        html.Div([html.Span("South, water on this side" if water_side == "south" else "South"), html.Span(f"{width} ft deep")], className="bed-edge", style=size),
    ]
    if any(b["fixed"] for b in plan["blocks"]):
        drawing.append(html.P([html.I(className="mark"), "Placed by you"], className="caption"))
    if water_side in ("east", "west"):
        drawing.append(html.P(f"The water is on the {water_side} side.", className="caption"))
    if marks:
        kinds = [("path", "Path"), ("keep", "Kept empty")]
        drawing.append(html.P([part for kind, words in kinds if kind in marks.values() for part in (html.I(className=f"swatch {kind}"), words)], className="caption bed-marks"))
    if numbered:
        drawing.append(html.P("Numbers match the list.", className="caption"))
    if blank:
        # A hover label is no use on a phone
        drawing.append(html.Details([
            html.Summary("What's in the squares too small to label"),
            html.Ol([html.Li(f"Row {row} from the north: {', '.join(amount(n, name) for name, n in plants.items())}")
                     for row, plants in sorted(blank.items())]),
        ], className="bed-key"))
    return drawing, numbered

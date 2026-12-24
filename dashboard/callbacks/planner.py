# planner.py
# The Planner tab: the list of plants, the drawing of the bed, and what fits

import math

from dash import ALL, callback, clientside_callback, html, Input, Output, State

from dashboard import helpers
from dashboard.almanac import COMMON_PLANTS, NOT_IN_FIRST_BED, amount, bed_plants, capitalize, name_list
from dashboard.planner import plan_bed


STARTER_NOTE = (f"{len(NOT_IN_FIRST_BED)} more of the starter plants don't fit when all {len(COMMON_PLANTS)} grow without supports in a 4 by 8 bed: "
                "garlic, which is planted in fall, and spinach, which is over by summer. You can add them here.")


# ── Adding a plant ────────────────────────────────────────────────────────────
# Done in the browser, and only adds one row. When the server rebuilt the list, a
# count typed while it was working was lost. Before anything is picked, adding one
# to the starter plants picks them all, so nothing on the screen disappears.
clientside_callback(
    """function(name, picked, options, spaces, row, starters) {
        const same = window.dash_clientside.no_update;
        if (!name) return [same, same, same, same];
        const filled = JSON.stringify(row).replaceAll('"%COUNT%"', spaces[name].start).replaceAll("%PLANT%", name);
        const list = new window.dash_clientside.Patch().append([], JSON.parse(filled)).build();
        return [list, [...(picked.length ? picked : starters), name], options.filter(o => o !== name), null];
    }""",
    Output("bed-rows", "children"),
    Output("selected-plants-store", "data", allow_duplicate=True),
    Output("add-plant", "options"),
    Output("add-plant", "value"),
    Input("add-plant", "value"),
    State("selected-plants-store", "data"),
    State("add-plant", "options"),
    State("plant-spaces", "data"),
    State("empty-row", "data"),
    State("starter-plants", "data"),
    prevent_initial_call=True,
)


# ── Size and counts ───────────────────────────────────────────────────────────
# Dash sends nothing for a number out of range, the same as for an empty box, so this
# looks at the box itself. Empty means none; anything else unusable keeps the last count.
clientside_callback(
    """function(width, length, mode, counts, ids, old, spaces) {
        const whole = (value, low, high) => Number.isInteger(value) && value >= low && value <= high;
        const bed = {
            ...old,  // what it's arranged by, and where moved blocks go
            width: whole(width, 1, 20) ? width : old.width,
            length: whole(length, 1, 40) ? length : old.length,
            mode: mode,
            counts: {...old.counts},
        };
        const kept = [], each = [], totals = [];
        ids.forEach((id, i) => {
            const start = spaces[id.plant].start, space = spaces[id.plant][mode];
            const before = old.counts[id.plant] ?? start, block = space.across * space.deep;
            let count = counts[i];
            if (!whole(count, 0, 999)) {
                const box = document.getElementById(JSON.stringify(id, Object.keys(id).sort()));
                const empty = !box || (box.value === "" && !box.validity.badInput);
                count = empty ? 0 : before;
                if (!empty) kept.push(`${id.plant} is still ${before}.`);
            }
            each.push(space.per > 1 ? `${space.per}/sq ft` : `× ${block} sq ft`);
            totals.push(String(count ? Math.max(Math.ceil(count / space.per), space.together) * block : 0));
            // The starting count is worked out again each time, so it isn't kept
            if (count === start) delete bed.counts[id.plant]; else bed.counts[id.plant] = count;
        });
        const size = whole(width, 1, 20) && whole(length, 1, 40) ? "" :
            `A bed can be 1 to 20 feet by 1 to 40 feet, in whole feet. This one is still ${bed.width} by ${bed.length}.`;
        return [JSON.stringify(bed) === JSON.stringify(old) ? window.dash_clientside.no_update : bed, size,
                kept.length ? `A count is a whole number from 0 to 999. ${kept.join(" ")}` : "", each, totals];
    }""",
    Output("bed-store", "data", allow_duplicate=True),
    Output("bed-help", "children"),
    Output("count-help", "children"),
    Output({"type": "each", "plant": ALL}, "children"),
    Output({"type": "total", "plant": ALL}, "children"),
    Input("bed-width", "value"),
    Input("bed-length", "value"),
    Input("spacing", "value"),
    Input({"type": "count", "plant": ALL}, "value"),
    State({"type": "count", "plant": ALL}, "id"),
    State("bed-store", "data"),
    State("plant-spaces", "data"),
    prevent_initial_call=True,
)


# ── Arranging and moving ──────────────────────────────────────────────────────
# assets/move.js says which block went where: {plant, keep, to}. keep is where that
# plant's other moved blocks are, without any that no longer fit.
clientside_callback(
    """function(moved, by, clicks, old) {
        const same = window.dash_clientside.no_update;
        if (!old) return same;
        const {arrange: _, at: __, ...bed} = old, asked = dash_clientside.callback_context.triggered_id;
        const at = asked === "auto-arrange" ? {} : {...old.at};
        if (asked === "bed-moved" && moved) at[moved.plant] = [...moved.keep, moved.to];
        if (by !== "height") bed.arrange = by;
        if (Object.keys(at).length) bed.at = at;
        return JSON.stringify(bed) === JSON.stringify(old) ? same : bed;
    }""",
    Output("bed-store", "data", allow_duplicate=True),
    Input("bed-moved", "data"),
    Input("arrange", "value"),
    Input("auto-arrange", "n_clicks"),
    State("bed-store", "data"),
    prevent_initial_call=True,
)

# A new drawing ends any move that was under way, and gives the keyboard its place back
clientside_callback(
    "function() { window.bedMove?.drawn(); return window.dash_clientside.no_update; }",
    Output("bed", "title"),
    Input("bed", "children"),
)


# ── The bed ───────────────────────────────────────────────────────────────────
# Keep ALL out of this callback. With it, a late reply for "1" could land after the
# one for "12", and the bed showed the wrong count until the next change.
@callback(
    Output("bed-squares", "children"),
    Output("bed-fit", "children"),
    Output("bed-fit", "className"),
    Output("bed", "children"),
    Output("bed-left-out", "children"),
    Output("bed-free", "children"),
    Output("bed-rows", "className"),
    Output("bed-trellis", "children"),
    Output("starter-note", "children"),
    Output("bed-side", "style"),
    Output("bed-loose", "children"),
    Output("auto-arrange", "style"),
    Input("bed-store", "data"),
    Input("selected-plants-store", "data"),
    State("is-phone", "data"),
    State("city-store", "data"),
)
def draw_bed(bed, picked, is_phone, city):
    names = bed_plants(picked)  # the list's order, for the numbers
    con = helpers.get_con()
    spaces = helpers.plant_spaces(con)
    needs_support = dict(con.execute("SELECT common_name, needs_support FROM plants").fetchall())
    # When each plant first goes outside here, for arranging by planting time
    first_out = dict(con.execute("""
        SELECT common_name, DAYOFYEAR(MIN(outdoor_start)) FROM planting_windows JOIN plants USING (plant_id)
        WHERE city = ? GROUP BY common_name
    """, [city]).fetchall())
    con.close()
    counts = {name: bed["counts"].get(name, spaces[name]["start"]) for name in names}
    width, length = bed["width"], bed["length"]
    plan = plan_bed(width, length, [(name, spaces[name][bed["mode"]], needs_support[name], counts[name], first_out.get(name)) for name in names],
                    bed.get("at"), bed.get("arrange", "height"))
    squares = width * length

    fit, fits = fit_sentence(plan, "Your picks" if picked else f"The {len(names)} starter plants")
    drawing, numbered = draw(plan, width, length, names, is_phone)
    return (
        f"{squares} square{'' if squares == 1 else 's'}",
        fit, "fits" if fits else "over",
        drawing,
        left_out_sentence(plan["left_out"]),
        str(plan["free"]),
        "bed-rows numbered" if numbered else "bed-rows",
        support_sentence(plan, spaces, bed["mode"]),
        "" if picked else STARTER_NOTE,
        # About how tall the drawing is with its captions, so a deep bed can stay in view: see .bed-side
        {"--tall": f"{math.ceil(width * square_size(width, length)) + 130}px"},
        loose_sentence(plan["loose"]),
        {} if plan["loose"] or any(b["fixed"] for b in plan["blocks"]) else {"display": "none"},
    )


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


def draw(plan, width, length, names, is_phone):
    """(the drawing, whether it uses numbers). A name that won't fit in its block
    becomes the plant's number in the list. A square of several plants says how many."""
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
    free = [html.Div(className="square", style={"gridArea": f"{r + 1} / {c + 1}"}, **{"data-row": r, "data-col": c})
            for r in range(width) for c in range(length) if (r, c) not in taken]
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
    size = {"maxWidth": f"{math.floor(length * square_size(width, length))}px"}
    drawing = [
        html.Div([html.Span("North, with a trellis" if trellis else "North", className="north"), html.Span(f"{length} ft")], className="bed-edge", style=size),
        html.Div(free + blocks, className="bed-grid" + (" small" if square < 24 else ""), role="group", **{"data-rows": width, "data-cols": length},
                 **{"aria-label": f"Bed plan, {width} by {length} feet, from the north edge: {summary}.{' A trellis runs along the north edge.' if trellis else ''} {plan['free']} square{'' if plan['free'] == 1 else 's'} free."},
                 style={**size, "aspectRatio": f"{length} / {width}", "gridTemplateColumns": f"repeat({length}, minmax(0, 1fr))",
                        "gridTemplateRows": f"repeat({width}, minmax(0, 1fr))"}),
        html.Div([html.Span("South"), html.Span(f"{width} ft deep")], className="bed-edge", style=size),
    ]
    if any(b["fixed"] for b in plan["blocks"]):
        drawing.append(html.P([html.I(className="mark"), "Placed by you"], className="caption"))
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

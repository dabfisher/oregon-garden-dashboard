# planner.py
# The Planner tab: the list of plants, the drawing of the bed, and what fits

import math

from dash import ALL, callback, clientside_callback, html, Input, Output, State

from dashboard import helpers
from dashboard.almanac import capitalize, in_prose, name_list, plants_shown
from dashboard.layout import bed_row
from dashboard.planner import plan_bed


# ── The list ──────────────────────────────────────────────────────────────────
# Rebuilt only when the plants change, so typing a count doesn't lose the cursor
@callback(
    Output("bed-rows", "children"),
    Output("add-plant", "options"),
    Input("selected-plants-store", "data"),
    State("bed-store", "data"),
)
def list_plants(picked, bed):
    con = helpers.get_con()
    squares = dict(con.execute("SELECT common_name, square_feet_needed FROM plants ORDER BY common_name").fetchall())
    con.close()
    shown = sorted(plants_shown(picked))
    return ([bed_row(name, squares[name], bed["counts"].get(name, 1)) for name in shown],
            [name for name in squares if name not in shown])


# Before anything is picked, adding one to the 20 starter plants picks all 21, so
# the list on the screen only ever grows by the plant that was added
@callback(
    Output("selected-plants-store", "data", allow_duplicate=True),
    Output("add-plant", "value"),
    Input("add-plant", "value"),
    State("selected-plants-store", "data"),
    prevent_initial_call=True,
)
def add_plant(name, picked):
    if not name:
        return picked, None
    return sorted({*plants_shown(picked), name}), None


# ── Size and counts ───────────────────────────────────────────────────────────
# A size out of range keeps the last good one. An empty count means none.
clientside_callback(
    """function(width, length, counts, ids, old) {
        const whole = (value, high) => Number.isInteger(value) && value >= 1 && value <= high;
        const bed = {
            width: whole(width, 20) ? width : old.width,
            length: whole(length, 40) ? length : old.length,
            counts: {...old.counts},
        };
        ids.forEach((id, i) => { bed.counts[id.plant] = Math.min(99, Math.max(0, Math.floor(counts[i]) || 0)); });
        const totals = ids.map(id => String(id.squares * bed.counts[id.plant]));
        // One is the default, so it isn't kept
        ids.forEach(id => { if (bed.counts[id.plant] === 1) delete bed.counts[id.plant]; });
        const help = whole(width, 20) && whole(length, 40) ? "" :
            `A bed can be 1 to 20 feet by 1 to 40 feet, in whole feet. This one is still ${bed.width} by ${bed.length}.`;
        return [JSON.stringify(bed) === JSON.stringify(old) ? window.dash_clientside.no_update : bed, help, totals];
    }""",
    Output("bed-store", "data", allow_duplicate=True),
    Output("bed-help", "children"),
    Output({"type": "total", "plant": ALL}, "children"),
    Input("bed-width", "value"),
    Input("bed-length", "value"),
    Input({"type": "count", "plant": ALL, "squares": ALL}, "value"),
    State({"type": "count", "plant": ALL, "squares": ALL}, "id"),
    State("bed-store", "data"),
    prevent_initial_call=True,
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
    Input("bed-store", "data"),
    Input("selected-plants-store", "data"),
    State("is-phone", "data"),
)
def draw_bed(bed, picked, is_phone):
    names = sorted(plants_shown(picked))
    con = helpers.get_con()
    plants = {name: rest for name, *rest in con.execute(
        "SELECT common_name, square_feet_needed, needs_support FROM plants").fetchall()}
    con.close()
    counts = {name: bed["counts"].get(name, 1) for name in names}
    width, length = bed["width"], bed["length"]
    plan = plan_bed(width, length, [(name, *plants[name], counts[name]) for name in names])
    squares = width * length

    fit, fits = fit_sentence(plan, "Your picks" if picked else "The 20 starter plants")
    drawing, numbered = draw(plan, width, length, names, is_phone)
    return (
        f"{squares} square{'' if squares == 1 else 's'}",
        fit, "fits" if fits else "over",
        drawing,
        left_out_sentence(plan["left_out"]),
        str(plan["free"]),
        "bed-rows numbered" if numbered else "bed-rows",
    )


def fit_sentence(plan, who):
    """(sentence, whether everything fits)"""
    free = f"{plan['free']} square{'' if plan['free'] == 1 else 's'}"
    if plan["over"]:
        return f"{who} are over by {plan['over']} square{'' if plan['over'] == 1 else 's'}.", False
    if plan["left_out"]:
        names = name_list([p["name"] for p in plan["left_out"]], 3)
        return f"{capitalize(free)} {'is' if plan['free'] == 1 else 'are'} free, but not in the right shape for {names}.", False
    if not plan["blocks"]:
        return "Nothing is in the bed yet.", True
    return (f"{who} fit, with {free} free." if plan["free"] else f"{who} fit exactly."), True


def left_out_sentence(left_out):
    reasons = {}
    for plant in left_out:
        reasons.setdefault(plant["reason"], []).append(f"{plant['count']} {in_prose(plant['name'])}")
    return " ".join(f"Didn't fit ({reason}): {', '.join(plants)}." for reason, plants in reasons.items())


def draw(plan, width, length, names, is_phone):
    """(the drawing, whether it uses numbers). A name that won't fit in its block
    becomes the plant's number in the list."""
    # The server can't measure text, so these are safe guesses: the narrowest the bed
    # gets on the screen, and about 7px a letter
    square = min((280 if is_phone else 650) / length, 90, 900 / width)
    numbered = False

    def label(block):
        nonlocal numbered
        room, lines, line = block["across"] * square - 8, 1, 0
        for word in block["name"].split():
            if len(word) * 7.2 > room:
                break
            if line and line + (len(word) + 1) * 7.2 > room:
                lines, line = lines + 1, 0
            line += (len(word) + 1) * 7.2
        else:
            if lines * 16 <= block["deep"] * square - 6:
                return block["name"]
        numbered = True
        number = str(names.index(block["name"]) + 1)
        return number if len(number) * 7.2 <= room else ""

    taken = {(r, c) for b in plan["blocks"] for r in range(b["row"], b["row"] + b["deep"])
             for c in range(b["col"], b["col"] + b["across"])}
    free = [html.Div(className="square", style={"gridArea": f"{r + 1} / {c + 1}"})
            for r in range(width) for c in range(length) if (r, c) not in taken]
    blocks = [html.Div(label(b), className="block", title=b["name"], style={
        "gridArea": f"{b['row'] + 1} / {b['col'] + 1} / span {b['deep']} / span {b['across']}"}) for b in plan["blocks"]]

    in_bed = {}
    for b in plan["blocks"]:
        in_bed[b["name"]] = in_bed.get(b["name"], 0) + 1
    summary = ", ".join(f"{n} {in_prose(name)}" for name, n in in_bed.items()) or "nothing planted"
    size = {"maxWidth": f"{math.floor(length * min(90, 720 / length, 900 / width))}px"}
    drawing = [
        html.Div([html.Span("North", className="north"), html.Span(f"{length} ft")], className="bed-edge", style=size),
        html.Div(free + blocks, className="bed-grid" + (" small" if square < 24 else ""), role="img",
                 **{"aria-label": f"Bed plan, {width} by {length} feet, from the north edge: {summary}. {plan['free']} squares free."},
                 style={**size, "aspectRatio": f"{length} / {width}", "gridTemplateColumns": f"repeat({length}, minmax(0, 1fr))",
                        "gridTemplateRows": f"repeat({width}, minmax(0, 1fr))"}),
        html.Div([html.Span("South"), html.Span(f"{width} ft deep")], className="bed-edge", style=size),
    ]
    if numbered:
        drawing.append(html.P("Numbers match the list." if square >= 23 else
                              "Not every square has room for a label. Numbers match the list.", className="caption"))
    return drawing, numbered

# year.py
# "The year in [city]": frost, soil temperature and every plant's windows on one scale

from datetime import date, timedelta
from urllib.parse import quote

from dash import callback, html, Input, Output

from dashboard import helpers
from dashboard.almanac import capitalize, plants_shown
from dashboard.planting_status import day, load_plants
from dashboard.units import temp

MOST_ROWS = 20  # the rest fold away, so the picker below stays within reach
SOIL_LOW, SOIL_HIGH = 28, 84  # one scale, so cities can be compared; a hotter city stretches it


def pattern_note(plant, windows):
    if plant["planting_pattern"] == "spring_and_fall" and len(windows) == 1:
        return f"{windows[0]['window_type'].lower()} only"  # the other window doesn't work in this city
    return {
        "one_window": "one window",
        "repeat_sowing": f"sow every {windows[0]['repeat_every_weeks']} weeks",
        "spring_and_fall": "spring and fall",
        "fall_planted": "plant in fall",
        "perennial": "perennial",
        "bulb": "bulb, plant in fall" if windows[0]["window_type"] == "Fall" else "bulb, plant in spring",
    }[plant["planting_pattern"]]


def soil_curve(soil, top):
    """The curve as an image: Dash has no drawing elements of its own. It
    stretches to fit, and the line keeps its thickness. The CSS uses it as a
    mask over the soil color, because an image can't read the page's colors."""
    temps = [t for _, t in soil]
    points = []
    for i in [*range(0, len(soil), 5), len(soil) - 1]:
        nearby = temps[max(0, i - 7):i + 8]  # about two weeks: the daily wobble isn't information
        points.append(f"{i} {(top - sum(nearby) / len(nearby)) / (top - SOIL_LOW) * 100:.1f}")
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 365 100" preserveAspectRatio="none">'
        f'<path d="M{" L".join(points)}" fill="none" stroke="black" stroke-width="2" vector-effect="non-scaling-stroke"/></svg>'
    )
    return f"url('data:image/svg+xml,{quote(svg)}')"


def plant_bars(windows, at):
    """One plant's bars and ticks. Hover, tap or tab to a bar for its exact dates."""
    bars, previous_end = [], None
    for w in windows:
        start, last, indoor, every = (w[k] for k in ("outdoor_start", "last_planting_date", "indoor_start", "repeat_every_weeks"))

        def bar(kind, first, end, tip):
            side = " tip-left" if at(first) > 40 else ""  # so it stays on a phone's screen
            return html.Div(className=f"bar {kind}{side}", tabIndex=0, role="img", **{"data-tip": tip, "aria-label": tip},
                            style={"left": f"{at(first):.2f}%", "width": f"{max(at(end) - at(first), 0.4):.2f}%"})

        if indoor:
            # Fall seedlings start while the spring bar is still running, so draw
            # only the part that doesn't cover it, and nothing if that's a sliver.
            # The tips have the real date.
            first = max(indoor, previous_end or indoor)
            tip = f"Start indoors {day(indoor)}, outside from {day(start)}"
            if first <= start - timedelta(days=7):
                bars.append(bar("indoors", first, start, tip))
        risky = w["risky_from"]
        safe_end = risky - timedelta(days=1) if risky else last
        tip = f"Plant outside {day(start)} to {day(safe_end)}"
        if every:
            tip += f", again every {every} weeks"
        elif indoor:
            tip += f" (start indoors {day(indoor)})"
        if safe_end >= start:  # some springs are a gamble from the first day
            bars.append(bar("outside", start, risky or last, tip))
        if every:
            sowing = start
            while sowing <= last:
                bars.append(html.Div(className="tick", style={"left": f"{at(sowing):.2f}%"}))
                sowing += timedelta(weeks=every)
        if risky:
            bars.append(bar("outside-risky", max(risky, start), last,
                            f"At risk of heat {day(max(risky, start))} to {day(last)}: it may mature in days that are too hot"))
        previous_end = last
    return bars


@callback(
    Output("year", "children"),
    Input("city-dropdown", "value"),
    Input("selected-plants-store", "data"),
    Input("unit-store", "data"),
)
def update_year(city, selected_plants, unit):
    if not city:
        return []
    today = helpers.today()
    con = helpers.get_con()
    plants = load_plants(con, city, plants_shown(selected_plants))
    soil = con.execute("""
        SELECT date, avg_shallow_soil_temp FROM daily_data WHERE city = ? ORDER BY date
    """, [city]).fetchall()
    safe, fall, *_ = helpers.frost(con, city)
    con.close()

    year = soil[0][0].year

    def at(d):
        """How far through the year, in percent."""
        return (d - date(d.year, 1, 1)).days / 365 * 100

    warmest, peak = max(soil, key=lambda row: row[1])
    top = max(SOIL_HIGH, peak + 2)  # Kuna's soil gets hotter than the other cities' shared scale
    today_at = at(today)

    band = html.Div([
        html.Div(className="frost-likely", style={"left": 0, "width": f"{at(safe):.2f}%"}),
        # No fall shading where many falls have no freeze: see helpers.frost
        html.Div(className="frost-likely", style={"left": f"{at(fall):.2f}%", "right": 0}) if fall else None,
        html.Div(day(safe), className="frost-date spring", style={"left": f"{at(safe):.2f}%"}),
        # Inside the shading where it fits (Bend), so on a phone the labels don't collide
        html.Div(day(fall), className="frost-date", style=(
            {"left": f"{at(fall):.2f}%"} if at(fall) < 80 else {"right": f"{100 - at(fall):.2f}%"})) if fall else None,
        html.Div(className="soil-curve", style={"maskImage": soil_curve(soil, top), "WebkitMaskImage": soil_curve(soil, top)}, role="img", **{"aria-label": (
            f"Average soil temperature through the year: lowest {temp(min(t for _, t in soil), unit)}, "
            f"highest {temp(peak, unit)} in {warmest:%B}")}),
        html.Div(f"soil {temp(peak, unit)}", className="soil-peak", style={
            "left": f"{at(warmest):.2f}%", "top": f"{(top - peak) / (top - SOIL_LOW) * 100:.0f}%"}),
    ], className="band")

    months = html.Div([
        html.Span(f"{date(year, m, 1):%b}", style={"left": f"{at(date(year, m, 1)):.2f}%"}) for m in range(1, 13)
    ], className="months")

    rows = [html.Div([
        html.Div([html.Div(plant["common_name"], className="plant-name"),
                  html.Div(pattern_note(plant, windows), className="plant-note")]),
        html.Div(plant_bars(windows, at), className="track") if windows[0]["status"] == "ok" else
        html.Div(capitalize(windows[0]["status"]), className="track no-window"),
    ], className="plant-row") for plant, windows in plants]

    return [
        html.Div([
            html.H2(f"The year in {city}"),
            html.Div([
                html.Span([html.I(className="key-indoors"), "Start indoors"]),
                html.Span([html.I(className="key-outside"), "Plant outside"]),
                html.Span([html.I(className="key-outside-risky"), "At risk of heat"]),
                html.Span([html.I(className="key-frost"), "Frost likely"]),
                html.Span([html.I(className="key-soil"), "Soil temperature"]),
            ], className="key"),
        ], className="section-head"),
        html.Div([
            html.Div([html.Div(), band], className="year-line"),
            html.Div([html.Div(), months], className="year-line"),
            html.Div(rows[:MOST_ROWS], className="plant-rows"),
            html.Details([html.Summary(f"Show all {len(rows)} plants"), html.Div(rows[MOST_ROWS:])],
                         className="more-plants") if len(rows) > MOST_ROWS else None,
            # Laid over the same column as the bars, so it runs through every row
            html.Div(html.Div(html.Span("Today", style={"transform": f"translateX(-{today_at:.0f}%)"}),
                              className="today-line", style={"left": f"{today_at:.2f}%"}),
                     className="year-overlay"),
        ], className="year-plot"),
        html.P("Hover over or tap a bar for its dates. Ticks are repeat sowings. "
               "A green outline is a gamble: the crop would mature in days a little too hot for it.", className="caption year-caption"),
    ]

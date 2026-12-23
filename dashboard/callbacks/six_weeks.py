# six_weeks.py
# "The next six weeks": a ruler with a dot on each date, and the list under it

from datetime import timedelta

from dash import callback, html, Input, Output

from dashboard import helpers
from dashboard.almanac import WINTER_MONTHS, open_now, plants_shown, six_weeks, watering, with_empty_weeks
from dashboard.planting_status import day, week_plan


@callback(
    Output("six-weeks", "children"),
    Input("city-dropdown", "value"),
    Input("selected-plants-store", "data"),
)
def update_six_weeks(city, selected_plants):
    if not city:
        return []
    today = helpers.today()
    end = today + timedelta(days=42)
    monday = today - timedelta(days=today.weekday())
    con = helpers.get_con()
    plan = week_plan(con, city, plants_shown(selected_plants), today)
    soil = {(d.month, d.day): t for d, t in con.execute(
        "SELECT date, avg_shallow_soil_temp FROM daily_data WHERE city = ?", [city]).fetchall()}
    soil.setdefault((2, 29), soil[(2, 28)])  # the table only has Feb 29 in leap years
    safe = con.execute("SELECT late_spring_frost FROM frost_dates WHERE city = ?", [city]).fetchone()[0]
    week = helpers.week_rain(con, city, monday)
    con.close()

    now = open_now(plan)
    rows = six_weeks(plan, soil, safe, today)
    # With something open now, no week is really empty
    rows = now + (rows if now else with_empty_weeks(rows, today))

    what, why = watering(week, monday)
    if monday.month not in WINTER_MONTHS:
        when = "This week"
    else:
        when = "All six weeks" if end.month in WINTER_MONTHS else "Until March"
    rows.append({"kind": "water", "dates": [], "when": when, "what": what, "why": why, "warning": None})

    def at(date):
        return {"left": f"{(date - today).days / 42 * 100:.2f}%"}

    dots = {d: r["kind"] for r in rows for d in r["dates"]}
    if now:
        dots[today] = now[-1]["kind"]
    ruler = [html.Div("Today", className="ruler-today"), html.Div(className="ruler-line")]
    for n in range(7):
        date = today + timedelta(weeks=n)
        ruler.append(html.Div(html.Span(day(date)), className="ruler-week", style=at(date)))
    ruler += [html.Div(className=f"dot {kind}", style=at(date)) for date, kind in dots.items()]

    return [
        html.Div([html.H2("The next six weeks"), html.Div(f"{day(today)} to {day(end)}", className="caption")],
                 className="section-head"),
        html.Div(ruler, className="ruler"),
        html.Ol([html.Li([
            html.Div(row["when"], className="when"),
            html.Div(row["what"], className="what"),
            html.Div([row["why"], html.Span(f" {row['warning']}", className="frost") if row["warning"] else None],
                     className="why"),
        ], className=row["kind"]) for row in rows], className="agenda"),
    ]

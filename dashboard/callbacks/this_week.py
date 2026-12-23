# this_week.py
# The "This week in [city]" section at the top: what to do now

from datetime import timedelta

from dash import callback, html, Input, Output

from dashboard import helpers
from dashboard.callbacks.weather import WINTER_MONTHS
from dashboard.planting_status import FOR_FALL, OUTSIDE, SOW_AGAIN, START_INDOORS, day, week_plan

# Shown until someone picks plants: 20 common vegetables and herbs
COMMON_PLANTS = [
    "Tomato", "Pepper", "Zucchini", "Cucumber", "Bush Bean", "Sweet Corn", "Potato",
    "Onion", "Carrot", "Beet", "Radish", "Lettuce", "Spinach", "Kale", "Broccoli",
    "Pea", "Garlic", "Basil", "Cilantro", "Parsley",
]
MAX_SHOWN = 20  # never cuts the starter list, only a very long selection

LISTS = [
    ("Start indoors", (START_INDOORS,)),
    ("Plant outside", OUTSIDE),
    ("Sow again", (SOW_AGAIN,)),
    ("Plant for fall", (FOR_FALL,)),
]


def watering_line(week, monday):
    """week is (rain in inches, how many days it covers). Winter goes by the
    week's Monday, as in the rain chart, so the two always agree."""
    if monday.month in WINTER_MONTHS:
        return "Watering: not needed in winter."
    if week[1] < 7:
        return "Watering: no rain data for this week."
    rain = round(week[0], 1)  # as shown, so it can't say "add about 0.0 in"
    if rain >= 1:
        return f"Watering: not needed. {rain:.1f} in of rain this week, including the forecast."
    return f"Watering: add about {1 - rain:.1f} in. Rain covers {rain:.1f} in of the 1 in gardens need this week."


@callback(
    Output("this-week", "children"),
    Input("city-dropdown", "value"),
    Input("selected-plants-store", "data"),
)
def update_this_week(selected_city, selected_plants):
    if not selected_city:
        return []

    today = helpers.today()
    monday = today - timedelta(days=today.weekday())
    con = helpers.get_con()
    plan = week_plan(con, selected_city, selected_plants or COMMON_PLANTS, today)
    week = con.execute("""
        SELECT SUM(precipitation), COUNT(precipitation) FROM six_weeks_weather
        WHERE city = ? AND date >= ? AND date < ?
    """, [selected_city, monday, monday + timedelta(days=7)]).fetchone()
    con.close()

    columns = []
    for title, statuses in LISTS:
        entries = [
            (entry["plant"]["common_name"], reason, entry["warning"] if title != "Start indoors" else None)
            for entry in plan for status, reason in entry["actions"] if status in statuses
        ]
        items = [
            html.Li([
                html.Strong(name), html.Span(f" {reason[0].lower()}{reason[1:]}"),
                html.Span(f" ❄ {warning}", className="week-warning") if warning else None,
            ]) for name, reason, warning in entries[:MAX_SHOWN]
        ]
        if len(entries) > MAX_SHOWN:
            items.append(html.Li(f"and {len(entries) - MAX_SHOWN} more"))
        columns.append(html.Div([
            html.H3(title),
            html.Ul(items) if items else html.P("Nothing this week", className="week-none"),
        ], className="week-list"))

    return [
        html.Div([
            html.H2(f"This week in {selected_city}"),
            html.Span("Your plants" if selected_plants else "20 common vegetables and herbs. Pick plants to see yours."),
        ], className="week-hed"),
        html.Div(columns, className="week-lists"),
        html.P(coming_up(plan, today), className="week-next"),
        html.P(watering_line(week, monday), className="week-water"),
    ]


def coming_up(plan, today):
    """Everything that starts in the next 7 days, or else whatever starts first.
    The lists only cover today, so this is where the rest of the week shows."""
    starts = sorted(
        (entry["next_start"], entry["plant"]["common_name"]) for entry in plan if entry["next_start"]
    )
    if not starts:
        return "None of these plants have a planting window here."
    until = max(starts[0][0], today + timedelta(days=7))
    dates = {}
    for start, name in starts:
        if start <= until:
            dates.setdefault(start, []).append(name)
    return "Coming up: " + "; ".join(f"{day(start)}: {', '.join(names)}" for start, names in dates.items()) + "."

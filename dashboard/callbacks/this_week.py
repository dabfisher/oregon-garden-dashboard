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


def watering_line(week, today):
    """week is (rain in inches, how many days it covers), or None."""
    if today.month in WINTER_MONTHS:
        return "Watering: not needed in winter."
    if not week or week[1] < 7:
        return "Watering: no rain data for this week."
    rain = week[0]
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

    columns, shown = [], 0
    for title, statuses in LISTS:
        entries = [
            (entry["plant"]["common_name"], reason, entry["warning"] if title != "Start indoors" else None)
            for entry in plan for status, reason in entry["actions"] if status in statuses
        ]
        shown += len(entries)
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
        # An empty week would otherwise look broken, and most of winter is empty
        html.P(coming_up(plan), className="week-next") if not shown else None,
        html.P(watering_line(week, today), className="week-water"),
    ]


def coming_up(plan):
    starts = sorted(
        (entry["next_start"], entry["plant"]["common_name"]) for entry in plan if entry["next_start"]
    )
    if not starts:
        return "None of these plants have a planting window here."
    first = starts[0][0]
    names = [name for start, name in starts if start == first]
    return f"Coming up: {', '.join(names)}, around {day(first)}."

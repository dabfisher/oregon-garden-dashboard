# briefing.py
# The few sentences under the headline, and the margin note about frost dates

from datetime import timedelta

from dash import callback, html, Input, Output

from dashboard import helpers
from dashboard.almanac import briefing, long_day, no_fall_freeze, plants_shown, watering_sentence
from dashboard.planting_status import week_plan


@callback(
    Output("briefing", "children"),
    Output("frost-note", "children"),
    Input("city-dropdown", "value"),
    Input("selected-plants-store", "data"),
    Input("unit-store", "data"),
)
def update_briefing(city, selected_plants, unit):
    if not city:
        return [], []
    today = helpers.today()
    monday = today - timedelta(days=today.weekday())
    con = helpers.get_con()
    plan = week_plan(con, city, plants_shown(selected_plants), today)
    safe, fall, years, without = helpers.frost(con, city)
    average, = con.execute("SELECT avg_last_freeze_10yr FROM frost_dates WHERE city = ?", [city]).fetchone()
    week = helpers.week_rain(con, city, monday)
    weeks = helpers.rain_weeks(con, city, today)
    state = helpers.state(con, city)
    # From next Monday, because the weeks above already count this week's forecast
    next_monday, end = monday + timedelta(days=7), today + timedelta(days=10)
    coming, coming_days = con.execute("""
        SELECT SUM(precipitation), COUNT(precipitation) FROM six_weeks_weather
        WHERE city = ? AND date >= ? AND date < ?
    """, [city, next_monday, end]).fetchone()
    con.close()

    # An old saved forecast has weeks or days missing, and a total without them would be wrong
    complete = weeks and len(weeks) == (next_monday - weeks[0][0]).days // 7
    total = (sum(rain for _, rain, _ in weeks), weeks[0][0], len(weeks)) if complete else None
    coming = (coming, end - timedelta(days=1)) if coming_days == (end - next_monday).days else None

    sentences = briefing(plan, (city, safe, fall, years, without), today, unit)
    first = []
    for text, about_frost in sentences:
        first += [html.Span(text, className="frost" if about_frost else None), " "]
    note = [
        html.Strong(f"Why {long_day(safe)}"),
        # "By", not "before": in some years the last freeze falls on the date itself
        html.P(f"Over the last 30 years, {city}'s last spring freeze came by {long_day(safe)} "
               "in 9 years out of 10."),
        # model.py only has a 10-year average for spring, so this sentence names its period
        html.P(f"The average date over the last 10 years is {long_day(average)}, but about half of "
               "springs freeze after an average, so planting on it is a coin flip."),
        html.P(f"The first fall freeze averages {long_day(fall)}, also over 30 years." if fall else
               no_fall_freeze(city, years, without)),
    ]
    return [html.P(first), html.P(watering_sentence(week, monday, total, coming, state))], note

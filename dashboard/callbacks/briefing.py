# briefing.py
# The few sentences under the headline, and the margin note about frost dates

from datetime import timedelta

from dash import callback, html, Input, Output

from dashboard import helpers
from dashboard.almanac import briefing, long_day, plants_shown, watering_sentence
from dashboard.planting_status import week_plan


@callback(
    Output("briefing", "children"),
    Output("frost-note", "children"),
    Input("city-dropdown", "value"),
    Input("selected-plants-store", "data"),
)
def update_briefing(city, selected_plants):
    if not city:
        return [], []
    today = helpers.today()
    monday = today - timedelta(days=today.weekday())
    con = helpers.get_con()
    plan = week_plan(con, city, plants_shown(selected_plants), today)
    average, safe, fall = con.execute("""
        SELECT avg_last_freeze_10yr, late_spring_frost, avg_first_freeze
        FROM frost_dates WHERE city = ?
    """, [city]).fetchone()
    week = helpers.week_rain(con, city, monday)
    fallen = con.execute("""
        SELECT SUM(precipitation), MIN(date)::DATE, COUNT(*) FROM six_weeks_weather
        WHERE city = ? AND date >= ? AND date < ? AND precipitation IS NOT NULL
    """, [city, monday - timedelta(weeks=4), today]).fetchone()
    coming, coming_days = con.execute("""
        SELECT SUM(precipitation), COUNT(precipitation) FROM six_weeks_weather
        WHERE city = ? AND date >= ? AND date < ?
    """, [city, today, today + timedelta(days=10)]).fetchone()
    con.close()

    # An old saved forecast has days missing, and a total without them would be wrong
    fallen = fallen[:2] if fallen[2] and fallen[2] == (today - fallen[1]).days else None
    coming = coming if coming_days == 10 else None

    sentences = briefing(plan, (safe, fall), today)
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
        html.P(f"The first fall freeze averages {long_day(fall)}, also over 30 years."),
    ]
    return [html.P(first), html.P(watering_sentence(week, monday, fallen, coming))], note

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
        SELECT avg_last_freeze_10yr, late_spring_frost, avg_first_freeze_10yr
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
        html.P(f"In 9 of 10 years, the last spring freeze in {city} has passed by {long_day(safe)}, "
               "going by the last 30 years."),
        html.P(f"The average over the last 10 years, {long_day(average)}, is earlier, "
               "but about half of springs freeze after an average date."),
        html.P(f"The first fall freeze averages {long_day(fall)} (last 10 years)."),
    ]
    return [html.P(first), html.P(watering_sentence(week, monday, fallen, coming))], note

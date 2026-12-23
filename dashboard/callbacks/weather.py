# weather.py
# Rain for the last few weeks, and the next ten days

from datetime import timedelta

from dash import callback, html, Input, Output

from dashboard import helpers
from dashboard.almanac import WINTER_MONTHS, number_word
from dashboard.planting_status import day

BAR_HEIGHT = 110  # pixels, for the wettest week


def watering_label(irrigation_status, month, rain):
    """(label, bar style) for a week. model.py sets the status from inches of rain.
    Blue means the rain was enough; ochre means the garden needed water."""
    if month in WINTER_MONTHS:
        return "not needed", "enough"
    if round(rain, 1) >= 1:  # as shown: 0.96 reads "1.0", here and in the briefing
        return "enough", "enough"
    return {
        "No irrigation needed": ("enough", "enough"),
        "Light irrigation needed": ("water lightly", "light"),
        "Irrigation needed": ("water", "dry"),
    }[irrigation_status]


@callback(
    Output("rain", "children"),
    Input("city-dropdown", "value"),
)
def update_rain(city):
    if not city:
        return []
    today = helpers.today()
    monday = today - timedelta(days=today.weekday())
    con = helpers.get_con()
    # Only full weeks: a part week always looks dry, so it would say "water"
    # whatever the weather. This week counts, because the forecast completes it.
    # The start date keeps an old saved forecast from posing as recent weeks.
    weeks = con.execute("""
        SELECT DATE_TRUNC('week', w.date)::DATE AS week_start,
               ANY_VALUE(i.total_rainfall), ANY_VALUE(i.irrigation_status)
        FROM six_weeks_weather w
        JOIN irrigation_tracker i
          ON i.city = w.city AND i.week_start = DATE_TRUNC('week', w.date)
        WHERE w.city = ? AND w.date >= ?
        GROUP BY 1
        HAVING COUNT(w.precipitation) = 7 AND MIN(w.date) <= ?
        ORDER BY 1
    """, [city, monday - timedelta(weeks=4), today]).fetchall()
    con.close()

    if not weeks:
        return [html.H3("Rain"), html.P("There's no recent rain data right now.", className="caption")]

    # The forecast keeps 30 past days, so late in the week only four are complete
    title = f"Rain, last {number_word(len(weeks)).lower()} weeks" if len(weeks) > 1 else "Rain, this week"
    caption = "The dashed line is 1 inch, about what a garden needs each week in the growing season. "
    labels = [watering_label(status, start.month, rain) for start, rain, status in weeks]
    if all(start.month in WINTER_MONTHS for start, _, _ in weeks):
        caption += "From November to February it doesn't need watering, however dry a week is."
    else:
        winter = any(start.month in WINTER_MONTHS for start, _, _ in weeks)
        caption += f"Blue weeks had enough rain{', or were in winter, when beds don\'t need watering' if winter else ''}. "
        caption += "Ochre weeks needed water: solid under half an inch, outlined under 1 inch."
    if weeks[-1][0] == monday:
        caption += " This week includes the forecast."
    scale = BAR_HEIGHT / max(1.5, *(rain for _, rain, _ in weeks))

    return [
        html.H3(title),
        html.P(caption, className="caption"),
        html.Div([
            html.Div(className="one-inch", style={"bottom": f"{scale:.0f}px"}),
            *[html.Div([
                html.Span(f"{rain:.1f}"),
                html.Div(className=f"rain-bar {style}", style={"height": f"{rain * scale:.0f}px"}),
            ], className="rain-week") for (_, rain, _), (_, style) in zip(weeks, labels)],
        ], className="rain-chart"),
        html.Div([html.Div([html.Div(day(start)), html.Div(label)]) for (start, _, _), (label, _) in zip(weeks, labels)],
                 className="rain-chart rain-labels"),
    ]


@callback(
    Output("ten-days", "children"),
    Input("city-dropdown", "value"),
)
def update_ten_days(city):
    if not city:
        return []
    today = helpers.today()
    con = helpers.get_con()
    days = con.execute("""
        SELECT date::DATE, temp_max, temp_min, precipitation
        FROM six_weeks_weather
        WHERE city = ? AND date >= ? AND date < ? AND temp_max IS NOT NULL AND temp_min IS NOT NULL
        ORDER BY date
    """, [city, today, today + timedelta(days=10)]).fetchall()
    con.close()

    if not days:
        return [html.H3("Next ten days"), html.P("There's no forecast right now.", className="caption")]

    # Compared as shown, so a 32 in the list can't sit under "no freeze"
    freezing = [d for d, _, low, _ in days if round(low) <= 32]
    if freezing:
        freeze = html.Span(f"Freezing on {', '.join(day(d) for d in freezing)}." if len(freezing) < 4 else
                           f"Freezing on {len(freezing)} of {len(days)} nights.", className="frost")
    else:
        freeze = "No freeze in the forecast."

    def rain_text(rain):
        return "–" if rain is None else "dry" if rain < 0.01 else f"{rain:.2f}"

    return [
        html.H3("Next ten days"),
        html.P(["High and low in °F, rain in inches. ", freeze], className="caption"),
        html.Div([html.Div([
            html.Div(f"{d:%a}"), html.Div(day(d)),
            html.Div(f"{high:.0f}°", className="high"), html.Div(f"{low:.0f}°", className="low frost" if round(low) <= 32 else "low"),
            html.Div(rain_text(rain)),
        ]) for d, high, low, rain in days], className="days"),
    ]

# header.py
# City list, date and today's stats bar

from dash import callback, clientside_callback, html, Input, Output

from dashboard import helpers
from dashboard.helpers import fmt_time, get_con
from dashboard.theme import COLORS


@callback(
    Output("city-dropdown", "options"),
    Input("city-dropdown", "id")
)
def populate_city_dropdown(_):
    con = get_con()
    cities = con.execute(
        "SELECT DISTINCT city FROM planting_windows ORDER BY city"
    ).fetchall()
    con.close()
    return [{"label": r[0], "value": r[0]} for r in cities]


# ── Phone or not ──────────────────────────────────────────────────────────────
# Charts are drawn on the server, which can't see the screen. The browser reports
# its width once when the page loads. 768 matches the CSS in page.py.
clientside_callback(
    "function(_) { return window.innerWidth < 768; }",
    Output("is-phone", "data"),
    Input("city-dropdown", "id"),
)


# ── Header date ──────────────────────────────────────────────────────────────
@callback(
    Output("header-date", "children"),
    Output("header-year", "children"),
    Input("city-dropdown", "id"),
)
def update_header_date(_):
    now = helpers.today()
    return [
        html.Div(now.strftime("%A"), className="mag-date-dow"),
        html.Div(now.strftime("%B %d, %Y"), className="mag-date-full"),
    ], f"Intelligence · {now.year}"


# ── Today's stats bar ─────────────────────────────────────────────────────────
@callback(
    Output("today-stats-bar", "children"),
    Input("city-dropdown", "value")
)
def update_today_bar(selected_city):
    if not selected_city:
        return []

    con = get_con()
    today_row = con.execute("""
        SELECT temp_max, temp_min FROM six_weeks_weather
        WHERE city = ? AND date = ? AND temp_max IS NOT NULL AND temp_min IS NOT NULL
        LIMIT 1
    """, [selected_city, helpers.today()]).fetchone()

    sun_row = con.execute("""
        SELECT sunrise, sunset FROM daily_data
        WHERE city = ? AND date = ?
        LIMIT 1
    """, [selected_city, helpers.today()]).fetchone()
    con.close()

    high_str = f"{int(today_row[0])}°F" if today_row else "—"
    low_str  = f"{int(today_row[1])}°F" if today_row else "—"
    rise_str = fmt_time(sun_row[0]) if sun_row else "—"
    set_str  = fmt_time(sun_row[1]) if sun_row else "—"

    def stat(label, value, color):
        return html.Div([
            html.Div(label, className="today-stat-label"),
            html.Div(value, className="today-stat-value", style={"color": color}),
        ], className="today-stat")

    return [
        stat("Today's High", high_str, COLORS["terracotta"]),
        stat("Today's Low",  low_str,  COLORS["slate"]),
        stat("Sunrise",      rise_str, COLORS["terracotta"]),
        stat("Sunset",       set_str,  COLORS["terracotta"]),
    ]

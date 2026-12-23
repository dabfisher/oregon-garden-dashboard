# header.py
# City list, today's date and the phone check

from dash import callback, clientside_callback, Input, Output

from dashboard import helpers


@callback(
    Output("city-dropdown", "options"),
    Input("city-dropdown", "id")
)
def populate_city_dropdown(_):
    con = helpers.get_con()
    cities = con.execute(
        "SELECT DISTINCT city FROM planting_windows ORDER BY city"
    ).fetchall()
    con.close()
    return [{"label": r[0], "value": r[0]} for r in cities]


# ── Phone or not ──────────────────────────────────────────────────────────────
# Charts are drawn on the server, which can't see the screen. The browser reports
# its width once when the page loads. 768 matches the CSS in assets/almanac.css.
clientside_callback(
    "function(_) { return window.innerWidth < 768; }",
    Output("is-phone", "data"),
    Input("city-dropdown", "id"),
)


@callback(
    Output("header-date", "children"),
    Input("city-dropdown", "id"),
)
def update_header_date(_):
    today = helpers.today()
    return f"{today:%A, %B} {today.day}, {today.year}"

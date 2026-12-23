# open_page.py
# Builds the tab for the address that was opened

from dash import callback, clientside_callback, Input, Output, State

from dashboard import helpers
from dashboard.layout import planner_page, week_page

# The server can't see the address or the screen, so the browser reports both once,
# when the page opens. 768 matches the CSS in assets/almanac.css.
clientside_callback(
    """function(_) {
        return [{path: location.pathname}, window.innerWidth < 768];
    }""",
    Output("opened", "data"),
    Output("is-phone", "data"),
    Input("page", "id"),
)


@callback(
    Output("page", "children"),
    Input("opened", "data"),
    State("is-phone", "data"),
    prevent_initial_call=True,
)
def open_page(opened, is_phone):
    if opened["path"].rstrip("/") == "/planner":
        return planner_page()
    con = helpers.get_con()
    cities = [r[0] for r in con.execute("SELECT DISTINCT city FROM planting_windows ORDER BY city").fetchall()]
    plants = con.execute("""
        SELECT
            common_name AS "Plant",
            REPLACE(growing_season, ' Season', '') AS "Season",
            REPLACE(harvest_type, 'Vegetable', 'Veg') AS "Type",
            CASE WHEN direct_sow THEN 'Direct'
                 ELSE CAST(CAST(weeks_indoor_before_transplant AS INTEGER) AS VARCHAR) || ' wk indoors'
            END AS "Sow",
            CONCAT_WS(', ',
                CASE WHEN attracts_bees THEN 'bees' END,
                CASE WHEN attracts_butterflies THEN 'butterflies' END,
                CASE WHEN attracts_hummingbirds THEN 'hummingbirds' END) AS "Pollinators",
            is_vegetable AS "Vegetable"
        FROM plants
        ORDER BY common_name
    """).df().to_dict("records")
    con.close()
    return week_page(cities, plants, is_phone)

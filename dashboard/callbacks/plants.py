# plants.py
# The plant picker, the list of picks and the CSV export

from dash import callback, clientside_callback, ctx, dcc, Input, Output, Patch, State

from dashboard import helpers
from dashboard.almanac import MOST_NAMES, name_list, plants_shown
from dashboard.units import degrees


# ── Plant picker ──────────────────────────────────────────────────────────────
# The grid always holds every plant and hides the ones that don't match. That
# keeps picked plants picked while you filter for the next one.
@callback(
    Output("plant-grid", "filterModel"),
    Input("growing-season-filter", "value"),
    Input("harvest-type-filter", "value"),
    Input("pollinator-filter", "value"),
)
def filter_plant_grid(season, harvest_type, pollinator):
    def rule(kind, value):
        return {"filterType": "text", "type": kind, "filter": value}

    model = {}
    if season:
        model["Season"] = rule("equals", season)
    if harvest_type:
        model["Type"] = rule("equals", harvest_type)
    if pollinator:
        model["Pollinators"] = rule("contains", pollinator)
    return model


@callback(
    Output("plant-grid", "dashGridOptions"),
    Input("plant-search", "value"),
)
def search_plant_grid(text):
    options = Patch()
    options["quickFilterText"] = text or ""
    return options


# ── Store selected plants ─────────────────────────────────────────────────────
# Skips a list that hasn't changed: the grid also reports the picks it opened with
clientside_callback(
    """function(rows, old) {
        const picks = (rows || []).map(row => row.Plant).sort();
        return JSON.stringify(picks) === JSON.stringify(old) ? window.dash_clientside.no_update : picks;
    }""",
    Output("selected-plants-store", "data", allow_duplicate=True),
    Input("plant-grid", "selectedRows"),
    State("selected-plants-store", "data"),
    prevent_initial_call=True,
)


# ── Select all vegetables, and clear ──────────────────────────────────────────
@callback(
    Output("plant-grid", "selectedRows"),
    Input("select-vegetables", "n_clicks"),
    Input("select-edibles", "n_clicks"),
    Input("clear-button", "n_clicks"),
    State("plant-grid", "rowData"),
    State("plant-grid", "selectedRows"),
    prevent_initial_call=True,
)
def select_or_clear(_, __, ___, rows, picked):
    if ctx.triggered_id == "clear-button":
        return []
    return with_vegetables(rows, picked, fruit=ctx.triggered_id == "select-edibles")


def with_vegetables(rows, picked, fruit):
    """Adds every vegetable to the picks, and every fruit if asked. Anything already
    picked stays. The type is "Veg/Fruit" for both; is_vegetable in plants.csv splits them."""
    names = {row["Plant"] for row in picked or []}
    return [row for row in rows or []
            if row["Vegetable"] or (fruit and row["Type"] == "Veg/Fruit") or row["Plant"] in names]


# ── List of picks ─────────────────────────────────────────────────────────────
@callback(Output("picked-plants", "children"), Input("selected-plants-store", "data"))
def list_picked_plants(selected_plants):
    if not selected_plants:
        return "Nothing picked yet, so the page shows 20 common vegetables and herbs."
    return f"Picked: {name_list(sorted(selected_plants), MOST_NAMES)}."


# ── Export CSV ────────────────────────────────────────────────────────────────
@callback(
    Output("export-download", "data"),
    Input("export-button", "n_clicks"),
    State("selected-plants-store", "data"),
    State("city-dropdown", "value"),
    State("unit-store", "data"),
    prevent_initial_call=True,
)
def export_selected_plants(_, selected_plants, selected_city, unit):
    con = helpers.get_con()
    # Before anything is picked, this exports the starter plants the page is showing
    df = con.execute("""
        SELECT p.common_name AS "Plant", p.plant_family AS "Family",
               p.growing_season AS "Season", p.harvest_type AS "Type",
               p.ideal_temp_min_f AS "Ideal Min", p.ideal_temp_max_f AS "Ideal Max",
               p.min_viable_temp_f AS "Min Viable", p.max_viable_temp_f AS "Max Viable",
               '°' || ? AS "Temperature Unit",
               p.days_to_maturity AS "Days to Maturity",
               CASE WHEN p.direct_sow THEN 'Direct Sow'
                    ELSE CAST(p.weeks_indoor_before_transplant AS VARCHAR) || ' weeks indoor'
               END AS "Sow Method",
               ROUND(1 / s.ground_per_sq_ft, 2) AS "Sq Ft",
               CASE WHEN pw.status = 'ok' THEN pw.window_type ELSE pw.status END AS "Window",
               pw.indoor_start AS "Start Indoors",
               pw.outdoor_start AS "Plant Outside From",
               pw.risky_from AS "At Risk of Heat From",
               pw.last_planting_date AS "Last Planting",
               pw.repeat_every_weeks AS "Repeat Every (Weeks)"
        FROM plants p
        JOIN planting_windows pw USING (plant_id)
        JOIN plant_spacing s USING (plant_id)
        WHERE pw.city = ? AND list_contains(?, p.common_name)
        ORDER BY p.common_name, pw.outdoor_start
    """, [unit, selected_city, plants_shown(selected_plants)]).df()
    con.close()
    for column in ["Ideal Min", "Ideal Max", "Min Viable", "Max Viable"]:
        df[column] = df[column].map(lambda t: degrees(t, unit), na_action="ignore")
    return dcc.send_data_frame(df.to_csv, "selected_plants.csv", index=False)

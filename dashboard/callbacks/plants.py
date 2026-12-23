# plants.py
# The plant picker, the list of picks and the CSV export

from dash import callback, ctx, dcc, Input, Output, Patch, State

from dashboard import helpers
from dashboard.almanac import MOST_NAMES, name_list, plants_shown
from dashboard.layout import grid_columns


# ── Plant picker ──────────────────────────────────────────────────────────────
@callback(
    Output("plant-grid", "rowData"),
    Output("growing-season-filter", "options"),
    Output("harvest-type-filter", "options"),
    Input("plant-grid", "id"),
)
def load_plant_grid(_):
    con = helpers.get_con()
    df = con.execute("""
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
    """).df()
    con.close()
    return df.to_dict("records"), sorted(df["Season"].unique()), sorted(df["Type"].unique())


@callback(Output("plant-grid", "columnDefs"), Input("is-phone", "data"))
def size_plant_grid(is_phone):
    return grid_columns(is_phone)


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
@callback(
    Output("selected-plants-store", "data"),
    Input("plant-grid", "selectedRows"),
)
def store_selected_plants(selected_rows):
    return [row["Plant"] for row in selected_rows or []]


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
    prevent_initial_call=True,
)
def export_selected_plants(_, selected_plants, selected_city):
    con = helpers.get_con()
    # Before anything is picked, this exports the starter plants the page is showing
    df = con.execute("""
        SELECT p.common_name AS "Plant", p.plant_family AS "Family",
               p.growing_season AS "Season", p.harvest_type AS "Type",
               p.ideal_temp_min_f AS "Ideal Min", p.ideal_temp_max_f AS "Ideal Max",
               p.min_viable_temp_f AS "Min Viable", p.max_viable_temp_f AS "Max Viable",
               p.days_to_maturity AS "Days to Maturity",
               CASE WHEN p.direct_sow THEN 'Direct Sow'
                    ELSE CAST(p.weeks_indoor_before_transplant AS VARCHAR) || ' weeks indoor'
               END AS "Sow Method",
               p.square_feet_needed AS "Sq Ft",
               CASE WHEN pw.status = 'ok' THEN pw.window_type ELSE pw.status END AS "Window",
               pw.indoor_start AS "Start Indoors",
               pw.outdoor_start AS "Plant Outside From",
               pw.last_planting_date AS "Last Planting",
               pw.repeat_every_weeks AS "Repeat Every (Weeks)"
        FROM plants p
        JOIN planting_windows pw USING (plant_id)
        WHERE pw.city = ? AND list_contains(?, p.common_name)
        ORDER BY p.common_name, pw.outdoor_start
    """, [selected_city, plants_shown(selected_plants)]).df()
    con.close()
    return dcc.send_data_frame(df.to_csv, "selected_plants.csv", index=False)

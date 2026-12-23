# plants.py
# Plant table, selection, cards, planting windows chart and CSV export

from dash import callback, dcc, html, Input, Output, Patch, State
import plotly.express as px
import plotly.graph_objects as go
import pandas as pd

from dashboard import helpers
from dashboard.planting_status import ACTIVE, week_plan
from dashboard.theme import CHART_LAYOUT, COLORS, GANTT_COLORS, mark_date


def pollinator_icons(plant):
    return "".join(filter(None, [
        "🐝" if plant["attracts_bees"] else "",
        "🦋" if plant["attracts_butterflies"] else "",
        "🌺" if plant["attracts_hummingbirds"] else "",
    ]))


# ── Plant picker ──────────────────────────────────────────────────────────────
@callback(
    Output("plant-grid", "rowData"),
    Output("growing-season-filter", "options"),
    Output("harvest-type-filter", "options"),
    Input("plant-grid", "id"),
)
def load_plant_grid(_):
    con = helpers.get_con()
    # Short words, so all five columns fit without sideways scrolling
    df = con.execute("""
        SELECT
            common_name AS "Plant",
            REPLACE(growing_season, ' Season', '') AS "Season",
            REPLACE(harvest_type, 'Vegetable', 'Veg') AS "Type",
            CASE WHEN direct_sow THEN 'Direct'
                 ELSE CAST(CAST(weeks_indoor_before_transplant AS INTEGER) AS VARCHAR) || ' wk'
            END AS "Sow",
            CASE WHEN attracts_bees        THEN '🐝' ELSE '' END ||
            CASE WHEN attracts_butterflies THEN '🦋' ELSE '' END ||
            CASE WHEN attracts_hummingbirds THEN '🌺' ELSE '' END AS "Pollinators"
        FROM plants
        ORDER BY common_name
    """).df()
    con.close()
    return df.to_dict("records"), sorted(df["Season"].unique()), sorted(df["Type"].unique())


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


# ── Clear selection ───────────────────────────────────────────────────────────
@callback(
    Output("plant-grid", "selectedRows"),
    Input("clear-button", "n_clicks"),
    prevent_initial_call=True,
)
def clear_selection(_):
    return []


# ── Plant cards ───────────────────────────────────────────────────────────────
@callback(
    Output("plant-cards", "children"),
    Input("city-dropdown", "value"),
    Input("selected-plants-store", "data"),
)
def update_plant_cards(selected_city, selected_plants):
    if not selected_city:
        return []
    if not selected_plants:
        return [html.P(
            "Select plants below to see what to do with them this week.",
            style={
                "color": COLORS["muted"], "fontStyle": "italic",
                "fontSize": "0.72rem", "gridColumn": "1/-1",
            },
        )]

    con = helpers.get_con()
    plan = week_plan(con, selected_city, selected_plants, helpers.today())
    con.close()

    cards = []
    for entry in plan:
        plant = entry["plant"]
        (status, reason), *others = entry["actions"]
        sow = "Direct Sow" if plant["direct_sow"] else f"{plant['weeks_indoor_before_transplant']:g} wks indoor"
        cards.append(html.Div([
            html.Span(plant["common_name"], className="plant-card-name"),
            html.Span(f"{plant['plant_family']} · {sow}", className="plant-card-family"),
            html.Span(status, className="plant-card-status " + ("go" if status in ACTIVE else "wait")),
            html.Span(reason, className="plant-card-reason"),
            *[html.Span(f"Also: {s[0].lower()}{s[1:]}. {r}", className="plant-card-reason") for s, r in others],
            html.Span(f"❄ {entry['warning']}", className="plant-card-warning") if entry["warning"] else None,
            html.Span(pollinator_icons(plant), className="plant-card-icons"),
        ], className="plant-card"))

    return cards


# ── Gantt ─────────────────────────────────────────────────────────────────────
@callback(
    Output("gantt-chart", "figure"),
    Input("city-dropdown", "value"),
    Input("selected-plants-store", "data"),
    Input("is-phone", "data"),
)
def update_gantt(selected_city, selected_plants, is_phone):
    if not selected_city:
        return {}
    if not selected_plants:
        year = helpers.today().year
        # Dummy invisible scatter to force datetime x-axis type
        fig = go.Figure(go.Scatter(
            x=[f"{year}-01-01", f"{year}-12-31"],
            y=[0, 0],
            mode="markers",
            marker=dict(opacity=0),
            showlegend=False,
            hoverinfo="skip",
        ))
        fig.update_layout(**CHART_LAYOUT)
        fig.update_layout(
            height=120,
            xaxis=dict(
                range=[f"{year}-01-01", f"{year}-12-31"],
                tickformat="%b",
                dtick="M2" if is_phone else "M1",
                ticklabelmode="period",
                showgrid=True,
                gridcolor="#f0e8d8",
                zeroline=False,
            ),
            yaxis=dict(visible=False, range=[-1, 1]),
            annotations=[dict(
                text="Pick plants to see their planting windows",
                xref="paper", yref="paper", x=0.5, y=0.35,
                showarrow=False,
                font=dict(size=12, color=COLORS["muted"], family="Lato"),
            )],
        )
        mark_date(fig, helpers.today(), "Today", COLORS["terracotta_text"], 1, "top")
        return fig

    con = helpers.get_con()
    ph = ",".join(["?"] * len(selected_plants))
    df = con.execute(f"""
        SELECT p.common_name, p.growing_season,
               pw.window_type, pw.indoor_start, pw.outdoor_start, pw.last_planting_date,
               pw.repeat_every_weeks, pw.status,
               p.attracts_bees, p.attracts_butterflies, p.attracts_hummingbirds
        FROM plants p
        JOIN planting_windows pw USING (plant_id)
        WHERE pw.city = ? AND p.common_name IN ({ph})
        ORDER BY p.growing_season, p.common_name, pw.outdoor_start
    """, [selected_city] + selected_plants).df()
    con.close()

    if df.empty:
        return {}

    for col in ["indoor_start", "outdoor_start", "last_planting_date"]:
        df[col] = pd.to_datetime(df[col])

    rows = []
    pollinator_labels = {}  # common_name -> emoji string
    no_window = {}          # common_name -> why it has no dates here
    previous_end = {}       # common_name -> end of its earlier window
    for _, row in df.iterrows():
        name = row["common_name"]
        icons = pollinator_icons(row)
        if icons:
            pollinator_labels[name] = icons

        if row["status"] != "ok":
            no_window[name] = row["status"].capitalize()
            continue

        when = f"{row['outdoor_start']:%b} {row['outdoor_start'].day} to {row['last_planting_date']:%b} {row['last_planting_date'].day}"
        if pd.notna(row["repeat_every_weeks"]):
            when += f", sow again every {int(row['repeat_every_weeks'])} weeks"
        if pd.notna(row["indoor_start"]):
            when += f" (start indoors {row['indoor_start']:%b} {row['indoor_start'].day})"
            # Fall seedlings start while the spring bar is still running, so
            # draw only the part that doesn't cover it. The hover has the date.
            indoor_from = max(row["indoor_start"], previous_end.get(name, row["indoor_start"]))
            if indoor_from < row["outdoor_start"]:
                rows.append({
                    "Task": name, "Season": row["growing_season"],
                    "Start": indoor_from, "Finish": row["outdoor_start"],
                    "Segment": "start indoors", "Window": row["window_type"], "Plant outside": when,
                })
        rows.append({
            "Task": name, "Season": row["growing_season"],
            "Start": row["outdoor_start"], "Finish": row["last_planting_date"],
            "Segment": "plant outside", "Window": row["window_type"], "Plant outside": when,
        })
        previous_end[name] = row["last_planting_date"]

    names = list(dict.fromkeys(df["common_name"]))
    tdf = pd.DataFrame(rows, columns=["Task", "Season", "Start", "Finish", "Segment",
                                      "Window", "Plant outside"])
    fig = px.timeline(
        tdf, x_start="Start", x_end="Finish", y="Task",
        color="Season", color_discrete_map=GANTT_COLORS,
        pattern_shape="Segment",
        pattern_shape_map={"start indoors": "/", "plant outside": ""},
        hover_data={"Start": False, "Finish": False, "Window": True, "Plant outside": True},
        labels={"Task": ""},
    )
    # Plotly names these "Cool Season, start indoors", under the title "Season, Segment"
    fig.for_each_trace(lambda t: t.update(name=t.name.replace(",", ":")))
    # List every selected plant, including any with no bar to draw
    fig.update_yaxes(
        type="category", categoryorder="array", categoryarray=names,
        tickvals=names,
        ticktext=[name if is_phone else f"{pollinator_labels.get(name, '')} {name}" for name in names],
        # The extra strip at the top holds the "Today" label
        range=[len(names) - 0.5, -1],
    )
    for name, reason in no_window.items():
        fig.add_annotation(
            x=0.5, xref="paper", y=name, yref="y",
            text=f"{selected_city}: {reason}",
            showarrow=False, font=dict(size=11, color=COLORS["muted"]),
        )

    # Static full-year x-axis — always Jan 1 to Dec 31 of current year
    year = helpers.today().year
    fig.update_xaxes(
        range=[f"{year}-01-01", f"{year}-12-31"],
        tickformat="%b",
        dtick="M2" if is_phone else "M1",
        ticklabelmode="period",
        showgrid=True,
        gridcolor="#f0e8d8",
        zeroline=False,
    )

    mark_date(fig, helpers.today(), "Today", COLORS["terracotta_text"], 1, "top")

    fig.update_layout(**CHART_LAYOUT)
    fig.update_layout(
        height=110 + len(names) * (34 if is_phone else 40) + (60 if is_phone else 0),
        margin=dict(l=10, r=10, t=20, b=20),
        legend_title_text="",
    )
    return fig


# ── Export CSV ────────────────────────────────────────────────────────────────
@callback(
    Output("export-download", "data"),
    Input("export-button", "n_clicks"),
    State("selected-plants-store", "data"),
    State("city-dropdown", "value"),
    prevent_initial_call=True,
)
def export_selected_plants(_, selected_plants, selected_city):
    if not selected_plants:
        return None
    con = helpers.get_con()
    ph = ",".join(["?"] * len(selected_plants))
    df = con.execute(f"""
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
        WHERE pw.city = ? AND p.common_name IN ({ph})
        ORDER BY p.common_name, pw.outdoor_start
    """, [selected_city] + selected_plants).df()
    con.close()
    return dcc.send_data_frame(df.to_csv, "selected_plants.csv", index=False)

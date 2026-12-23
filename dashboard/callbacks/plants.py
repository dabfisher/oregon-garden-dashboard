# plants.py
# Plant table, selection, cards, planting windows chart and CSV export

from dash import callback, dcc, html, Input, Output, State
import plotly.express as px
import plotly.graph_objects as go
import pandas as pd

from dashboard import helpers
from dashboard.planting_status import ACTIVE, week_plan
from dashboard.theme import CHART_LAYOUT, COLORS, GANTT_COLORS


def pollinator_icons(plant):
    return "".join(filter(None, [
        "🐝" if plant["attracts_bees"] else "",
        "🦋" if plant["attracts_butterflies"] else "",
        "🌺" if plant["attracts_hummingbirds"] else "",
    ]))


# ── Plant table ───────────────────────────────────────────────────────────────
@callback(
    Output("plant-table", "data"),
    Output("plant-table", "columns"),
    Output("growing-season-filter", "options"),
    Output("harvest-type-filter", "options"),
    Input("city-dropdown", "value"),
    Input("growing-season-filter", "value"),
    Input("harvest-type-filter", "value"),
    Input("pollinator-filter", "value"),
)
def update_plant_table(selected_city, growing_season, harvest_type, pollinator):
    if not selected_city:
        return [], [], [], []
    con = helpers.get_con()
    season_opts = [{"label": r[0], "value": r[0]} for r in
        con.execute("SELECT DISTINCT growing_season FROM plants ORDER BY growing_season").fetchall()]
    type_opts = [{"label": r[0], "value": r[0]} for r in
        con.execute("SELECT DISTINCT harvest_type FROM plants ORDER BY harvest_type").fetchall()]
    query = """
        SELECT
            common_name AS "Plant",
            plant_family AS "Family",
            growing_season AS "Season",
            harvest_type AS "Type",
            CASE WHEN direct_sow THEN 'Direct'
                 ELSE CAST(weeks_indoor_before_transplant AS VARCHAR) || 'wk'
            END AS "Sow",
            CASE WHEN attracts_bees        THEN '🐝' ELSE '' END ||
            CASE WHEN attracts_butterflies THEN '🦋' ELSE '' END ||
            CASE WHEN attracts_hummingbirds THEN '🌺' ELSE '' END AS "Pollinators"
        FROM plants WHERE 1=1
    """
    params = []
    if growing_season:
        query += " AND growing_season = ?"; params.append(growing_season)
    if harvest_type:
        query += " AND harvest_type = ?"; params.append(harvest_type)
    if pollinator == "bees":
        query += " AND attracts_bees = true"
    elif pollinator == "butterflies":
        query += " AND attracts_butterflies = true"
    elif pollinator == "hummingbirds":
        query += " AND attracts_hummingbirds = true"
    query += " ORDER BY common_name"
    df = con.execute(query, params).df()
    con.close()
    return df.to_dict("records"), [{"name": c, "id": c} for c in df.columns], season_opts, type_opts


# ── Store selected plants ─────────────────────────────────────────────────────
@callback(
    Output("selected-plants-store", "data"),
    Input("plant-table", "selected_rows"),
    State("plant-table", "data"),
)
def store_selected_plants(selected_rows, table_data):
    if not selected_rows or not table_data:
        return []
    return [table_data[i]["Plant"] for i in selected_rows]


# ── Clear selection ───────────────────────────────────────────────────────────
@callback(
    Output("plant-table", "selected_rows"),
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
)
def update_gantt(selected_city, selected_plants):
    if not selected_city:
        return {}
    if not selected_plants:
        year = helpers.today().year
        today_str = helpers.today().strftime("%Y-%m-%d")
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
                dtick="M1",
                ticklabelmode="period",
                showgrid=True,
                gridcolor="#f0e8d8",
                zeroline=False,
            ),
            yaxis=dict(visible=False, range=[-1, 1]),
            annotations=[dict(
                text="Select plants from the sidebar to see planting windows",
                xref="paper", yref="paper", x=0.5, y=0.5,
                showarrow=False,
                font=dict(size=12, color=COLORS["muted"], family="Lato"),
            )],
        )
        fig.add_shape(
            type="line", xref="x", yref="paper",
            x0=today_str, x1=today_str, y0=0, y1=1,
            line=dict(color=COLORS["terracotta"], width=1.5, dash="dash"),
            opacity=0.8,
        )
        fig.add_annotation(
            x=today_str, xref="x", yref="paper", y=1.02,
            text="Today", showarrow=False,
            font=dict(size=9, color=COLORS["terracotta"]),
            xanchor="center",
        )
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
            pollinator_labels[name] = {"icons": icons}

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
                    "Segment": "Indoor start", "Window": row["window_type"], "Plant outside": when,
                })
        rows.append({
            "Task": name, "Season": row["growing_season"],
            "Start": row["outdoor_start"], "Finish": row["last_planting_date"],
            "Segment": "Outdoor", "Window": row["window_type"], "Plant outside": when,
        })
        previous_end[name] = row["last_planting_date"]

    names = list(dict.fromkeys(df["common_name"]))
    tdf = pd.DataFrame(rows, columns=["Task", "Season", "Start", "Finish", "Segment",
                                      "Window", "Plant outside"])
    fig = px.timeline(
        tdf, x_start="Start", x_end="Finish", y="Task",
        color="Season", color_discrete_map=GANTT_COLORS,
        pattern_shape="Segment",
        pattern_shape_map={"Indoor start": "/", "Outdoor": ""},
        hover_data={"Start": False, "Finish": False, "Window": True, "Plant outside": True},
        labels={"Task": ""},
    )
    # List every selected plant, including any with no bar to draw
    fig.update_yaxes(
        type="category", categoryorder="array", categoryarray=names,
        range=[len(names) - 0.5, -0.5],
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
        dtick="M1",
        ticklabelmode="period",
        showgrid=True,
        gridcolor="#f0e8d8",
        zeroline=False,
    )

    # Pollinator icons — fixed just right of y-axis labels, one per plant row
    for plant_name, info in pollinator_labels.items():
        fig.add_annotation(
            x=0, xref="paper",
            y=plant_name, yref="y",
            text=info["icons"],
            showarrow=False,
            font=dict(size=11),
            xanchor="right",
            yanchor="middle",
            xshift=-90,
        )

    # Today marker
    today_str = helpers.today().strftime("%Y-%m-%d")
    fig.add_shape(
        type="line", xref="x", yref="paper",
        x0=today_str, x1=today_str, y0=0, y1=1,
        line=dict(color=COLORS["terracotta"], width=1.5, dash="dash"),
        opacity=0.8,
    )
    fig.add_annotation(
        x=today_str, xref="x", yref="paper", y=1.02,
        text="Today", showarrow=False,
        font=dict(size=9, color=COLORS["terracotta"]),
        xanchor="center",
    )

    fig.update_layout(**CHART_LAYOUT)
    fig.update_layout(
        height=max(160, len(selected_plants) * 46),
        margin=dict(l=120, r=10, t=30, b=20),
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

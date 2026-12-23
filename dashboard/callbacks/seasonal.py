# seasonal.py
# Daylight chart, temperature chart and the freeze card

from dash import callback, html, Input, Output
import plotly.graph_objects as go
import pandas as pd

from dashboard import helpers
from dashboard.helpers import get_con, time_to_decimal
from dashboard.planting_status import day
from dashboard.theme import CHART_LAYOUT, COLORS, mark_date


def month_axis(fig, year, is_phone):
    fig.update_xaxes(
        range=[f"{year}-01-01", f"{year}-12-31"], tickformat="%b", ticklabelmode="period",
        dtick="M2" if is_phone else "M1", showgrid=False, zeroline=False,
    )


# ── Daylight and temperature through the year ─────────────────────────────────
# Two charts, not one: hours and degrees need different axes, and sharing one
# plot made it look as if the lines crossing meant something.
@callback(
    Output("daylight-chart", "figure"),
    Output("temperature-chart", "figure"),
    Input("city-dropdown", "value"),
    Input("is-phone", "data"),
)
def update_seasonal_charts(selected_city, is_phone):
    if not selected_city:
        return {}, {}

    con = get_con()
    df = con.execute("""
        SELECT date, sunrise, sunset, morning_twilight, evening_twilight,
               avg_shallow_soil_temp, avg_min_temp, avg_max_temp
        FROM daily_data
        WHERE city = ?
        ORDER BY date
    """, [selected_city]).df()
    freeze = con.execute("""
        SELECT avg_last_freeze_10yr FROM frost_dates WHERE city = ?
    """, [selected_city]).fetchone()[0]
    con.close()

    if df.empty:
        return {}, {}

    df["date"] = pd.to_datetime(df["date"])
    for col in ["sunrise", "sunset", "morning_twilight", "evening_twilight"]:
        df[col] = df[col].apply(time_to_decimal)
        # Shown on hover, because 7.83 isn't a time anyone reads
        df[col + "_text"] = [f"{int(h) % 12 or 12}:{int(h % 1 * 60):02d} {'AM' if h < 12 else 'PM'}" for h in df[col]]
    year = df["date"].dt.year.iloc[0]
    band_x = pd.concat([df["date"], df["date"][::-1]])

    daylight = go.Figure()
    daylight.add_trace(go.Scatter(
        x=band_x, y=pd.concat([df["sunrise"], df["sunset"][::-1]]),
        fill="toself", fillcolor="rgba(201,168,76,0.12)", line=dict(width=0),
        showlegend=False, hoverinfo="skip",
    ))
    lines = [("morning_twilight", "Twilight", COLORS["gold"], "dash"), ("sunrise", "Sunrise", COLORS["terracotta"], "solid"),
             ("sunset", "Sunset", COLORS["bark"], "solid"), ("evening_twilight", "Twilight", COLORS["gold"], "dash")]
    for col, name, color, dash in lines:
        daylight.add_trace(go.Scatter(
            x=df["date"], y=df[col], customdata=df[col + "_text"], mode="lines", name=name,
            legendgroup=name, showlegend=col != "evening_twilight",
            line=dict(color=color, width=2 if dash == "solid" else 1.5, dash=dash),
            hovertemplate="%{x|%b %d}: %{customdata}",
        ))
    daylight.update_layout(**CHART_LAYOUT)
    daylight.update_layout(
        height=300, margin=dict(l=10, r=10, t=20, b=20),
        # Morning at the top. The empty strip above dawn holds the "Today" label.
        yaxis=dict(range=[24, 2], tickvals=[4, 8, 12, 16, 20],
                   ticktext=["4am", "8am", "12pm", "4pm", "8pm"], gridcolor="#f0e8d8", zeroline=False),
    )

    temperature = go.Figure()
    temperature.add_trace(go.Scatter(
        x=band_x, y=pd.concat([df["avg_max_temp"], df["avg_min_temp"][::-1]]),
        fill="toself", fillcolor="rgba(196,98,45,0.08)", line=dict(width=0),
        showlegend=False, hoverinfo="skip",
    ))
    for col, name, color, width in [("avg_max_temp", "Average high", COLORS["terracotta"], 1.5),
                                    ("avg_shallow_soil_temp", "Soil, top 3 inches", COLORS["moss"], 2.5),
                                    ("avg_min_temp", "Average low", COLORS["slate"], 1.5)]:
        temperature.add_trace(go.Scatter(
            x=df["date"], y=df[col], mode="lines", name=name, line=dict(color=color, width=width),
            hovertemplate="%{x|%b %d}: %{y:.0f}°F",
        ))
    temperature.update_layout(**CHART_LAYOUT)
    temperature.update_layout(
        height=300, margin=dict(l=10, r=10, t=20, b=20),
        # Room below the coldest day and above the hottest for the date labels
        yaxis=dict(range=[df["avg_min_temp"].min() - 14, df["avg_max_temp"].max() + 12],
                   ticksuffix="°", gridcolor="#f0e8d8", zeroline=False),
    )

    for fig, freeze_y, anchor in [(daylight, 0.5, "middle"), (temperature, 0, "bottom")]:
        month_axis(fig, year, is_phone)
        mark_date(fig, helpers.today(), "Today", COLORS["forest"], 1, "top")
        # At a different height from "Today", so they can't collide
        mark_date(fig, freeze, f"Average last freeze: {day(freeze)}", COLORS["muted"], freeze_y, anchor)
    return daylight, temperature


# ── Freeze card ───────────────────────────────────────────────────────────────
@callback(
    Output("freeze-card", "children"),
    Input("city-dropdown", "value")
)
def update_freeze_card(selected_city):
    if not selected_city:
        return []
    con = get_con()
    average, safe, fall = con.execute("""
        SELECT avg_last_freeze_10yr, late_spring_frost, avg_first_freeze_10yr
        FROM frost_dates WHERE city = ?
    """, [selected_city]).fetchone()
    con.close()

    def row(label, date, note):
        return html.Div([
            html.Div(label, className="freeze-label"),
            html.Div(f"{date:%B} {date.day}", className="freeze-date"),
            html.Div(note, className="freeze-note"),
        ], className="freeze-row")

    return [
        row("Average last spring freeze", average, "Last 10 years"),
        row("Safer date for tender plants", safe, "The last freeze has passed by then in 9 in 10 years (last 30 years)"),
        row("Average first fall freeze", fall, "Last 10 years"),
    ]

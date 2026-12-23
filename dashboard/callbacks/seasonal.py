# seasonal.py
# Seasonal conditions chart and the average last freeze card

from datetime import timedelta

from dash import callback, Input, Output
import plotly.graph_objects as go
import pandas as pd

from dashboard import helpers
from dashboard.helpers import get_con, time_to_decimal
from dashboard.theme import CHART_LAYOUT, COLORS


# ── Seasonal conditions ───────────────────────────────────────────────────────
@callback(
    Output("seasonal-chart", "figure"),
    Input("city-dropdown", "value")
)
def update_seasonal_chart(selected_city):
    if not selected_city:
        return {}

    con = get_con()

    sun = con.execute("""
        SELECT date, sunrise, sunset, morning_twilight, evening_twilight
        FROM daily_data
        WHERE city = ?
        ORDER BY date
    """, [selected_city]).df()

    soil = con.execute("""
        SELECT date, avg_shallow_soil_temp, avg_min_temp, avg_max_temp
        FROM daily_data
        WHERE city = ?
        ORDER BY date
    """, [selected_city]).df()

    freeze = con.execute("""
        SELECT avg_last_freeze_all_time FROM avg_freeze_dates WHERE city = ?
    """, [selected_city]).fetchone()

    con.close()

    if sun.empty:
        return {}

    sun["date"] = pd.to_datetime(sun["date"])
    for col in ["sunrise", "sunset", "morning_twilight", "evening_twilight"]:
        if col in sun.columns:
            sun[col] = sun[col].apply(time_to_decimal)

    fig = go.Figure()

    # Shaded daylight band between morning and evening twilight
    if "morning_twilight" in sun.columns and "evening_twilight" in sun.columns:
        mt = sun["morning_twilight"].dropna()
        et = sun["evening_twilight"].dropna()
        if not mt.empty and not et.empty:
            fig.add_trace(go.Scatter(
                x=pd.concat([sun["date"], sun["date"][::-1]]),
                y=pd.concat([sun["morning_twilight"], sun["evening_twilight"][::-1]]),
                fill="toself",
                fillcolor="rgba(201,168,76,0.08)",
                line=dict(width=0),
                showlegend=False,
                hoverinfo="skip",
            ))

    # Morning twilight
    if "morning_twilight" in sun.columns:
        fig.add_trace(go.Scatter(
            x=sun["date"], y=sun["morning_twilight"],
            mode="lines", name="Morning Twilight",
            line=dict(color=COLORS["gold"], width=1.2, dash="dash"),
            opacity=0.85,
        ))

    # Sunrise
    if "sunrise" in sun.columns:
        fig.add_trace(go.Scatter(
            x=sun["date"], y=sun["sunrise"],
            mode="lines", name="Sunrise",
            line=dict(color="#e07b39", width=2),
            opacity=0.9,
        ))

    # Sunset
    if "sunset" in sun.columns:
        fig.add_trace(go.Scatter(
            x=sun["date"], y=sun["sunset"],
            mode="lines", name="Sunset",
            line=dict(color="#e07b39", width=2),
            opacity=0.9,
        ))

    # Evening twilight
    if "evening_twilight" in sun.columns:
        fig.add_trace(go.Scatter(
            x=sun["date"], y=sun["evening_twilight"],
            mode="lines", name="Evening Twilight",
            line=dict(color=COLORS["gold"], width=1.2, dash="dash"),
            opacity=0.85,
        ))

    # Avg temp band + soil temp — secondary Y axis (0–100°F)
    if not soil.empty:
        soil["date"] = pd.to_datetime(soil["date"])
        # Shaded avg temp band (high/low)
        fig.add_trace(go.Scatter(
            x=pd.concat([soil["date"], soil["date"][::-1]]),
            y=pd.concat([soil["avg_max_temp"], soil["avg_min_temp"][::-1]]),
            fill="toself",
            fillcolor="rgba(196,98,45,0.08)",
            line=dict(width=0),
            name="Avg Temp Range",
            showlegend=True,
            hoverinfo="skip",
            yaxis="y2",
        ))
        # Avg high
        fig.add_trace(go.Scatter(
            x=soil["date"], y=soil["avg_max_temp"],
            mode="lines", name="Avg High °F",
            line=dict(color=COLORS["terracotta"], width=1.5, dash="dot"),
            opacity=0.7,
            yaxis="y2",
        ))
        # Avg low
        fig.add_trace(go.Scatter(
            x=soil["date"], y=soil["avg_min_temp"],
            mode="lines", name="Avg Low °F",
            line=dict(color=COLORS["slate"], width=1.5, dash="dot"),
            opacity=0.7,
            yaxis="y2",
        ))
        # Shallow soil temp
        fig.add_trace(go.Scatter(
            x=soil["date"], y=soil["avg_shallow_soil_temp"],
            mode="lines", name="Shallow Soil °F",
            line=dict(color=COLORS["moss"], width=2),
            opacity=0.9,
            yaxis="y2",
        ))

    # Today line — use add_shape to avoid plotly annotation mean bug
    today_str = helpers.today().strftime("%Y-%m-%d")
    fig.add_shape(
        type="line", xref="x", yref="paper",
        x0=today_str, x1=today_str, y0=0, y1=1,
        line=dict(color=COLORS["forest"], width=1.5, dash="dot"),
        opacity=0.7,
    )
    fig.add_annotation(
        x=today_str, xref="x", yref="paper", y=1.02,
        text="Today", showarrow=False,
        font=dict(size=9, color=COLORS["forest"]),
        xanchor="left",
    )

    # Last freeze — quieter, muted
    if freeze:
        freeze_date = pd.Timestamp(freeze[0])
        fig.add_shape(
            type="rect", xref="x", yref="paper",
            x0=(freeze_date - timedelta(days=5)).strftime("%Y-%m-%d"),
            x1=(freeze_date + timedelta(days=5)).strftime("%Y-%m-%d"),
            y0=0, y1=1,
            fillcolor=COLORS["muted"], opacity=0.06,
            line_width=0,
        )
        fig.add_shape(
            type="line", xref="x", yref="paper",
            x0=freeze_date.strftime("%Y-%m-%d"),
            x1=freeze_date.strftime("%Y-%m-%d"),
            y0=0, y1=1,
            line=dict(color=COLORS["muted"], width=1, dash="dot"),
            opacity=0.5,
        )
        fig.add_annotation(
            x=freeze_date.strftime("%Y-%m-%d"), xref="x", yref="paper", y=1.02,
            text=f"Avg Last Freeze · {freeze_date.strftime('%b %d')}",
            showarrow=False,
            font=dict(size=9, color=COLORS["muted"]),
            xanchor="right",
        )

    # Left Y axis: time of day (0–24h), midnight at top
    tick_vals = [0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24]
    tick_text = ["12am", "2am", "4am", "6am", "8am", "10am",
                 "12pm", "2pm", "4pm", "6pm", "8pm", "10pm", "12am"]

    fig.update_layout(**CHART_LAYOUT)
    fig.update_layout(
        height=420,
        margin=dict(l=10, r=60, t=20, b=20),
        xaxis=dict(showgrid=False, zeroline=False),
        yaxis=dict(
            tickvals=tick_vals,
            ticktext=tick_text,
            gridcolor="#f0e8d8",
            zeroline=False,
            title="Time of Day",
            range=[24, 0],
        ),
        yaxis2=dict(
            title="°F",
            overlaying="y",
            side="right",
            showgrid=False,
            range=[0, 100],
            tickvals=[0, 20, 40, 60, 80, 100],
            color=COLORS["muted"],
        ),
        legend=dict(orientation="h", y=1.08, x=0, font=dict(size=10)),
    )

    return fig


# ── Freeze date sidebar ───────────────────────────────────────────────────────
@callback(
    Output("freeze-date-display", "children"),
    Output("freeze-date-sub", "children"),
    Input("city-dropdown", "value")
)
def update_freeze_date(selected_city):
    if not selected_city:
        return "—", ""
    con = get_con()
    row = con.execute("""
        SELECT avg_last_freeze_all_time FROM avg_freeze_dates WHERE city = ?
    """, [selected_city]).fetchone()
    con.close()
    if not row:
        return "—", ""
    return pd.Timestamp(row[0]).strftime("%B %d"), f"{selected_city} · All-time historical avg"

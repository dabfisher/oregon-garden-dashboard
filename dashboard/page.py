# page.py
# The HTML page Dash renders into, with all of the CSS

from dashboard.theme import COLORS

# ── CSS ──────────────────────────────────────────────────────────────────────
INDEX_STRING = f"""
<!DOCTYPE html>
<html>
<head>
    {{%metas%}}
    <title>Oregon Garden Dashboard</title>
    {{%favicon%}}
    {{%css%}}
    <link href="https://fonts.googleapis.com/css2?family=Playfair+Display:ital,wght@0,600;1,400&family=DM+Mono:wght@400;500&family=Lato:wght@300;400;700&display=swap" rel="stylesheet">
    <style>
        * {{ box-sizing: border-box; margin: 0; padding: 0; }}

        body {{
            background: {COLORS["bg"]};
            font-family: 'Lato', sans-serif;
            color: {COLORS["text"]};
        }}

        /* ── Magazine header ── */
        .mag-header {{
            display: flex;
            align-items: stretch;
            background: {COLORS["forest"]};
        }}
        .mag-flag {{
            background: {COLORS["terracotta"]};
            padding: 18px 28px;
            flex-shrink: 0;
        }}
        .mag-flag-title {{
            font-family: 'Playfair Display', serif;
            font-size: 1.5rem;
            color: {COLORS["bg"]};
            line-height: 1.1;
        }}
        .mag-flag-sub {{
            font-size: 0.6rem;
            letter-spacing: 0.16em;
            text-transform: uppercase;
            color: rgba(245,240,232,0.55);
            margin-top: 4px;
        }}
        .mag-city-block {{
            display: flex;
            align-items: center;
            padding: 0 28px;
            border-left: 1px solid rgba(255,255,255,0.1);
            gap: 14px;
            margin-left: auto;
        }}
        .mag-city-label {{
            font-size: 0.62rem;
            letter-spacing: 0.12em;
            text-transform: uppercase;
            color: rgba(245,240,232,0.5);
        }}
        .mag-date-block {{
            display: flex;
            flex-direction: column;
            justify-content: center;
            padding: 0 28px;
            border-left: 1px solid rgba(255,255,255,0.1);
        }}
        .mag-date-dow {{
            font-size: 0.6rem;
            letter-spacing: 0.14em;
            text-transform: uppercase;
            color: rgba(245,240,232,0.5);
        }}
        .mag-date-full {{
            font-family: 'Playfair Display', serif;
            font-size: 1.05rem;
            color: rgba(245,240,232,0.9);
            line-height: 1.2;
        }}

        /* ── Body layout ── */
        .mag-body {{
            display: flex;
            min-height: 100vh;
            max-width: 1400px;
            margin: 0 auto;
        }}
        .mag-main {{
            flex: 1;
            padding: 24px 24px 24px 28px;
            border-right: 1px solid {COLORS["border"]};
            min-width: 0;
        }}
        .mag-sidebar {{
            width: 420px;
            flex-shrink: 0;
            padding: 24px 20px;
            background: {COLORS["panel"]};
        }}

        /* ── Section headers ── */
        .sec-hed {{
            font-family: 'Playfair Display', serif;
            font-size: 0.95rem;
            color: {COLORS["text"]};
            border-bottom: 2px solid {COLORS["text"]};
            padding-bottom: 6px;
            margin-bottom: 14px;
            display: flex;
            justify-content: space-between;
            align-items: baseline;
        }}
        .sec-hed span {{
            font-family: 'Lato', sans-serif;
            font-size: 0.62rem;
            letter-spacing: 0.12em;
            text-transform: uppercase;
            color: {COLORS["muted"]};
            font-style: normal;
        }}
        .sec-divider {{
            border: none;
            border-top: 1px solid {COLORS["border"]};
            margin: 20px 0;
        }}

        /* ── This week ── */
        .week-panel {{
            background: white;
            border: 1px solid {COLORS["border"]};
            border-top: 4px solid {COLORS["forest"]};
            border-radius: 2px;
            padding: 18px 20px;
            margin-bottom: 20px;
        }}
        .week-hed {{
            display: flex;
            flex-wrap: wrap;
            justify-content: space-between;
            align-items: baseline;
            gap: 4px 16px;
            margin-bottom: 14px;
        }}
        .week-hed h2 {{
            font-family: 'Playfair Display', serif;
            font-size: 1.5rem;
        }}
        .week-hed span {{ font-size: 0.8rem; color: {COLORS["muted"]}; }}
        .week-lists {{
            display: grid;
            grid-template-columns: repeat(4, minmax(0, 1fr));
            gap: 16px 20px;
        }}
        .week-list h3 {{
            font-size: 0.85rem;
            color: {COLORS["forest"]};
            border-bottom: 1px solid {COLORS["border"]};
            padding-bottom: 4px;
            margin-bottom: 6px;
        }}
        .week-list ul {{ list-style: none; }}
        .week-list li {{ font-size: 0.8rem; line-height: 1.35; margin-bottom: 5px; }}
        .week-none {{ font-size: 0.8rem; color: {COLORS["muted"]}; }}
        .week-warning {{ color: {COLORS["terracotta"]}; font-weight: 700; }}
        .week-next {{ font-size: 0.9rem; margin-top: 12px; }}
        .week-water {{
            font-size: 0.9rem;
            margin-top: 14px;
            padding-top: 10px;
            border-top: 1px solid {COLORS["border"]};
        }}

        /* ── Today stats bar ── */
        .today-bar {{
            display: flex;
            border: 1px solid {COLORS["border"]};
            border-radius: 3px;
            overflow: hidden;
            background: white;
            margin-bottom: 20px;
        }}
        .today-stat {{
            flex: 1;
            padding: 12px 16px;
            border-right: 1px solid {COLORS["border"]};
            text-align: center;
        }}
        .today-stat:last-child {{ border-right: none; }}
        .today-stat-label {{
            font-size: 0.58rem;
            letter-spacing: 0.14em;
            text-transform: uppercase;
            color: {COLORS["muted"]};
            margin-bottom: 4px;
        }}
        .today-stat-value {{
            font-family: 'DM Mono', monospace;
            font-size: 1.6rem;
            line-height: 1;
            font-weight: 500;
        }}

        /* ── Chart panels ── */
        .chart-panel {{
            background: white;
            border: 1px solid {COLORS["border"]};
            margin-bottom: 20px;
            border-radius: 2px;
            padding: 16px 16px 8px;
        }}

        .chart-note {{
            font-size: 0.8rem;
            color: {COLORS["muted"]};
            padding: 4px 0 8px;
        }}

        /* ── Sidebar blocks ── */
        .sb-freeze {{
            background: white;
            border: 1px solid {COLORS["border"]};
            border-left: 3px solid {COLORS["terracotta"]};
            padding: 14px;
            margin-bottom: 18px;
            border-radius: 0 2px 2px 0;
        }}
        .sb-freeze-label {{
            font-size: 0.62rem;
            letter-spacing: 0.14em;
            text-transform: uppercase;
            color: {COLORS["terracotta"]};
            font-weight: 700;
            margin-bottom: 6px;
        }}
        .sb-freeze-date {{
            font-family: 'Playfair Display', serif;
            font-size: 1.45rem;
            color: {COLORS["text"]};
        }}
        .sb-freeze-sub {{
            font-size: 0.63rem;
            color: {COLORS["muted"]};
            margin-top: 2px;
        }}
        .sb-sec-hed {{
            font-family: 'Playfair Display', serif;
            font-size: 0.88rem;
            color: {COLORS["text"]};
            border-bottom: 1px solid {COLORS["border"]};
            padding-bottom: 6px;
            margin-bottom: 12px;
        }}

        .plant-search {{
            width: 100%;
            padding: 8px 10px;
            margin-bottom: 7px;
            border: 1px solid {COLORS["border"]};
            border-radius: 4px;
            font-family: 'Lato', sans-serif;
            font-size: 0.9rem;
        }}

        /* The filters above the grid already show what's filtered */
        #plant-grid .ag-filter-icon {{ display: none; }}

        /* ── Plant cards (sidebar) ── */
        .plant-card {{
            background: white;
            border: 1px solid {COLORS["border"]};
            border-radius: 2px;
            padding: 9px 10px;
        }}
        .plant-card-name {{
            font-family: 'Playfair Display', serif;
            font-size: 0.78rem;
            color: {COLORS["text"]};
            display: block;
        }}
        .plant-card-family {{
            font-size: 0.6rem;
            color: {COLORS["muted"]};
            font-style: italic;
            display: block;
            margin-top: 1px;
        }}
        .plant-card-status {{
            font-size: 0.75rem;
            font-weight: 700;
            display: block;
            margin-top: 5px;
        }}
        .plant-card-status.go {{ color: {COLORS["forest"]}; }}
        .plant-card-status.wait {{ color: {COLORS["muted"]}; }}
        .plant-card-reason {{
            font-size: 0.7rem;
            color: {COLORS["text"]};
            display: block;
            margin-top: 2px;
        }}
        .plant-card-warning {{
            font-size: 0.7rem;
            font-weight: 700;
            color: {COLORS["terracotta"]};
            display: block;
            margin-top: 3px;
        }}
        .plant-card-icons {{
            font-size: 0.7rem;
            display: block;
            margin-top: 3px;
        }}

        /* ── Buttons ── */
        .btn-export {{
            background: {COLORS["forest"]};
            color: {COLORS["bg"]};
            border: none;
            padding: 8px 14px;
            font-family: 'Lato', sans-serif;
            font-size: 0.68rem;
            font-weight: 700;
            letter-spacing: 0.1em;
            text-transform: uppercase;
            border-radius: 2px;
            cursor: pointer;
        }}
        .btn-export:hover {{ background: {COLORS["moss"]}; }}
        .btn-clear {{
            background: transparent;
            color: {COLORS["muted"]};
            border: 1px solid {COLORS["border"]};
            padding: 8px 12px;
            font-family: 'Lato', sans-serif;
            font-size: 0.68rem;
            letter-spacing: 0.1em;
            text-transform: uppercase;
            border-radius: 2px;
            cursor: pointer;
            margin-left: 6px;
        }}
        .btn-clear:hover {{ border-color: {COLORS["bark"]}; color: {COLORS["bark"]}; }}

        /* ── Dropdown overrides ── */
        .Select-control {{
            border-color: {COLORS["border"]} !important;
            background-color: white !important;
            font-size: 0.8rem !important;
        }}

        /* ── Phones ── */
        @media (max-width: 767px) {{
            .mag-header {{ flex-wrap: wrap; }}
            .mag-flag {{ padding: 12px 16px; }}
            .mag-flag-title {{ font-size: 1.2rem; }}
            .mag-date-block {{ flex: 1; padding: 0 16px; border-left: none; }}
            .mag-city-block {{
                width: 100%;
                margin-left: 0;
                padding: 10px 16px;
                border-left: none;
                border-top: 1px solid rgba(255,255,255,0.15);
            }}
            .mag-body {{ flex-direction: column; }}
            .mag-main {{ padding: 16px 12px; border-right: none; }}
            .mag-sidebar {{ width: 100%; padding: 16px 12px; }}
            .week-panel {{ padding: 14px; }}
            .week-lists {{ grid-template-columns: 1fr; gap: 14px; }}
            .today-bar {{ display: grid; grid-template-columns: 1fr 1fr; }}
            .today-stat:nth-child(2) {{ border-right: none; }}
            .today-stat:nth-child(-n+2) {{ border-bottom: 1px solid {COLORS["border"]}; }}
            .chart-panel {{ padding: 12px 8px 8px; }}
            .sec-hed {{ flex-wrap: wrap; gap: 2px 12px; }}
        }}

        /* ── Footer: data credits ── */
        .mag-footer {{
            padding: 16px 28px;
            border-top: 1px solid {COLORS["border"]};
            text-align: center;
            font-size: 0.8rem;
            color: {COLORS["muted"]};
        }}
        .mag-footer a {{ color: {COLORS["forest"]}; }}
    </style>
</head>
<body>
    {{%app_entry%}}
    <footer>
        {{%config%}}
        {{%scripts%}}
        {{%renderer%}}
    </footer>
</body>
</html>
"""

# page.py
# The HTML shell. The styles are in assets/almanac.css, which Dash loads by itself.

from dashboard.theme import COLORS, FONTS_URL, SANS, SERIF

# The CSS reads its colors and fonts from here, so theme.py is the only place they're set
HEAD = f"""
    <link rel="preconnect" href="https://fonts.googleapis.com">
    <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
    <link href="{FONTS_URL}" rel="stylesheet">
    <style>:root {{ {" ".join(f"--{name}: {value};" for name, value in COLORS.items())}
        --serif: {SERIF}; --sans: {SANS}; }}</style>
"""

INDEX_STRING = f"""<!DOCTYPE html>
<html lang="en">
<head>
    {{%metas%}}
    <title>The Garden Almanac: Oregon</title>
    {{%favicon%}}
    {HEAD}
    {{%css%}}
</head>
<body>
    {{%app_entry%}}
    <footer>{{%config%}}{{%scripts%}}{{%renderer%}}</footer>
</body>
</html>
"""

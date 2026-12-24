# about.py
# The "How this works" page at /about. Plain HTML: it has nothing to click on, so
# it doesn't need Dash, and opening it doesn't start the dashboard's callbacks.

from dashboard.layout import GITHUB, TABS, THEMES, UNIT_NAMES, long_date
from dashboard.page import HEAD
from dashboard.units import both

RULES = f"{GITHUB}/blob/main/docs/PLANTING_RULES.md"
SPACING = f"{GITHUB}/blob/main/docs/SPACING.md"

BODY = f"""
<h1>How this works</h1>
<p class="intro">The Garden Almanac answers one question: what should I plant this week, in my part of Oregon?</p>

<section>
<h2>What it does</h2>
<p>Pick a city and the plants you grow. This week tells you what to start indoors, what can go in the ground, what to sow again, and whether to water. It covers Astoria, Bend, Eugene, Helvetia, Hood River, Medford and Portland in Oregon, and Kuna in Idaho.</p>
<p>The dates come from each city's own weather history, so Bend and Medford get different advice for the same tomato.</p>
</section>

<section>
<h2>How the planting dates are worked out</h2>
<ul>
<li><strong>Frost.</strong> Tender plants wait for a date that has been safe in 9 of 10 years. An average date would mean frost after planting about half the time.</li>
<li><strong>Soil.</strong> A plant also waits until the top 3 inches of soil are usually warm enough for it: somewhere from {{temp:45F}} to {{temp:60F}}, depending on the plant.</li>
<li><strong>Starting indoors.</strong> Seeds are started the plant's usual number of weeks before it can go outside.</li>
<li><strong>Last planting date.</strong> Counted back from the first fall freeze, or from when the days get too cool, with two extra weeks because plants grow slowly in fall.</li>
<li><strong>Fall crops.</strong> Lettuce, broccoli and others get a second window after the summer heat. Their spring dates end with a stretch marked "at risk of heat": planted then, the crop would mature in days a little too hot for it. It may bolt or turn bitter, or you may get away with it. Garlic goes in during fall for next year.</li>
<li><strong>This week's forecast</strong> never changes the season. It only adds a warning when a freeze is coming.</li>
</ul>
<p>Most of the rules follow <a href="https://extension.oregonstate.edu">Oregon State University Extension</a> planting guides. Kuna's dates were checked against <a href="https://www.uidaho.edu/extension">University of Idaho Extension</a> guides. <a href="{RULES}">The full rules</a> list every source, the numbers I chose myself, and where the results differ from the guides.</p>
</section>

<section>
<h2>Units</h2>
<p>Temperatures are in °F or °C: pick one at the top of any page. Rain stays in inches and beds in feet for now.</p>
</section>

<section>
<h2>The guides</h2>
<p><a href="/guides">Guides</a> are short answers to common garden questions. Each one lists its sources, mostly Oregon State University Extension, and the day I last checked them.</p>
</section>

<section>
<h2>The planner</h2>
<p><a href="/planner">The Planner tab</a> draws a bed in squares, one foot on each side, and tells you whether your plants fit. A plan can have several beds, each with its own size, plants and way of growing, and any empty square can be marked as a path or kept empty. A square holds several small plants, such as 16 carrots, and a big plant takes several squares. Part of a square counts as a whole one.</p>
<p>You can arrange a bed by height, by size, by planting time or by water need, which puts the thirstiest plants nearest the side your water comes from. <a href="https://github.com/dabfisher/oregon-garden-dashboard/blob/main/docs/WATER.md">The water notes</a> say how each plant was sorted into low, medium or high. To move a plant yourself, tap it and then an empty square, or use Enter and the arrow keys. It stays put, and the rest fill in around it.</p>
<p>It has three modes. <strong>Grow out</strong> gives each plant the room it needs with no support, so vines sprawl. <strong>Grow up, on a trellis</strong> puts climbers such as cucumbers, pole beans and tomatoes along the north edge, where they take less room and shade the rest less. When the trellis is full, the page says so. <strong>Grow up, free-standing</strong> gives them the same tight spacing on their own stakes or cages, anywhere in the bed. Everything else keeps the same spacing. Corn always goes in a block of at least 4 squares, because wind pollinates it.</p>
<p>The spacing comes from university Extension charts and guides where I could find one, and from the plant's size where I couldn't. <a href="{SPACING}">The spacing notes</a> list every source and the numbers I trust least. The drawing is one layout that works, not the only one.</p>
</section>

<section>
<h2>Known limits</h2>
<ul>
<li>No gardener or Extension expert has reviewed the rules. Treat the dates as a starting point.</li>
<li>Astoria is the weakest city. The rules find no good window for some crops that OSU says can grow on the coast, such as most tomatoes. Those are marked "Marginal".</li>
<li>Kuna heats up fast, so most of its spring lettuce dates are marked "at risk of heat", and romaine, iceberg, endive and three similar greens get only a fall window. University of Idaho Extension sets out lettuce plants from mid-April to mid-May, and suggests heat-resistant varieties.</li>
<li>Some last planting dates run later than OSU's. Portland carrots and onions are the clearest cases.</li>
<li>Your garden isn't the weather model. A frost pocket, a slope or a south wall can shift dates by a week or more.</li>
<li>The planner only looks at space, height, planting time and water need, and about a quarter of its spacing numbers are my estimates. It doesn't know which plants grow well together, or whether two could share a spot at different times of year.</li>
<li>Your city, plants and beds are saved only in the browser you used. Some browsers, Safari among them, can clear that if you don't visit for a while. The copied link is the safe copy.</li>
<li>"Sow again" assumes you first sowed on the day the window opened.</li>
</ul>
</section>

<section>
<h2>Where the data comes from</h2>
<ul>
<li><a href="https://open-meteo.com">Open-Meteo</a>: the forecast, and daily temperature, soil temperature and rain since 1940 (<a href="https://creativecommons.org/licenses/by/4.0/">CC BY 4.0</a>). I turn it into averages, weekly totals and planting dates.</li>
<li><a href="https://sunrisesunset.io">SunriseSunset.io</a>: sunrise, sunset and twilight.</li>
<li>A hand-kept list of 284 plants, with the temperatures, growing times and space each one needs.</li>
</ul>
</section>

<section>
<h2>How it's built</h2>
<ol class="steps">
<li><strong>Collect</strong><span>Python scripts fetch the weather and sun times. If a city is missing from a download, it's rejected and the last good copy is kept.</span></li>
<li><strong>Model</strong><span>SQL in DuckDB turns the history and the plant list into frost dates, daily averages, weekly rain and one table of planting windows.</span></li>
<li><strong>Show</strong><span>A Dash app reads those tables and writes this page. The forecast refreshes every morning at 6, and the tables are rebuilt daily, so a new year needs no manual step.</span></li>
<li><strong>Test</strong><span>Automated tests run on every change. They check the data, every plant's advice through the whole year, builds for future years, and the page at phone width in a real browser.</span></li>
<li><strong>Release</strong><span>The live site on Render updates only after those tests pass on GitHub Actions.</span></li>
</ol>
<p><a href="{GITHUB}">The code is on GitHub</a>.</p>
</section>
"""


def about_page():
    current = ' aria-current="page"'
    tabs = "".join(f'<a href="{href}"{current if href == "/about" else ""}>{name}</a>' for name, href in TABS)
    themes = " · ".join(f'<button type="button" data-pick-theme="{name.lower()}">{name}</button>' for name in THEMES)
    units = " · ".join(f'<button type="button" data-pick-unit="{unit}" aria-label="{name}">°{unit}</button>' for unit, name in UNIT_NAMES.items())
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>How this works: The Garden Almanac</title>
    {HEAD}
    <link href="/assets/almanac.css" rel="stylesheet">
</head>
<body>
<div class="page about">
    <header class="masthead">
        <div class="masthead-name">The Garden Almanac · Oregon</div>
        <div class="masthead-date">{long_date()}</div>
        <nav aria-label="Sections">{tabs}</nav>
        <div class="unit-control" role="group" aria-label="Temperature">{units}</div>
        <div class="theme-control" role="group" aria-label="Colors">{themes}</div>
    </header>
    <main>{both(BODY)}</main>
    <footer class="footer">
        <div>Weather data by <a href="https://open-meteo.com">Open-Meteo.com</a> (<a href="https://creativecommons.org/licenses/by/4.0/">CC BY 4.0</a>) ·
            Powered by <a href="https://sunrisesunset.io">SunriseSunset.io</a> ·
            Planting rules from university Extension guides: <a href="https://extension.oregonstate.edu">OSU</a> and <a href="https://www.uidaho.edu/extension">University of Idaho</a></div>
        <div><a href="{GITHUB}">Source on GitHub</a></div>
    </footer>
</div>
</body>
</html>"""

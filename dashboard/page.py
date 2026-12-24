# page.py
# The HTML shell. The styles are in assets/almanac.css, which Dash loads by itself.

from dashboard.theme import DARK, FONTS_URL, LIGHT, SANS, SERIF, css_variables

# Runs before anything is drawn, so the page never flashes the wrong theme. It puts the
# theme that's showing on <html data-theme> and the choice (auto, light or dark) on
# <html data-choice>, which underlines it in the masthead. The choice is kept inside the
# saved plan, but not in a shared link: the person opening it has their own.
# °F or °C works the same way, on <html data-unit>, and does go in a shared link.
THEME_SCRIPT = """
window.gardenTheme = (() => {
    const device = matchMedia("(prefers-color-scheme: dark)"), root = document.documentElement;
    // Storage can hold anything, so whatever isn't a plan counts as an empty one
    const read = text => {
        try { const plan = JSON.parse(text); return plan && typeof plan === "object" && !Array.isArray(plan) ? plan : {}; }
        catch (e) { return {}; }
    };
    const chosen = plan => ["light", "dark"].includes(plan.theme) ? plan.theme : "auto";
    const theme = {
        choice: "auto",
        read: read,
        show(choice) {
            theme.choice = choice;
            const dark = choice === "dark" || (choice === "auto" && device.matches), before = root.dataset.theme;
            root.dataset.theme = dark ? "dark" : "light";
            root.dataset.choice = choice;
            document.querySelector("meta[name=theme-color]").content = dark ? "DARK_GROUND" : "LIGHT_GROUND";
            document.querySelector("link[rel=icon]").href = dark ? "/assets/icon-dark.svg" : "/assets/icon.svg";
            theme.mark();
            // The charts hold real colors, so they're redrawn
            if (before && before !== root.dataset.theme && document.getElementById("daylight-chart"))
                dash_clientside.set_props("theme", {data: root.dataset.theme});
        },
        // Tells screen readers which one is on
        mark() {
            for (const b of document.querySelectorAll("[data-pick-theme]"))
                b.setAttribute("aria-pressed", b.dataset.pickTheme === theme.choice);
        },
        save() {
            try {
                const {theme: _, unit: __, ...plan} = read(localStorage.getItem("garden-plan"));
                if (theme.choice !== "auto") plan.theme = theme.choice;
                if (unit.choice !== "F") plan.unit = unit.choice;
                if (Object.keys(plan).length) localStorage.setItem("garden-plan", JSON.stringify(plan));
                else localStorage.removeItem("garden-plan");
            } catch (e) {}  // storage is blocked: the choice lasts until the page closes
        },
    };
    // °F or °C. The server writes the temperatures, so it's told when this changes.
    const unit = window.gardenUnit = {
        choice: "F",
        show(choice) {
            unit.choice = root.dataset.unit = choice === "C" ? "C" : "F";
            unit.mark();
        },
        change(choice) {
            const before = unit.choice;
            unit.show(choice);
            unit.picked = unit.choice;  // clicked while the page is opening, this beats the saved plan
            if (before !== unit.choice && window.dash_clientside?.set_props) dash_clientside.set_props("unit-store", {data: unit.choice});
        },
        mark() {
            for (const b of document.querySelectorAll("[data-pick-unit]"))
                b.setAttribute("aria-pressed", b.dataset.pickUnit === unit.choice);
        },
    };
    let saved = {};
    try { saved = read(localStorage.getItem("garden-plan")); } catch (e) {}
    unit.show(saved.unit);
    theme.show(chosen(saved));
    device.addEventListener?.("change", () => theme.show(theme.choice));
    document.addEventListener("DOMContentLoaded", () => { theme.mark(); unit.mark(); });
    document.addEventListener("click", e => {
        const button = e.target.closest("[data-pick-theme]");
        if (button) { theme.show(button.dataset.pickTheme); theme.save(); }
        const other = e.target.closest("[data-pick-unit]");
        if (other) { unit.change(other.dataset.pickUnit); theme.save(); }
    });
    const follow = text => { const plan = read(text); theme.show(chosen(plan)); unit.change(plan.unit); };
    addEventListener("storage", e => { if (e.key === "garden-plan") follow(e.newValue); });
    // Back to a page the browser kept: another page may have changed these since
    addEventListener("pageshow", e => { if (e.persisted) try { follow(localStorage.getItem("garden-plan")); } catch (e) {} });
    return theme;
})();
""".replace("DARK_GROUND", DARK["ground"]).replace("LIGHT_GROUND", LIGHT["ground"])

# The manifest lets a phone offer "Add to home screen". There's no offline copy on
# purpose: old planting dates would be worse than none.
# The CSS reads its colors and fonts from here, so theme.py is the only place they're set
HEAD = f"""
    <link rel="icon" href="/assets/icon.svg" type="image/svg+xml">
    <link rel="apple-touch-icon" href="/assets/icon-180.png">
    <link rel="manifest" href="/assets/manifest.json">
    <meta name="theme-color" content="{LIGHT["ground"]}">
    <meta name="apple-mobile-web-app-title" content="Almanac">
    <link rel="preconnect" href="https://fonts.googleapis.com">
    <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
    <link href="{FONTS_URL}" rel="stylesheet">
    <style>:root {{ {css_variables(LIGHT, "light")} --serif: {SERIF}; --sans: {SANS}; }}
        :root[data-theme=dark] {{ {css_variables(DARK, "dark")} }}
        @media (prefers-color-scheme: dark) {{ :root:not([data-theme]) {{ {css_variables(DARK, "dark")} }} }}</style>
    <script>{THEME_SCRIPT}</script>
"""

INDEX_STRING = f"""<!DOCTYPE html>
<html lang="en">
<head>
    {{%metas%}}
    <title>The Garden Almanac: Oregon</title>
    {HEAD}
    {{%css%}}
</head>
<body>
    {{%app_entry%}}
    <footer>{{%config%}}{{%scripts%}}{{%renderer%}}</footer>
</body>
</html>
"""

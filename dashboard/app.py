# app.py
# The Garden Almanac: Oregon planting dates and weather
import sys
import os
import logging
import subprocess
# Add project root to path so 'scripts' and 'dashboard' are importable when running from any subdirectory
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import dash
from apscheduler.schedulers.background import BackgroundScheduler
from dashboard.about import about_page
# Importing these registers their callbacks with Dash
from dashboard.callbacks import open_page, briefing, six_weeks, year, plants, weather, sun_soil, planner, theme
from dashboard.layout import layout
from dashboard.page import INDEX_STRING
from scripts.ingest_forecast import run_forecast_ingest

# Initialize the app
# Without the viewport tag, phones pretend to be wide and shrink the whole page
app = dash.Dash(
    __name__,
    meta_tags=[{"name": "viewport", "content": "width=device-width, initial-scale=1"}],
    # Each tab is built when it's opened, so Dash can't check the ids at startup.
    # tests/test_app.py checks them instead.
    suppress_callback_exceptions=True,
)
server = app.server
app.index_string = INDEX_STRING
app.layout = layout
server.add_url_rule("/about", view_func=about_page)


# ── Scheduler ─────────────────────────────────────────────────────────────────
# No try/except here: APScheduler logs the full traceback if the job fails, and
# still runs it again the next day.
def refresh_forecast():
    run_forecast_ingest()


# Rebuilds every table, so planting dates move to the new year on their own.
# model.py runs as a separate process because it builds as soon as it's imported.
# check=True raises an error if the build fails.
def rebuild_model():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    subprocess.run([sys.executable, os.path.join(root, "scripts", "model.py")], check=True)


# Debug mode runs this file twice (a file watcher plus the real app). Skip the
# watcher so only one process writes to the database.
is_debug_watcher = __name__ == "__main__" and os.environ.get("WERKZEUG_RUN_MAIN") != "true"

if os.environ.get("WEB_CONCURRENCY", "1") == "1" and not is_debug_watcher:
    # Also at startup: a laptop is often off at the scheduled time.
    rebuild_model()
    # A web host restarts with the old forecast CSV from Git, so fetch a new one.
    # If the weather API is down, log it and start anyway: planting data still works.
    # Skipped for `python dashboard/app.py`, which restarts on every code save.
    if __name__ != "__main__":
        try:
            refresh_forecast()
        except Exception:
            logging.exception("Forecast refresh at startup failed; using the saved forecast")
    try:
        scheduler = BackgroundScheduler(
            daemon=True,
            timezone="America/Los_Angeles",
        )
        # Separate jobs, so a weather API outage can't block the rebuild.
        scheduler.add_job(rebuild_model, "cron", hour=5, minute=55)
        scheduler.add_job(refresh_forecast, "cron", hour=6, minute=0)
        scheduler.start()
        print("Scheduler started — daily at 6am Pacific")
    except Exception as e:
        print(f"Scheduler failed to start: {e}")


if __name__ == "__main__":
    app.run(debug=True)

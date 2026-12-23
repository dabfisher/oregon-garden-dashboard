# Status

**Date:** 2026-12-23 (session 8)
**Branch + last commit:** `main`, after merging `chore/upgrade-plotly`.
**Done:** Phase 2 is finished. Upgraded Dash 4.5.2, APScheduler 3.11.4 and requests 2.34.2 (#10), gunicorn 27.0.1 (#11) and Plotly 7.2.0.

**Fixes worth an interview story**
- **The outage, reproduced:** with gunicorn's control socket on, 3 of 20 Linux starts froze at the same log line as the 2026-12-23 outage. With it off, 0 of 60 did. Strong evidence, not proof. Test run: GitHub Actions 51365917349.
- **Hidden dependency:** `app.py` used `pytz`, which only APScheduler 3.10 installed. A clean install of 3.11 crashed; the old `.venv` would have hidden it.

**Tested**
- #10 and #11 live: no downtime, one database build each, all 13 callbacks work for all 6 cities.
- Plotly 7 before merging: 88 checks pass, and screenshots of all 6 cities show no visible change from Plotly 6.
- Not tested: the 5:55 and 6:00am jobs on the new versions. Check the Render logs on 2026-12-24.

**Decision needed:** how to work out per-plant planting windows (first Phase 3 item). A plan comes before any code.

**Risks**
- If `WEB_CONCURRENCY` goes above 1 (for example on a bigger plan), the app skips its startup build and has no database. If that build fails, the app doesn't start.
- Sunrise and sunset will be an hour off from 2027-03-08 unless the daylight saving item is done first.

**Next 20-minute task:** agree on the planting windows plan.

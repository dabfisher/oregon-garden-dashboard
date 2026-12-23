# Status

**Date:** 2026-12-23 (session 8)
**Branch + last commit:** `chore/upgrade-gunicorn`, pull request open, not merged yet.
**Done**
- Live since 7:03am: Dash 4.5.2, APScheduler 3.11.4, requests 2.34.2 (pull request #10). No downtime.
- In this pull request: gunicorn 25.1.0 to 27.0.1.

**Fixes worth an interview story**
- **The outage, reproduced:** with gunicorn's control socket on, 3 of 20 Linux starts froze at the same log line as the 2026-12-23 outage. With it off, 0 of 60 did. Strong evidence, not proof. Test run: GitHub Actions 51365917349.
- **Hidden dependency:** `app.py` used `pytz`, which only APScheduler 3.10 installed. A clean install of 3.11 crashed; the old `.venv` would have hidden it.

**Tested**
- Live site after #10: all 13 callbacks work for all 6 cities, one database build in the logs.
- gunicorn 27.0.1 on Linux with Render's default settings: 20 clean starts, all callbacks work.
- Not tested: the 5:55 and 6:00am jobs on the new versions. Check the Render logs on 2026-12-24.

**Decision needed:** merge the gunicorn pull request (**my pick**, then watch the deploy) or wait. The live site already has the control socket off, so it isn't urgent.

**Risks**
- If `WEB_CONCURRENCY` goes above 1 (for example on a bigger plan), the app skips its startup build and has no database. If that build fails, the app doesn't start.

**Next 20-minute task:** merge gunicorn, then try Plotly 6.5.2 to 7.2.0 in a scratch copy. First check that Dash 4.5.2 works with it. Charts must work but needn't look identical: Danny plans to rebuild the visuals.

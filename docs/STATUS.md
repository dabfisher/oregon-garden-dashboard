# Status

**Date:** 2026-12-23 (session 1, extended)
**Branch + last commit:** `docs/session-1-audit` @ `3adc9a6` (plus the commit updating these docs). Not pushed.
**Done:** app runs on Python 3.15.3, DuckDB 2.0.1, pandas 3.1.2; `docs/AUDIT.md` written; 2027 rollover fixed (sun times matched on city + month + day); 6am forecast refresh repaired.

**Tested (scratch copies)**
- 6am job, triggered early: pulled 6 of 6 cities and updated the CSV and database.
- One city failing: job logs the error, keeps the old CSV and database, stays scheduled. Script exits 1.
- Database failing: error is logged with a traceback; the CSV is already updated by then.
- Debug mode started two schedulers; now one. All 13 callbacks return 200. Not checked by eye in a browser.
- Rollover: 2026 output unchanged; simulated 2027 and 2028 fill `daily_data` (2,190) and `planting_gantt` (42).

**Decision needed: what to do next**
- A. Data tests and CI. Strong hiring signal; protects both fixes. **My pick.**
- B. README and requirements encoding. Quickest; helps anyone cloning the repo.
- C. Rebuild the models on a schedule, so the new year needs no manual step.

**Risks**
- `model.py` must be rerun by hand after Jan 1; the 6am job does not run it.
- The refresh only runs while the app is running. Failures appear in logs, not on the dashboard.
- Render was not looked at: check its Python version, and whether files written there survive a restart.

**Next 20-minute task:** option A: pytest checks for row counts, six cities, nulls, unique city + date, and a 2027 date.

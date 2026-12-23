# Status

**Date:** 2026-12-23 (session 1)
**Branch + last commit:** `docs/session-1-audit` @ `449e852` (plus the commit updating these docs). Not pushed.
**Done:** app runs on Python 3.15, DuckDB 2.0.1, pandas 3.1.2; `docs/AUDIT.md` written; 2027 rollover fixed.
**Decided:** match sun times on city + month + day, ignoring year. Revisit if accuracy becomes a concern.

**Tested**
- Rollover fix: 2026 output identical to before. Simulated 2027 and 2028: `daily_data` 2,190 rows, `planting_gantt` 42, all 13 app callbacks return 200. Not checked by eye in a browser.
- Live forecast pull: works, 6 of 6 cities (scratch copy; the committed CSV still ends 2026-03-06).
- 6am job: still fails every run with a swallowed NameError. Restoring the import fixed it in a scratch copy.

**Decision needed: what to do next**
- A. Repair the 6am refresh and stop it hiding errors. Makes "live" true. **My pick.**
- B. Add data tests and CI. Strong hiring signal; would have caught the 2027 bug.
- C. Fix the README and requirements encoding. Quickest; helps anyone cloning the repo.

**Risks**
- `model.py` must be rerun after Jan 1 to roll dates to 2027; the 6am job does not run it.
- Feb 29 has no row in leap years (next: 2028), because the stored sun times are for 2026.
- Before merging, check that Render's Python version supports the new pins. Render was not looked at.

**Next 20-minute task:** option A: restore the import, make failures visible, and reject pulls missing a city.

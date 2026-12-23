# Status

**Date:** 2026-12-23 (session 2)
**Branch + last commit:** `docs/session-1-audit` @ `3936ac6` (plus the commit updating these docs). Holds sessions 1 and 2. Not pushed.
**Done:** README run steps rewritten for Windows + Python 3.15, architecture diagram corrected, `requirements.txt` saved as UTF-8 with the same pins.

**Tested**
- Ran every README command in order from a fresh clone, in PowerShell with Windows' default script policy. About 2.5 minutes.
- Result: app loads in a browser; Portland shows high 46°F, low 36°F, sunrise and sunset.
- One substitution: cloned this local branch, because GitHub does not have these changes yet.

**Decision needed: how to publish**
- A. Push the branch and open a pull request; merge after checking Render. **My pick.**
- B. Push the branch only.
- C. Keep it local for now.

**Risks**
- The README only works for visitors once this is merged to `main`.
- Merging may trigger a Render deploy. Check its Python version supports the new pins first.
- Sun times are an hour off for 12 days in 2027 (Mar 8-13, Nov 1-6): daylight saving dates move each year, and we reuse 2026 times.
- `model.py` must be rerun by hand after Jan 1. The "10-Day Forecast" chart shows 7 days.

**Next 20-minute task:** data tests and CI: row counts, six cities, nulls, unique city + date, and a 2027 date.

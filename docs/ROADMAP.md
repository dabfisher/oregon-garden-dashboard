# Roadmap

## Phase 1: Trustworthy and runnable (now)
- [x] Runs from a fresh clone using only the README
- [x] Data sources credited
- [ ] **Next:** data tests + CI

## Phase 2: Easier to maintain
- [ ] Split `dashboard/app.py` into smaller files
- [ ] Reliable ingest: the historical and sun scripts should reject partial pulls, as the forecast script does
- [ ] Scheduled model rebuild, so a new year needs no manual step
- [ ] Python and dependency upgrades

## Phase 3: BigQuery + dbt (PLAN ONLY, about March 2027)
Nothing gets built in this phase until Danny approves a written plan.

## Parking lot
Ideas and known issues that aren't scheduled.
- **Daylight saving sun times for 2027:** sunrise and sunset will be an hour off on Mar 8-13 and Nov 1-6, because 2026 times are reused.
- **Monetization:** needs a paid Open-Meteo plan; the free API is for non-commercial use.
- **Today's high/low rounding mismatch:** the top bar drops decimals and the forecast chart rounds, so they can differ by one degree.

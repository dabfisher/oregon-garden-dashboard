# ingest_sun.py
# Pulls daily sun data for the current year
# for the cities in data/cities.csv from the Open-Meteo API
# and saves to data/sun_times.csv

import os
import requests
import pandas as pd
from datetime import date
import time

# ── Paths (always relative to this file) ─────────────────────────────────────
_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.dirname(_HERE)
CSV_PATH = os.path.join(_ROOT, "data", "sun_times.csv")

# Cities
# One shared list: data/cities.csv. A duplicate city name raises an error here.
cities = pd.read_csv(
    os.path.join(_ROOT, "data", "cities.csv"), index_col="city"
).to_dict("index")


def run_sun_ingest():
    all_cities = []

    for city, coords in cities.items():
        lat = coords["latitude"]
        lon = coords["longitude"]
        start = date(date.today().year, 1, 1).isoformat()
        end = date(date.today().year, 12, 31).isoformat()

        url = (
            f"https://api.sunrisesunset.io/json"
            f"?lat={lat}&lng={lon}"
            f"&timezone={coords['timezone']}"
            f"&date_start={start}&date_end={end}"
        )

        for attempts in range(5):
            response = requests.get(url)
            if response.status_code == 200:
                break
            print(f"{city}: failed with {response.status_code}, retrying")
            time.sleep(10)
            continue
        else:
            print(f"{city} failed all request attempts")
            continue

        data = response.json()

        df = pd.DataFrame(data["results"])
        df = df[["date", "nautical_twilight_begin", "sunrise", "solar_noon", "sunset", "nautical_twilight_end", "day_length"]]
        df = df.rename(columns={
            "nautical_twilight_begin": "morning_twilight",
            "nautical_twilight_end": "evening_twilight"
            })

        # Convert 12h AM/PM times to 24h HH:MM:SS so DuckDB can cast directly to TIME
        time_cols = ['morning_twilight', 'sunrise', 'solar_noon', 'sunset', 'evening_twilight']
        for col in time_cols:
            df[col] = pd.to_datetime(df[col], format='%I:%M:%S %p').dt.strftime('%H:%M:%S')

        df["city"] = city
        all_cities.append(df)

        time.sleep(60) # Rate limit
        print(f"{city} is done")

    # Stop before touching the CSV: old complete data beats new partial data
    fetched = {df["city"].iloc[0] for df in all_cities if not df.empty}
    missing = [city for city in cities if city not in fetched]
    if missing:
        raise RuntimeError(f"No data for {', '.join(missing)}; keeping previous sun data")

    final_df = pd.concat(all_cities, ignore_index=True)

    # Write to a temp file first, so a crash mid-write can't damage the old CSV
    temp_csv = CSV_PATH + ".tmp"
    final_df.to_csv(temp_csv, index=False)
    os.replace(temp_csv, CSV_PATH)
    print("sun_times.csv saved")


if __name__ == "__main__":
    run_sun_ingest()

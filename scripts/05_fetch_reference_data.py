"""Fetch the outside data (London weather, England bank holidays) and land it in Databricks.

Run from the repo root:
    python scripts/05_fetch_reference_data.py

What it does:
1. Weather: daily London weather for the whole order period from the Open-Meteo historical
   archive (free, no key): maximum and mean temperature, rain and total precipitation, and
   hours of sunshine.
2. Bank holidays: England bank holidays from the `holidays` package (the gov.uk file only
   starts in 2021). Includes the "observed" weekday when a holiday falls on a weekend, and the
   one-off royal wedding holiday of 29 April 2011.
3. Writes both to data/export/ as Parquet, checks them, and uploads them to the volume
   /Volumes/workspace/online_retail/landing/reference/.

The files are kept, so the gold notebook reads saved inputs and a rerun gives the same table.
Uses the "online-retail" profile in ~/.databrickscfg (see scripts/00_check_databricks.py).
"""

import json
import urllib.parse
import urllib.request
from datetime import date, timedelta
from pathlib import Path

import holidays
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from databricks.sdk import WorkspaceClient

FIRST_DAY, LAST_DAY = date(2009, 12, 1), date(2011, 12, 9)   # the order data's first and last day
DAYS = (LAST_DAY - FIRST_DAY).days + 1                         # 739 calendar days
LONDON = {"latitude": 51.5072, "longitude": -0.1276}
OUT = Path("data/export")
REMOTE = "/Volumes/workspace/online_retail/landing/reference"

# 1. Weather from Open-Meteo, one row per day, in London local time
params = {
    **LONDON,
    "start_date": FIRST_DAY.isoformat(),
    "end_date": LAST_DAY.isoformat(),
    "daily": "temperature_2m_max,temperature_2m_mean,precipitation_sum,rain_sum,sunshine_duration",
    "timezone": "Europe/London",
}
url = "https://archive-api.open-meteo.com/v1/archive?" + urllib.parse.urlencode(params)
with urllib.request.urlopen(url, timeout=60) as resp:
    daily = json.load(resp)["daily"]

weather = pd.DataFrame({
    "date": pd.to_datetime(daily["time"]).date,
    "temp_max_c": daily["temperature_2m_max"],
    "temp_mean_c": daily["temperature_2m_mean"],
    "precipitation_mm": daily["precipitation_sum"],
    "rain_mm": daily["rain_sum"],
    "sunshine_hours": [s / 3600 if s is not None else None for s in daily["sunshine_duration"]],  # API gives seconds
})
assert len(weather) == DAYS, f"Expected {DAYS} days of weather, got {len(weather)}"
assert weather.notna().all().all(), "Weather has missing values"
print(f"Weather: {len(weather)} days, {weather['date'].min()} to {weather['date'].max()}, "
      f"rain on {(weather['precipitation_mm'] >= 1).sum()} days (1 mm or more)")

# 2. England bank holidays inside the order period
eng = holidays.UnitedKingdom(subdiv="ENG", years=range(FIRST_DAY.year, LAST_DAY.year + 1))
bank_holidays = pd.DataFrame(
    [(d, name) for d, name in sorted(eng.items()) if FIRST_DAY <= d <= LAST_DAY],
    columns=["date", "holiday_name"],
)
assert bank_holidays["date"].is_unique
print(f"Bank holidays: {len(bank_holidays)} in the period, e.g. "
      + ", ".join(f"{d} {n}" for d, n in bank_holidays.head(3).itertuples(index=False)))

# 3. Write Parquet with fixed types, then upload and compare sizes
OUT.mkdir(parents=True, exist_ok=True)
files = {
    "weather_london_daily.parquet": pa.Table.from_pandas(weather, preserve_index=False, schema=pa.schema([
        ("date", pa.date32()), ("temp_max_c", pa.float64()), ("temp_mean_c", pa.float64()),
        ("precipitation_mm", pa.float64()), ("rain_mm", pa.float64()), ("sunshine_hours", pa.float64()),
    ])),
    "bank_holidays_england.parquet": pa.Table.from_pandas(bank_holidays, preserve_index=False, schema=pa.schema([
        ("date", pa.date32()), ("holiday_name", pa.string()),
    ])),
}

w = WorkspaceClient(profile="online-retail")
w.files.create_directory(REMOTE)
for name, table in files.items():
    local = OUT / name
    pq.write_table(table, local)
    with local.open("rb") as f:
        w.files.upload(f"{REMOTE}/{name}", f, overwrite=True)
    remote_size = w.files.get_metadata(f"{REMOTE}/{name}").content_length
    assert remote_size == local.stat().st_size, f"{name}: size differs after upload"
    print(f"Uploaded {name} ({remote_size:,} bytes, same as on disk)")

"""
config.py - every setting in one place.

Values can be overridden with environment variables, so the same code runs
on your laptop (local folder) and in the cloud (an S3 bucket).
"""

import os
from zoneinfo import ZoneInfo

# CAISO runs its market on Pacific time. An "operating day" is midnight to
# midnight in this zone, so it has 23 hours in March and 25 in November.
MARKET_TZ = ZoneInfo("America/Los_Angeles")

# Trading hubs: the price points traders actually quote. Key = CAISO's node
# name, value = the short name used everywhere else in this project.
HUBS = {
    "TH_NP15_GEN-APND": "NP15",  # Northern California
    "TH_SP15_GEN-APND": "SP15",  # Southern California
    "TH_ZP26_GEN-APND": "ZP26",  # Central California
}

# Where Parquet files live. A local folder by default, or s3://bucket/prefix.
DATA_ROOT = os.getenv("PRICE_DATA_ROOT", "./data").rstrip("/")

# CAISO's public data API (called OASIS).
OASIS_URL = "http://oasis.caiso.com/oasisapi/SingleZip"
# OASIS rejects callers who send requests too quickly; wait this long between them.
OASIS_PAUSE_SECONDS = float(os.getenv("OASIS_PAUSE_SECONDS", "5"))

# An hour counts as a price spike when it is at least SPIKE_MULTIPLIER times
# that hub's daily average AND at least SPIKE_FLOOR_USD. The floor stops a
# $12 hour from counting as a "spike" on a day that averaged $5.
SPIKE_MULTIPLIER = float(os.getenv("SPIKE_MULTIPLIER", "2.0"))
SPIKE_FLOOR_USD = float(os.getenv("SPIKE_FLOOR_USD", "75"))

# On-peak hours in the West: hour-ending 7 to 22, Monday to Saturday.
# (Simplified: this ignores NERC holidays.)
ON_PEAK_HOURS = range(7, 23)

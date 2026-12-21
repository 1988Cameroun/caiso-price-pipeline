"""
api.py - serves the cleaned prices over HTTP with FastAPI.

The dashboard reads from here, and later the AI agent will too. Nobody reads
the Parquet files directly, so there is one place to control what data goes
out and how.

Run:   uvicorn pricepipe.api:app --reload
Docs:  http://localhost:8000/docs   (FastAPI writes these for you)
"""

from datetime import date, timedelta
from enum import Enum
from typing import Annotated

import polars as pl
from fastapi import FastAPI, HTTPException, Query

from pricepipe import storage
from pricepipe.config import HUBS
from pricepipe.transform import flag_spikes

app = FastAPI(
    title="CAISO Day-Ahead Price API",
    description="Hourly day-ahead prices for CAISO trading hubs, from a Dagster + Polars pipeline.",
    version="1.0.0",
)

Hub = Enum("Hub", {name: name for name in HUBS.values()}, type=str)
MAX_RANGE_DAYS = 92
Hubs = Annotated[list[Hub] | None, Query(description="Leave empty for all hubs")]


def _dataset(name: str) -> pl.LazyFrame:
    frame = storage.scan(name)
    if frame is None:
        raise HTTPException(503, "No data loaded yet. Run the Dagster pipeline first.")
    return frame


def _range(start: date | None, end: date | None) -> tuple[date, date]:
    """Default to the last 7 days of available data; reject huge or backwards ranges."""
    if end is None:
        end = _dataset("daily").select(pl.col("operating_date").max()).collect().item()
    if start is None:
        start = end - timedelta(days=6)
    if start > end:
        raise HTTPException(422, "start must be on or before end")
    if (end - start).days >= MAX_RANGE_DAYS:
        raise HTTPException(422, f"Ask for at most {MAX_RANGE_DAYS} days at a time")
    return start, end


def _filter(frame: pl.LazyFrame, hubs: list[Hub] | None, start: date, end: date) -> pl.LazyFrame:
    frame = frame.filter(pl.col("operating_date").is_between(start, end))
    if hubs:
        frame = frame.filter(pl.col("hub").is_in([h.value for h in hubs]))
    return frame


def _records(df: pl.DataFrame) -> list[dict]:
    # Dates and datetimes become ISO text, which every JSON client understands.
    return df.with_columns(pl.selectors.temporal().cast(pl.String)).to_dicts()


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/hubs")
def hubs():
    return [{"hub": short, "caiso_node": node} for node, short in HUBS.items()]


@app.get("/coverage")
def coverage():
    """Which days are loaded."""
    days = _dataset("daily").select(
        pl.col("operating_date").min().alias("first_day"),
        pl.col("operating_date").max().alias("last_day"),
        pl.col("operating_date").n_unique().alias("days_loaded"),
    ).collect()
    return _records(days)[0]


@app.get("/prices")
def prices(
    hub: Hubs = None,
    start: date | None = None,
    end: date | None = None,
):
    """Hourly prices ($/MWh) with the energy, congestion and loss parts."""
    start, end = _range(start, end)
    rows = _filter(_dataset("clean"), hub, start, end).sort("hub", "interval_start_utc").collect()
    return _records(rows)


@app.get("/daily")
def daily(hub: Hubs = None, start: date | None = None, end: date | None = None):
    """Daily average, on/off-peak averages, spike and negative-price hours."""
    start, end = _range(start, end)
    rows = _filter(_dataset("daily"), hub, start, end).sort("operating_date", "hub").collect()
    return _records(rows)


@app.get("/spikes")
def spikes(hub: Hubs = None, start: date | None = None, end: date | None = None):
    """Hours flagged as price spikes, highest first."""
    start, end = _range(start, end)
    hourly = _filter(_dataset("clean"), hub, start, end).collect()
    rows = flag_spikes(hourly).filter(pl.col("is_spike")).drop("is_spike", "is_negative").sort("lmp", descending=True)
    return _records(rows)

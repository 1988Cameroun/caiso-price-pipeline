"""
transform.py - turns raw CAISO rows into clean prices and daily numbers.

Every function here is "pure": table in, table out, no network and no files.
That makes them fast to test and easy to reason about.
"""

from datetime import date

import polars as pl

from pricepipe.caiso import expected_hours
from pricepipe.config import (
    HUBS,
    MARKET_TZ,
    ON_PEAK_HOURS,
    SPIKE_FLOOR_USD,
    SPIKE_MULTIPLIER,
)

# CAISO splits each price into parts. LMP = energy + congestion + losses
# (+ a greenhouse-gas part at some nodes, which we keep in lmp only).
COMPONENTS = {"LMP": "lmp", "MCE": "energy", "MCC": "congestion", "MCL": "loss"}

CLEAN_SCHEMA = {
    "operating_date": pl.Date,
    "hour_ending": pl.Int32,
    "interval_start_utc": pl.Datetime("us", "UTC"),
    "interval_start_local": pl.Datetime("us", str(MARKET_TZ)),
    "hub": pl.String,
    "lmp": pl.Float64,
    "energy": pl.Float64,
    "congestion": pl.Float64,
    "loss": pl.Float64,
}


def clean_lmp(raw: pl.DataFrame) -> pl.DataFrame:
    """One row per hub per hour, with typed columns and the price split into parts."""
    long = (
        raw.filter(pl.col("LMP_TYPE").is_in(list(COMPONENTS)) & pl.col("NODE").is_in(list(HUBS)))
        .select(
            pl.col("OPR_DT").str.to_date("%Y-%m-%d").alias("operating_date"),
            pl.col("OPR_HR").cast(pl.Int32).alias("hour_ending"),
            pl.col("INTERVALSTARTTIME_GMT")
            .str.to_datetime("%Y-%m-%dT%H:%M:%S%z", time_unit="us")
            .dt.convert_time_zone("UTC")
            .alias("interval_start_utc"),
            pl.col("NODE").replace_strict(HUBS).alias("hub"),
            pl.col("LMP_TYPE").replace_strict(COMPONENTS).alias("component"),
            pl.col("MW").cast(pl.Float64).alias("price"),  # CAISO's column is named MW, but it holds $/MWh
        )
        .unique()  # CAISO occasionally repeats rows
    )
    if long.is_empty():
        return pl.DataFrame(schema=CLEAN_SCHEMA)

    # "Pivot": turn one row per component into one column per component.
    wide = long.pivot(
        on="component",
        index=["operating_date", "hour_ending", "interval_start_utc", "hub"],
        values="price",
        aggregate_function="first",
    )
    for column in COMPONENTS.values():
        if column not in wide.columns:
            wide = wide.with_columns(pl.lit(None, pl.Float64).alias(column))

    return (
        wide.with_columns(
            pl.col("interval_start_utc").dt.convert_time_zone(str(MARKET_TZ)).alias("interval_start_local")
        )
        .select(list(CLEAN_SCHEMA))
        .cast(CLEAN_SCHEMA)
        .sort("hub", "interval_start_utc")
    )


def quality_problems(clean: pl.DataFrame, day: date) -> list[str]:
    """
    Checks run before data is published. Any problem stops the pipeline,
    so traders never see a half-loaded or doubled-up day.
    """
    problems = []
    want = expected_hours(day)
    for hub in HUBS.values():
        rows = clean.filter(pl.col("hub") == hub)
        if rows.height != want:
            problems.append(f"{hub}: {rows.height} hours, expected {want}")
        if rows["lmp"].null_count():
            problems.append(f"{hub}: {rows['lmp'].null_count()} hours with no price")
    duplicates = clean.height - clean.unique(["hub", "interval_start_utc"]).height
    if duplicates:
        problems.append(f"{duplicates} duplicate hub-hours")
    off_day = clean.filter(pl.col("operating_date") != day).height
    if off_day:
        problems.append(f"{off_day} rows belong to a different operating day")
    return problems


def flag_spikes(clean: pl.DataFrame) -> pl.DataFrame:
    """Add is_spike and is_negative columns to the hourly prices."""
    daily_avg = pl.col("lmp").mean().over("hub", "operating_date")
    threshold = pl.max_horizontal(daily_avg * SPIKE_MULTIPLIER, pl.lit(SPIKE_FLOOR_USD))
    return clean.with_columns(
        (pl.col("lmp") >= threshold).alias("is_spike"),
        (pl.col("lmp") < 0).alias("is_negative"),
    )


def daily_summary(clean: pl.DataFrame) -> pl.DataFrame:
    """One row per hub per day: the numbers a trader looks at first."""
    flagged = flag_spikes(clean)
    # weekday(): Monday = 1 ... Sunday = 7. On-peak is Monday to Saturday.
    on_peak = pl.col("hour_ending").is_in(list(ON_PEAK_HOURS)) & (
        pl.col("operating_date").dt.weekday() <= 6
    )
    return (
        flagged.group_by("operating_date", "hub")
        .agg(
            pl.col("lmp").mean().round(2).alias("avg_lmp"),
            pl.col("lmp").filter(on_peak).mean().round(2).alias("on_peak_avg"),
            pl.col("lmp").filter(~on_peak).mean().round(2).alias("off_peak_avg"),
            pl.col("lmp").min().alias("min_lmp"),
            pl.col("lmp").max().alias("max_lmp"),
            pl.col("hour_ending").sort_by("lmp").last().alias("max_hour_ending"),
            pl.col("congestion").mean().round(2).alias("avg_congestion"),
            pl.col("is_spike").sum().cast(pl.Int32).alias("spike_hours"),
            pl.col("is_negative").sum().cast(pl.Int32).alias("negative_hours"),
        )
        .sort("operating_date", "hub")
    )

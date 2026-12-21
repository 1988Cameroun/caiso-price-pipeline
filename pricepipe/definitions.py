"""
definitions.py - the Dagster pipeline.

Dagster thinks in "assets": datasets you want to exist. Each asset says what
it depends on, and Dagster works out the order, records every run, and lets
you re-run any single day from its web page.

    raw_dam_lmp  ->  clean_dam_lmp  ->  daily_price_summary
"""

from datetime import date, datetime, timedelta

import dagster as dg

from pricepipe import caiso, storage, transform
from pricepipe.config import MARKET_TZ

# One partition per operating day. end_offset=1 adds tomorrow, because the
# day-ahead market publishes tomorrow's prices this afternoon.
daily_partitions = dg.DailyPartitionsDefinition(
    start_date="2026-01-01",
    timezone=str(MARKET_TZ),
    end_offset=1,
)


def _day(context: dg.AssetExecutionContext) -> date:
    return date.fromisoformat(context.partition_key)


@dg.asset(partitions_def=daily_partitions, group_name="caiso", kinds={"python", "parquet"})
def raw_dam_lmp(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Day-ahead prices for the trading hubs, stored exactly as CAISO sent them."""
    day = _day(context)
    raw = caiso.fetch_day_ahead_lmp(day)
    path = storage.write_day(raw, "raw", day)
    return dg.MaterializeResult(metadata={"rows": raw.height, "path": path})


@dg.asset(partitions_def=daily_partitions, group_name="caiso", deps=[raw_dam_lmp], kinds={"polars", "parquet"})
def clean_dam_lmp(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Typed hourly prices per hub. The run fails if the data doesn't pass its checks."""
    day = _day(context)
    clean = transform.clean_lmp(storage.read_day("raw", day))
    problems = transform.quality_problems(clean, day)
    if problems:
        # Failing loudly is the point: bad data never reaches the API.
        raise dg.Failure(description="Data quality checks failed", metadata={"problems": "\n".join(problems)})
    path = storage.write_day(clean, "clean", day)
    return dg.MaterializeResult(
        metadata={
            "rows": clean.height,
            "path": path,
            "preview": dg.MetadataValue.md(f"```\n{clean.head(6)}\n```"),
        }
    )


@dg.asset(partitions_def=daily_partitions, group_name="caiso", deps=[clean_dam_lmp], kinds={"polars", "parquet"})
def daily_price_summary(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Average, on/off-peak, spikes and negative-price hours per hub."""
    day = _day(context)
    summary = transform.daily_summary(storage.read_day("clean", day))
    path = storage.write_day(summary, "daily", day)
    return dg.MaterializeResult(
        metadata={
            "path": path,
            **{
                f"{row['hub']} avg $/MWh": float(row["avg_lmp"])
                for row in summary.iter_rows(named=True)
            },
        }
    )


dam_job = dg.define_asset_job(
    "dam_prices_job",
    selection=[raw_dam_lmp, clean_dam_lmp, daily_price_summary],
)


@dg.schedule(job=dam_job, cron_schedule="30 14 * * *", execution_timezone=str(MARKET_TZ))
def tomorrow_prices_schedule(context: dg.ScheduleEvaluationContext):
    """
    Runs at 2:30 pm Pacific, after CAISO usually publishes tomorrow's
    day-ahead prices. Day-ahead prices are set once a day, so running every
    hour would only download the same numbers again.
    """
    now = context.scheduled_execution_time or datetime.now(MARKET_TZ)
    tomorrow = (now.astimezone(MARKET_TZ) + timedelta(days=1)).date().isoformat()
    return dg.RunRequest(run_key=tomorrow, partition_key=tomorrow)


defs = dg.Definitions(
    assets=[raw_dam_lmp, clean_dam_lmp, daily_price_summary],
    jobs=[dam_job],
    schedules=[tomorrow_prices_schedule],
)

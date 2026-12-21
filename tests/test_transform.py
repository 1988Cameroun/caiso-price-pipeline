from datetime import date

import polars as pl

from pricepipe.caiso import parse_oasis_zip
from pricepipe.transform import clean_lmp, daily_summary, flag_spikes, quality_problems
from tests.conftest import make_oasis_zip

DAY = date(2026, 12, 18)  # a Friday


def clean_for(day=DAY, **kwargs):
    return clean_lmp(parse_oasis_zip(make_oasis_zip(day, **kwargs)))


def test_clean_is_one_row_per_hub_hour():
    clean = clean_for()
    assert clean.height == 3 * 24
    assert set(clean["hub"]) == {"NP15", "SP15", "ZP26"}
    assert clean.columns == [
        "operating_date", "hour_ending", "interval_start_utc", "interval_start_local",
        "hub", "lmp", "energy", "congestion", "loss",
    ]


def test_local_time_is_pacific():
    first = clean_for().filter(pl.col("hub") == "NP15").row(0, named=True)
    assert first["hour_ending"] == 1
    assert first["interval_start_local"].hour == 0  # hour-ending 1 starts at midnight


def test_clean_data_passes_quality_checks():
    assert quality_problems(clean_for(), DAY) == []


def test_daylight_saving_day_has_25_hours_and_passes():
    day = date(2026, 11, 1)
    clean = clean_for(day)
    assert clean.filter(pl.col("hub") == "NP15").height == 25
    assert quality_problems(clean, day) == []


def test_missing_hour_is_caught():
    clean = clean_for().filter(~((pl.col("hub") == "SP15") & (pl.col("hour_ending") == 5)))
    assert quality_problems(clean, DAY) == ["SP15: 23 hours, expected 24"]


def test_duplicates_from_caiso_are_removed():
    raw = parse_oasis_zip(make_oasis_zip(DAY))
    doubled = pl.concat([raw, raw])
    assert clean_lmp(doubled).height == 3 * 24


def test_spike_rule_uses_multiplier_and_floor():
    # NP15 averages about $30; one hour at $200 is a spike, $70 is not (below $75 floor).
    prices = [30.0] * 24
    prices[18] = 200.0
    prices[19] = 70.0
    clean = clean_for(prices={"TH_NP15_GEN-APND": prices})
    np15 = flag_spikes(clean).filter(pl.col("hub") == "NP15")
    assert np15.filter(pl.col("is_spike"))["hour_ending"].to_list() == [19]


def test_daily_summary_numbers():
    prices = [-5.0] * 3 + [40.0] * 21
    summary = daily_summary(clean_for(prices={"TH_NP15_GEN-APND": prices}))
    np15 = summary.filter(pl.col("hub") == "NP15").row(0, named=True)
    assert np15["negative_hours"] == 3
    assert np15["min_lmp"] == -5.0 and np15["max_lmp"] == 40.0
    assert np15["on_peak_avg"] == 40.0  # Friday, hours 7-22
    assert summary.height == 3

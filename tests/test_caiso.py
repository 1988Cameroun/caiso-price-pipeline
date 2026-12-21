import io
import zipfile
from datetime import date

import polars as pl
import pytest

from pricepipe.caiso import OasisError, expected_hours, operating_day_window, parse_oasis_zip
from tests.conftest import make_oasis_zip


def test_normal_day_is_24_hours_starting_8am_utc():
    start, _end = operating_day_window(date(2026, 12, 18))
    assert start.isoformat() == "2026-12-18T08:00:00+00:00"  # midnight Pacific in winter
    assert expected_hours(date(2026, 12, 18)) == 24


def test_daylight_saving_days():
    assert expected_hours(date(2026, 3, 8)) == 23   # clocks spring forward
    assert expected_hours(date(2026, 11, 1)) == 25  # clocks fall back


def test_parse_success_zip():
    raw = parse_oasis_zip(make_oasis_zip(date(2026, 12, 18)))
    assert raw.height == 3 * 24 * 4  # 3 hubs x 24 hours x 4 price parts
    assert raw["MW"].dtype == pl.String  # raw layer keeps everything as text


def test_parse_error_zip_raises():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as z:
        z.writestr("INVALID_REQUEST.xml", "<ERR_CODE>1000</ERR_CODE><ERR_DESC>No data returned</ERR_DESC>")
    with pytest.raises(OasisError, match="No data returned"):
        parse_oasis_zip(buffer.getvalue())

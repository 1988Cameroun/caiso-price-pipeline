"""
caiso.py - downloads day-ahead prices from CAISO's public API (OASIS).

OASIS answers every request with a ZIP file. If the request worked, the ZIP
holds a CSV. If it failed, the ZIP holds an XML error message instead, so we
always look inside before trusting the result.
"""

import io
import time
import zipfile
from datetime import date, datetime, timedelta
from datetime import time as dtime
from zoneinfo import ZoneInfo

import httpx
import polars as pl

from pricepipe.config import HUBS, MARKET_TZ, OASIS_PAUSE_SECONDS, OASIS_URL

UTC = ZoneInfo("UTC")


class OasisError(RuntimeError):
    """CAISO answered, but with an error instead of data."""


def operating_day_window(day: date) -> tuple[datetime, datetime]:
    """
    Midnight-to-midnight Pacific time for one operating day, in UTC.

    Daylight saving makes this 23 hours long in March and 25 in November.
    Getting this wrong is the classic bug in power-market data.
    """
    start = datetime.combine(day, dtime(0), tzinfo=MARKET_TZ)
    end = datetime.combine(day + timedelta(days=1), dtime(0), tzinfo=MARKET_TZ)
    return start.astimezone(UTC), end.astimezone(UTC)


def expected_hours(day: date) -> int:
    start, end = operating_day_window(day)
    return int((end - start).total_seconds() // 3600)


def _oasis_time(moment: datetime) -> str:
    return moment.strftime("%Y%m%dT%H:%M-0000")


def parse_oasis_zip(content: bytes) -> pl.DataFrame:
    """Turn OASIS's ZIP response into a table. Raises OasisError on an error reply."""
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        names = archive.namelist()
        csv_names = [n for n in names if n.lower().endswith(".csv")]
        if not csv_names:
            detail = archive.read(names[0]).decode("utf-8", "replace")[:500] if names else "empty ZIP"
            raise OasisError(f"OASIS returned no data: {detail}")
        # infer_schema=False keeps every column as text: the raw layer stores
        # exactly what CAISO sent, and typing happens later in transform.py.
        return pl.read_csv(archive.read(csv_names[0]), infer_schema=False)


def fetch_day_ahead_lmp(day: date, client: httpx.Client | None = None) -> pl.DataFrame:
    """Download one operating day of day-ahead hourly prices for every hub."""
    start, end = operating_day_window(day)
    own_client = client is None
    client = client or httpx.Client(timeout=60, follow_redirects=True)
    frames = []
    try:
        for i, node in enumerate(HUBS):
            if i:
                time.sleep(OASIS_PAUSE_SECONDS)  # be polite: OASIS rate-limits
            params = {
                "queryname": "PRC_LMP",          # locational marginal prices
                "market_run_id": "DAM",          # day-ahead market
                "version": "1",
                "node": node,
                "startdatetime": _oasis_time(start),
                "enddatetime": _oasis_time(end),
                "resultformat": "6",             # 6 = CSV inside the ZIP
            }
            frames.append(_get_with_retry(client, params))
    finally:
        if own_client:
            client.close()
    return pl.concat(frames, how="diagonal")


def _get_with_retry(client: httpx.Client, params: dict, attempts: int = 4) -> pl.DataFrame:
    """Retry rate limits and network hiccups, waiting longer each time."""
    for attempt in range(1, attempts + 1):
        try:
            response = client.get(OASIS_URL, params=params)
            if response.status_code == 429:
                raise httpx.HTTPStatusError("rate limited", request=response.request, response=response)
            response.raise_for_status()
            return parse_oasis_zip(response.content)
        except (httpx.TransportError, httpx.HTTPStatusError):
            if attempt == attempts:
                raise
            time.sleep(OASIS_PAUSE_SECONDS * 2**attempt)
    raise AssertionError("unreachable")

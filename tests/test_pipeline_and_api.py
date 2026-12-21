"""
End to end: run the real Dagster assets (with the CAISO download replaced by
sample data), then query the FastAPI service on what they wrote.
"""

from datetime import date

import dagster as dg
import pytest
from fastapi.testclient import TestClient

from pricepipe import caiso, definitions
from pricepipe.api import app
from tests.conftest import make_oasis_zip

DAYS = [date(2026, 12, 16), date(2026, 12, 17), date(2026, 12, 18)]


@pytest.fixture
def loaded(data_root, monkeypatch):
    monkeypatch.setattr(caiso, "fetch_day_ahead_lmp", lambda day: caiso.parse_oasis_zip(make_oasis_zip(day)))
    for day in DAYS:
        result = dg.materialize(
            [definitions.raw_dam_lmp, definitions.clean_dam_lmp, definitions.daily_price_summary],
            partition_key=day.isoformat(),
        )
        assert result.success
    return data_root


def test_definitions_load():
    assert definitions.defs.resolve_job_def("dam_prices_job")


def test_rerunning_a_day_does_not_duplicate(loaded):
    dg.materialize(
        [definitions.raw_dam_lmp, definitions.clean_dam_lmp, definitions.daily_price_summary],
        partition_key="2026-12-18",
    )
    rows = TestClient(app).get("/prices", params={"start": "2026-12-18", "end": "2026-12-18"}).json()
    assert len(rows) == 3 * 24


def test_bad_data_fails_the_run(data_root, monkeypatch):
    # CAISO sends only two of the three hubs: the clean step must refuse it.
    monkeypatch.setattr(
        caiso, "fetch_day_ahead_lmp",
        lambda day: caiso.parse_oasis_zip(make_oasis_zip(day, nodes=["TH_NP15_GEN-APND", "TH_SP15_GEN-APND"])),
    )
    result = dg.materialize(
        [definitions.raw_dam_lmp, definitions.clean_dam_lmp, definitions.daily_price_summary],
        partition_key="2026-12-18",
        raise_on_error=False,
    )
    assert not result.success


def test_api_before_any_data(data_root):
    assert TestClient(app).get("/daily").status_code == 503


def test_api_endpoints(loaded):
    api = TestClient(app)
    assert api.get("/health").json() == {"status": "ok"}
    assert api.get("/coverage").json() == {"first_day": "2026-12-16", "last_day": "2026-12-18", "days_loaded": 3}

    daily = api.get("/daily").json()  # defaults to the latest week
    assert len(daily) == 9 and {"avg_lmp", "spike_hours", "negative_hours"} <= daily[0].keys()

    np15 = api.get("/prices", params={"hub": "NP15", "start": "2026-12-18", "end": "2026-12-18"}).json()
    assert len(np15) == 24 and np15[0]["interval_start_local"].startswith("2026-12-18 00:00")

    spikes = api.get("/spikes", params={"hub": ["NP15", "SP15"]}).json()
    assert spikes and spikes[0]["lmp"] >= spikes[-1]["lmp"]


def test_api_rejects_bad_requests(loaded):
    api = TestClient(app)
    assert api.get("/prices", params={"hub": "MARS"}).status_code == 422
    assert api.get("/prices", params={"start": "2026-12-18", "end": "2026-12-01"}).status_code == 422
    assert api.get("/prices", params={"start": "2026-01-01", "end": "2026-12-18"}).status_code == 422

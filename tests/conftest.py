"""
Shared test helpers. make_oasis_zip() builds a fake CAISO reply in the same
format OASIS sends (a ZIP holding a CSV), so tests never touch the network.
"""

import io
import zipfile
from datetime import date, timedelta

import pytest

from pricepipe import config
from pricepipe.caiso import operating_day_window

COLUMNS = [
    "INTERVALSTARTTIME_GMT", "INTERVALENDTIME_GMT", "OPR_DT", "OPR_HR", "NODE_ID_XML",
    "NODE_ID", "NODE", "MARKET_RUN_ID", "LMP_TYPE", "XML_DATA_ITEM", "PNODE_RESMRID",
    "GRP_TYPE", "POS", "MW", "GROUP",
]


def hourly_prices(hours: int, base: float) -> list[float]:
    """A believable daily shape: cheap at midday (solar), expensive at sunset."""
    shape = [32, 30, 29, 28, 29, 33, 38, 36, 25, 12, 4, -3, -6, -2, 6, 18, 45, 92, 120, 85, 60, 48, 40, 35, 33]
    return [round(base + shape[h % len(shape)], 2) for h in range(hours)]


def make_oasis_csv(day: date, nodes=None, prices=None) -> str:
    nodes = nodes or list(config.HUBS)
    start, end = operating_day_window(day)
    hours = int((end - start).total_seconds() // 3600)
    lines = [",".join(COLUMNS)]
    for n, node in enumerate(nodes):
        lmps = prices[node] if prices and node in prices else hourly_prices(hours, base=n * 3)
        for h in range(hours):
            t0 = start + timedelta(hours=h)
            t1 = t0 + timedelta(hours=1)
            lmp = lmps[h]
            parts = {"LMP": lmp, "MCE": round(lmp * 0.9, 5), "MCC": round(lmp * 0.07, 5), "MCL": round(lmp * 0.03, 5)}
            for lmp_type, value in parts.items():
                lines.append(",".join([
                    t0.strftime("%Y-%m-%dT%H:%M:%S-00:00"), t1.strftime("%Y-%m-%dT%H:%M:%S-00:00"),
                    day.isoformat(), str(h + 1), node, node, node, "DAM", lmp_type,
                    f"LMP_{lmp_type}_PRC", node, "ALL", "1", str(value), "1",
                ]))
    return "\n".join(lines) + "\n"


def make_oasis_zip(day: date, **kwargs) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as z:
        z.writestr(f"{day:%Y%m%d}_DAM_LMP_GRP_N_N_v1_csv.csv", make_oasis_csv(day, **kwargs))
    return buffer.getvalue()


@pytest.fixture
def data_root(tmp_path, monkeypatch):
    """Point the pipeline at an empty temporary folder for each test."""
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path / "data"))
    return tmp_path / "data"

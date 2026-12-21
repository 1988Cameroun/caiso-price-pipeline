"""
storage.py - reads and writes Parquet, on disk or in S3.

Layout (one folder per dataset, one file per operating day):

    <root>/raw/dam_lmp/date=2026-12-18/part.parquet      exactly what CAISO sent
    <root>/clean/dam_lmp/date=2026-12-18/part.parquet    typed, checked, one row per hub-hour
    <root>/daily/dam_summary/date=2026-12-18/part.parquet  daily numbers per hub

One file per day means a re-run simply overwrites that day's file. Running
the same day twice can never create duplicates ("idempotent").
"""

from datetime import date

import fsspec
import polars as pl

from pricepipe import config

DATASETS = {
    "raw": "raw/dam_lmp",
    "clean": "clean/dam_lmp",
    "daily": "daily/dam_summary",
}


def _root() -> str:
    return config.DATA_ROOT


def day_path(dataset: str, day: date) -> str:
    return f"{_root()}/{DATASETS[dataset]}/date={day.isoformat()}/part.parquet"


def write_day(df: pl.DataFrame, dataset: str, day: date) -> str:
    path = day_path(dataset, day)
    fs, fs_path = fsspec.core.url_to_fs(path)
    fs.makedirs(fs_path.rsplit("/", 1)[0], exist_ok=True)
    # Write to a temporary name first, then move it into place, so a reader
    # never sees a half-written file.
    tmp = fs_path + ".tmp"
    with fs.open(tmp, "wb") as f:
        df.write_parquet(f, compression="zstd")
    fs.mv(tmp, fs_path)
    return path


def read_day(dataset: str, day: date) -> pl.DataFrame:
    path = day_path(dataset, day)
    fs, fs_path = fsspec.core.url_to_fs(path)
    with fs.open(fs_path, "rb") as f:
        return pl.read_parquet(f)


def scan(dataset: str) -> pl.LazyFrame | None:
    """
    A lazy view over every day of a dataset. Nothing is read until .collect(),
    and Polars only reads the columns and rows the query needs: the main
    reason analysts store prices as Parquet rather than CSV.
    """
    pattern = f"{_root()}/{DATASETS[dataset]}/date=*/part.parquet"
    fs, fs_pattern = fsspec.core.url_to_fs(pattern)
    if not fs.glob(fs_pattern):
        return None
    return pl.scan_parquet(pattern, hive_partitioning=False)

# CAISO day-ahead price pipeline

<img width="1920" height="1080" alt="Screenshot (1884)" src="https://github.com/user-attachments/assets/ee69967b-4e7b-4746-a9ac-bdbf2c455ee3" />


Downloads day-ahead electricity prices for California's three trading hubs, checks them, stores them as Parquet, and serves them through an API and a dashboard.

```
CAISO OASIS API
      │  every day at 2:30 pm Pacific (Dagster schedule)
      ▼
raw_dam_lmp ──► clean_dam_lmp ──► daily_price_summary        Dagster assets, one partition per operating day
   (as sent)     (typed + checked)   (averages, spikes)
      │               │                    │
      └──────── Parquet files: local folder or S3 ─────────┘
                              │
                        FastAPI service  ──►  Streamlit dashboard
                     /prices /daily /spikes
```

**Hubs:** NP15 (Northern California), SP15 (Southern California), ZP26 (Central California)
**Market:** day-ahead market (DAM), hourly locational marginal prices (LMP), split into energy, congestion and loss parts

## Design decisions

- **One partition per operating day.** Each day is a separate file, so re-running a day overwrites it and can't create duplicates. Backfilling a month is one click in Dagster.
- **Operating days are in Pacific time.** Daylight saving makes one day a year 23 hours long and one 25 hours long. The pipeline expects that and tests both.
- **Bad data stops the pipeline.** Before publishing, each day must have every hour for every hub, no missing prices and no duplicates. If not, the run fails and the API keeps serving the last good data.
- **Raw data is kept exactly as received.** If a cleaning rule changes, every day can be rebuilt without downloading it again.
- **Parquet instead of CSV.** It is compressed, typed and columnar, so a query that needs two columns reads only those two.
- **Writes are atomic.** Files are written under a temporary name and then moved into place, so readers never see half a file.
- **Daily schedule, not hourly.** Day-ahead prices are set once a day; polling every hour would download the same numbers again.
- **The API is the only reader.** The dashboard (and later an AI agent) go through FastAPI, which validates every request and limits how much data one call can return.
- **Polite to CAISO.** Requests are spaced out and retried with increasing waits, since OASIS limits how often one caller can ask.

## Run it

Python 3.11 or newer.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env            # optional: change settings
pytest -q                       # 18 tests, no network needed
```

**1. Load prices with Dagster**

```bash
dagster dev                     # opens http://localhost:3000
```

In Dagster, open **Assets**, select all three, click **Materialize**, and pick some recent days. To load from the command line instead:

```bash
dagster asset materialize -m pricepipe.definitions --select '*' --partition 2026-12-18
```

**2. Start the API**

```bash
uvicorn pricepipe.api:app --reload  # docs at http://localhost:8000/docs
```

**3. Start the dashboard**

```bash
streamlit run dashboard/app.py      # opens http://localhost:8501
```

### Store in S3 instead

```bash
aws sso login                       # or aws configure; no keys in .env
export PRICE_DATA_ROOT=s3://your-bucket/caiso
```

## API

| Endpoint | Returns |
|---|---|
| `GET /prices?hub=NP15&start=2026-12-01&end=2026-12-07` | Hourly prices with energy, congestion and loss parts |
| `GET /daily?hub=SP15` | Daily average, on-peak and off-peak averages, min/max, spike and negative-price hours |
| `GET /spikes` | Hours flagged as spikes, highest first |
| `GET /coverage` | First and last day loaded |
| `GET /hubs`, `GET /health` | Hub list, health check |

Dates default to the latest 7 days loaded. Requests are limited to 92 days.

**Spike rule:** an hour is a spike when its price is at least 2× that hub's average for the day and at least $75/MWh (both configurable).
**On-peak:** hours ending 7–22, Monday to Saturday (holidays not excluded).

## Project layout

```
pricepipe/
  config.py       settings: hubs, time zone, storage location, spike rule
  caiso.py        download from CAISO OASIS, handle errors and rate limits
  transform.py    clean, quality checks, spikes, daily summary (pure functions)
  storage.py      Parquet read/write, local or S3
  definitions.py  Dagster assets, partitions and schedule
  api.py          FastAPI service
dashboard/app.py  Streamlit dashboard
tests/            unit tests and an end-to-end run on sample data
```

## Next

- An AI agent that answers questions like "when did SP15 spike this week?" using only this API, with every tool call logged
- Real-time market prices (15-minute and 5-minute intervals)
- Docker Compose for the three services

Data: [CAISO OASIS](http://oasis.caiso.com). Prices are in $/MWh.

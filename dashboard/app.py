"""
app.py - Streamlit dashboard. It only talks to the FastAPI service.

Run:  streamlit run dashboard/app.py
"""

import os
from datetime import date, timedelta

import httpx
import polars as pl
import streamlit as st

API_URL = os.getenv("PRICE_API_URL", "http://localhost:8000")

st.set_page_config(page_title="CAISO day-ahead prices", layout="wide")
st.title("CAISO day-ahead prices")


@st.cache_data(ttl=300)  # reuse answers for 5 minutes instead of calling the API on every click
def get(path: str, **params) -> list | dict:
    response = httpx.get(f"{API_URL}{path}", params=params, timeout=30)
    response.raise_for_status()
    return response.json()


try:
    coverage = get("/coverage")
    hub_names = [h["hub"] for h in get("/hubs")]
except httpx.HTTPError as error:
    st.error(f"Can't load data from the API at {API_URL}: {error}")
    st.stop()

last_day = date.fromisoformat(coverage["last_day"])
first_day = date.fromisoformat(coverage["first_day"])

with st.sidebar:
    hubs = st.multiselect("Hubs", hub_names, default=hub_names)
    picked = st.date_input(
        "Operating days",
        value=(max(first_day, last_day - timedelta(days=6)), last_day),
        min_value=first_day,
        max_value=last_day,
    )
    st.caption(f"{coverage['days_loaded']} days loaded, {first_day} to {last_day}")

if not hubs or not isinstance(picked, tuple) or len(picked) != 2:
    st.info("Pick at least one hub and a start and end day.")
    st.stop()

params = {"hub": hubs, "start": picked[0].isoformat(), "end": picked[1].isoformat()}
hourly = pl.DataFrame(get("/prices", **params))
daily = pl.DataFrame(get("/daily", **params))
spikes = pl.DataFrame(get("/spikes", **params))

if hourly.is_empty():
    st.warning("No prices for that selection.")
    st.stop()

top = hourly.sort("lmp", descending=True).row(0, named=True)
a, b, c, d = st.columns(4)
a.metric("Average price", f"${hourly['lmp'].mean():,.2f}/MWh")
b.metric("Highest hour", f"${top['lmp']:,.2f}", f"{top['hub']}, {top['interval_start_local'][:16]}", delta_color="off")
c.metric("Spike hours", int(daily["spike_hours"].sum()))
d.metric("Negative-price hours", int(daily["negative_hours"].sum()))

st.subheader("Hourly price by hub ($/MWh)")
chart = (
    hourly.with_columns(pl.col("interval_start_local").str.slice(0, 16).alias("hour"))
    .pivot(on="hub", index="hour", values="lmp", aggregate_function="first")
    .sort("hour")
)
st.line_chart(chart.to_pandas().set_index("hour"))

left, right = st.columns(2)
with left:
    st.subheader("Daily summary")
    st.dataframe(daily, hide_index=True, use_container_width=True)
with right:
    st.subheader("Spike hours")
    if spikes.is_empty():
        st.write("No spikes in this range.")
    else:
        st.dataframe(
            spikes.select("operating_date", "hour_ending", "hub", "lmp", "congestion"),
            hide_index=True,
            use_container_width=True,
        )

st.caption("Source: CAISO OASIS, day-ahead market (DAM) LMPs at trading hubs.")

from pathlib import Path
import sys

import pandas as pd
import plotly.express as px
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
DATA = ROOT / "data" / "gold"
st.set_page_config(page_title="FleetPulse", page_icon="🚚", layout="wide")
st.title("FleetPulse | Fleet operations")
st.caption("Local batch analytics for the 2022–2024 fleet dataset")

trips_path = DATA / "fact_trips.parquet"
alerts_path = DATA / "fuel_anomalies.parquet"
risk_path = DATA / "maintenance_risk.parquet"
cost_path = DATA / "cost_per_mile.parquet"
if not trips_path.exists():
    st.info("Run `python scripts/run_pipeline.py` to build the analytics layers.")
    st.stop()
trips = pd.read_parquet(trips_path)
alerts = pd.read_parquet(alerts_path) if alerts_path.exists() else pd.DataFrame()
risk = pd.read_parquet(risk_path) if risk_path.exists() else pd.DataFrame()
cost = pd.read_parquet(cost_path) if cost_path.exists() else pd.DataFrame()
fleet_cpm = float(cost.observed_cost.sum() / cost.total_miles.sum()) if not cost.empty and cost.total_miles.sum() else 0
cols = st.columns(5)
cols[0].metric("Trips", f"{len(trips):,}")
cols[1].metric("Miles", f"{trips.actual_distance_miles.sum():,.0f}")
cols[2].metric("Fuel alerts", f"{len(alerts):,}")
cols[3].metric("High MRI trucks", f"{risk.dispatch_blocked.sum():,}" if not risk.empty else "0")
cols[4].metric("Fuel + maintenance / mile", f"${fleet_cpm:,.2f}")
left, right = st.columns(2)
if "dispatch_date" in trips:
    trips["dispatch_date"] = pd.to_datetime(trips["dispatch_date"], errors="coerce")
    by_month = trips.dropna(subset=["dispatch_date"]).assign(month=lambda df: df.dispatch_date.dt.to_period("M").astype(str)).groupby("month", as_index=False).agg(trips=("trip_id", "count"), miles=("actual_distance_miles", "sum"))
    left.plotly_chart(px.line(by_month, x="month", y="trips", title="Trips by month"), use_container_width=True)
if not risk.empty:
    right.plotly_chart(px.histogram(risk, x="mri_score", color="dispatch_blocked", title="Truck maintenance risk index"), use_container_width=True)
if not cost.empty:
    st.plotly_chart(px.bar(cost.sort_values("cost_per_mile", ascending=False).head(20), x="truck_id", y="cost_per_mile", title="Top 20 trucks by observed fuel and maintenance cost per mile"), use_container_width=True)
st.subheader("Fuel anomaly queue")
st.dataframe(alerts.head(500), use_container_width=True)
st.subheader("Maintenance risk by truck")
st.dataframe(risk.sort_values("mri_score", ascending=False), use_container_width=True)

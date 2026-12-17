"""Business rules shared by the pipeline and the dashboard."""
from __future__ import annotations

import pandas as pd


def maintenance_risk(miles_since_pm: float, unscheduled_repairs_90d: int, idle_ratio: float) -> float:
    """Apply the challenge MRI formula, with bounded idle ratio."""
    return 0.40 * (max(miles_since_pm, 0) / 15_000) + 0.35 * (max(unscheduled_repairs_90d, 0) / 3) + 0.25 * min(max(idle_ratio, 0), 1)


def fuel_alerts(fuel: pd.DataFrame, trips: pd.DataFrame, trucks: pd.DataFrame) -> pd.DataFrame:
    """Flag low trip MPG, over-capacity refuels and suspect odometer changes."""
    f = fuel.copy()
    t = trips[["trip_id", "actual_distance_miles", "fuel_gallons_used"]].drop_duplicates("trip_id")
    f = f.merge(t, on="trip_id", how="left").merge(trucks[["truck_id", "tank_capacity_gallons"]], on="truck_id", how="left")
    f["trip_mpg"] = f["actual_distance_miles"] / f["fuel_gallons_used"].where(f["fuel_gallons_used"] > 0)
    sort_columns = [c for c in ("truck_id", "purchase_date", "fuel_purchase_id") if c in f.columns]
    if sort_columns:
        f = f.sort_values(sort_columns)
    f["odometer_delta"] = f.groupby("truck_id")["odometer_reading"].diff() if "odometer_reading" in f else pd.NA
    f["alert_reason"] = ""
    f.loc[f["trip_mpg"].lt(5.2), "alert_reason"] += "LOW_MPG;"
    f.loc[f["gallons"].gt(f["tank_capacity_gallons"].fillna(300)), "alert_reason"] += "OVER_TANK_CAPACITY;"
    if "odometer_reading" in f:
        f.loc[f["odometer_delta"].lt(0) | f["odometer_delta"].gt(1500), "alert_reason"] += "ODOMETER_JUMP;"
    return f.loc[f["alert_reason"].ne("")].copy()


def build_mri(trucks: pd.DataFrame, maintenance: pd.DataFrame, utilization: pd.DataFrame) -> pd.DataFrame:
    """Calculate truck maintenance risk from available history and latest monthly utilization."""
    if utilization.empty:
        latest = pd.DataFrame(columns=["truck_id", "total_miles", "downtime_hours"])
    else:
        latest = utilization.sort_values("month").groupby("truck_id", as_index=False).tail(1)
    pm = maintenance[maintenance["maintenance_type"].astype(str).str.contains("prevent|scheduled|pm", case=False, na=False)].copy()
    all_maintenance = maintenance.copy()
    rows = []
    for truck in trucks.itertuples(index=False):
        history = all_maintenance[all_maintenance.truck_id.eq(truck.truck_id)]
        pm_dates = pm[pm.truck_id.eq(truck.truck_id)]["maintenance_date"]
        # The source does not contain daily odometer readings; use cumulative available monthly mileage as proxy.
        miles = float(latest.loc[latest.truck_id.eq(truck.truck_id), "total_miles"].iloc[0]) if not latest.loc[latest.truck_id.eq(truck.truck_id)].empty else 0.0
        latest_source_date = all_maintenance["maintenance_date"].max() if not all_maintenance.empty else pd.Timestamp("today")
        recent = history[history["maintenance_date"].ge(latest_source_date - pd.Timedelta(days=90))]
        repairs = int((~recent["maintenance_type"].astype(str).str.contains("prevent|scheduled|pm", case=False, na=False)).sum())
        util = latest[latest.truck_id.eq(truck.truck_id)]
        idle = float(util["idle_time_hours"].iloc[0] / (util["actual_duration_hours"].iloc[0] + 1e-9)) if {"idle_time_hours", "actual_duration_hours"}.issubset(util.columns) and not util.empty else 0.0
        rows.append({"truck_id": truck.truck_id, "miles_since_last_pm_proxy": miles, "unscheduled_repairs_90d": repairs, "idle_ratio_proxy": idle,
                     "mri_score": maintenance_risk(miles, repairs, idle), "dispatch_blocked": maintenance_risk(miles, repairs, idle) >= 1.0,
                     "last_pm_date": pm_dates.max() if not pm_dates.empty else pd.NaT})
    return pd.DataFrame(rows)


def build_cost_per_mile(trips: pd.DataFrame, fuel: pd.DataFrame, maintenance: pd.DataFrame) -> pd.DataFrame:
    """Summarize observed fuel plus maintenance spend per completed mile by truck."""
    miles = trips.groupby("truck_id", as_index=False).agg(total_miles=("actual_distance_miles", "sum"))
    fuel_cost = fuel.groupby("truck_id", as_index=False).agg(fuel_cost=("total_cost", "sum")) if not fuel.empty else pd.DataFrame(columns=["truck_id", "fuel_cost"])
    maintenance_cost = maintenance.groupby("truck_id", as_index=False).agg(maintenance_cost=("total_cost", "sum")) if not maintenance.empty else pd.DataFrame(columns=["truck_id", "maintenance_cost"])
    result = miles.merge(fuel_cost, how="left", on="truck_id").merge(maintenance_cost, how="left", on="truck_id")
    result[["fuel_cost", "maintenance_cost"]] = result[["fuel_cost", "maintenance_cost"]].fillna(0)
    result["observed_cost"] = result.fuel_cost + result.maintenance_cost
    result["cost_per_mile"] = result.observed_cost / result.total_miles.where(result.total_miles > 0)
    return result

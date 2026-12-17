import pandas as pd

from fleetpulse.analytics import build_cost_per_mile, fuel_alerts, maintenance_risk
from fleetpulse.ai import validate_readonly_sql


def test_mri_formula_and_dispatch_threshold():
    assert maintenance_risk(15000, 3, 1.0) == 1.0
    assert maintenance_risk(15000, 3, 1.0) >= 1.0


def test_fuel_alerts_flags_low_mpg_and_capacity():
    fuel = pd.DataFrame([{"trip_id": "t1", "truck_id": "x", "purchase_date": "2024-01-01", "gallons": 320}])
    trips = pd.DataFrame([{"trip_id": "t1", "actual_distance_miles": 500, "fuel_gallons_used": 100}])
    trucks = pd.DataFrame([{"truck_id": "x", "tank_capacity_gallons": 300}])
    alerts = fuel_alerts(fuel, trips, trucks)
    assert len(alerts) == 1
    assert "OVER_TANK_CAPACITY" in alerts.iloc[0].alert_reason
    assert "LOW_MPG" in alerts.iloc[0].alert_reason


def test_sql_guard_restricts_to_readonly_gold():
    assert "gold_fact_trips" in validate_readonly_sql("SELECT count(*) FROM gold_fact_trips")
    for unsafe in ("DELETE FROM gold_fact_trips", "SELECT * FROM trucks", "SELECT 1; SELECT 2"):
        try:
            validate_readonly_sql(unsafe)
        except ValueError:
            continue
        raise AssertionError(f"Unsafe SQL unexpectedly passed: {unsafe}")


def test_cost_per_mile_combines_fuel_and_maintenance():
    trips = pd.DataFrame([{"truck_id": "x", "actual_distance_miles": 100}])
    fuel = pd.DataFrame([{"truck_id": "x", "total_cost": 200}])
    maintenance = pd.DataFrame([{"truck_id": "x", "total_cost": 50}])
    result = build_cost_per_mile(trips, fuel, maintenance)
    assert result.iloc[0].cost_per_mile == 2.5

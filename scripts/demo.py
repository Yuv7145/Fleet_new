"""Run an end-to-end FleetPulse demo and verify stable outputs across reruns."""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from fleetpulse.analytics import fuel_alerts, maintenance_risk
from fleetpulse.pipeline import DATA, run_pipeline
from fleetpulse.ai import validate_readonly_sql


def check(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)
    print(f"[PASS] {message}")


def frame_digest(path: Path, sort_key: str | None = None) -> str:
    frame = pd.read_parquet(path)
    ignored = [column for column in frame if column.startswith("_")]
    frame = frame.drop(columns=ignored)
    if sort_key and sort_key in frame:
        frame = frame.sort_values(sort_key).reset_index(drop=True)
    payload = pd.util.hash_pandas_object(frame, index=False).values.tobytes()
    return hashlib.sha256(payload).hexdigest()


def verify_business_rules() -> None:
    check(abs(maintenance_risk(15_000, 3, 1.0) - 1.0) < 1e-9, "MRI formula reaches the service-required threshold")
    sample_fuel = pd.DataFrame([{"trip_id": "demo-trip", "truck_id": "demo-truck", "purchase_date": "2024-01-01", "gallons": 320}])
    sample_trip = pd.DataFrame([{"trip_id": "demo-trip", "actual_distance_miles": 500, "fuel_gallons_used": 100}])
    sample_truck = pd.DataFrame([{"truck_id": "demo-truck", "tank_capacity_gallons": 300}])
    alerts = fuel_alerts(sample_fuel, sample_trip, sample_truck)
    check(len(alerts) == 1 and "LOW_MPG" in alerts.iloc[0].alert_reason and "OVER_TANK_CAPACITY" in alerts.iloc[0].alert_reason,
          "fuel rule flags low MPG and a 320 gallon fill against 300 gallon capacity")
    check(validate_readonly_sql("SELECT count(*) FROM gold_fact_trips").startswith("SELECT"), "read-only Gold SQL is accepted")
    try:
        validate_readonly_sql("DELETE FROM gold_fact_trips")
    except ValueError:
        print("[PASS] write SQL is rejected by the SQL safety guard")
    else:
        raise AssertionError("SQL safety guard accepted a DELETE")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--single-run", action="store_true", help="skip the second run used to demonstrate idempotency")
    args = parser.parse_args()

    print("FleetPulse demo: running the supplied historical fleet data through Bronze, Silver, and Gold")
    first = run_pipeline()
    check(first["status"] == "success", f"pipeline run completed ({first.get('duration_seconds')}s)")
    first_quality = {entry["table"]: entry for entry in first["quality"]}
    check(sum(entry["source_rows"] for entry in first["tables"].values()) == 549_706, "all 549,706 source records were ingested")
    check(first_quality["trips"]["rows_out"] == 80_458 and first_quality["fuel_purchases"]["rows_out"] == 188_668,
          "Silver kept valid trip and fuel rows and routed broken references to the DLQ")
    check(first["gold"]["fuel_alerts"] > 0 and first["gold"]["high_risk_trucks"] > 0, "Gold produced fuel alerts and maintenance risk flags")

    scd = pd.read_parquet(DATA / "gold" / "dim_truck_scd2.parquet")
    check(len(scd) == 120 and scd["truck_id"].nunique() == 120 and scd["is_current"].sum() == 120,
          "truck SCD output has one current row per supplied truck")
    dlq_counts = {path.stem: len(pd.read_parquet(path)) for path in (DATA / "dlq").glob("*.parquet")}
    check(dlq_counts.get("trips") == 4_952 and dlq_counts.get("fuel_purchases") == 7_774,
          "DLQ contains the expected invalid trip and fuel records")
    verify_business_rules()

    if not args.single_run:
        print("\nRerunning unchanged source data to demonstrate idempotency...")
        first_signatures = {name: frame_digest(DATA / "gold" / file, key) for name, file, key in [
            ("trips", "fact_trips.parquet", "trip_id"),
            ("fuel_alerts", "fuel_anomalies.parquet", "fuel_purchase_id"),
            ("cost", "cost_per_mile.parquet", "truck_id"),
            ("truck_dimension", "dim_truck_scd2.parquet", "truck_id"),
        ]}
        second = run_pipeline()
        check(second["status"] == "success", "second pipeline run completed")
        second_signatures = {name: frame_digest(DATA / "gold" / file, key) for name, file, key in [
            ("trips", "fact_trips.parquet", "trip_id"),
            ("fuel_alerts", "fuel_anomalies.parquet", "fuel_purchase_id"),
            ("cost", "cost_per_mile.parquet", "truck_id"),
            ("truck_dimension", "dim_truck_scd2.parquet", "truck_id"),
        ]}
        check(first_signatures == second_signatures, "Gold outputs are unchanged across identical source reruns")
        rerun_dlq = {path.stem: len(pd.read_parquet(path)) for path in (DATA / "dlq").glob("*.parquet")}
        check(rerun_dlq == dlq_counts, "DLQ record counts stay stable across reruns")

    report = json.loads((DATA / "reports" / "latest.json").read_text(encoding="utf-8"))
    print("\nDemo complete")
    print(f"Latest run: {report['run_id']} ({report['duration_seconds']} seconds)")
    print(f"Gold summary: {json.dumps(report.get('gold', {}), sort_keys=True)}")
    print(f"Detailed report: {DATA / 'reports' / 'latest.json'}")
    print("Start dashboard with: streamlit run dashboard/app.py")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

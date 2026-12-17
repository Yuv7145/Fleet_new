"""Idempotent local batch pipeline for FleetPulse."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

from .analytics import build_cost_per_mile, build_mri, fuel_alerts

ROOT = Path(__file__).resolve().parents[2]
RAW = Path(os.getenv("FLEETPULSE_RAW", ROOT / "data/raw"))
DATA = Path(os.getenv("FLEETPULSE_DATA", ROOT / "data"))
TABLES = ["customers", "delivery_events", "driver_monthly_metrics", "drivers", "facilities", "fuel_purchases", "loads", "maintenance_records", "routes", "safety_incidents", "trailers", "trips", "truck_utilization_metrics", "trucks"]
LOG = logging.getLogger("fleetpulse")


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def run_pipeline() -> dict:
    run_id = str(uuid.uuid4())
    started = datetime.now(timezone.utc).isoformat()
    start = time.perf_counter()
    result = {"run_id": run_id, "started_at": started, "status": "running", "tables": {}, "quality": [], "errors": []}
    for layer in ("bronze", "silver", "gold", "dlq", "reports", "metadata"):
        (DATA / layer).mkdir(parents=True, exist_ok=True)
    # DLQ represents the latest evaluated source batch; clearing avoids duplicate quarantine rows on reruns.
    for prior_dlq in (DATA / "dlq").glob("*.parquet"):
        prior_dlq.unlink()
    try:
        tables: dict[str, pd.DataFrame] = {}
        for name in TABLES:
            source = RAW / f"{name}.csv"
            if not source.exists():
                continue
            checksum = sha256(source)
            frame = pd.read_csv(source, low_memory=False)
            frame["_source_file"] = source.name
            frame["_source_sha256"] = checksum
            frame["_ingested_at"] = started
            frame["_batch_id"] = run_id
            tables[name] = frame
            bronze = DATA / "bronze" / f"{name}.parquet"
            # Bronze snapshots are replaced only when the source checksum changes.
            previous = DATA / "metadata" / f"{name}.sha256"
            if not bronze.exists() or not previous.exists() or previous.read_text().strip() != checksum:
                frame.to_parquet(bronze, index=False)
                previous.write_text(checksum)
            result["tables"][name] = {"source_rows": len(frame), "sha256": checksum}

        # Preserve clean source tables, while sending missing required business keys to the DLQ.
        silver: dict[str, pd.DataFrame] = {}
        key_columns = {"trucks": "truck_id", "drivers": "driver_id", "trips": "trip_id", "fuel_purchases": "fuel_purchase_id", "maintenance_records": "maintenance_id", "loads": "load_id", "routes": "route_id", "facilities": "facility_id", "trailers": "trailer_id"}
        foreign_keys = {
            "trips": {"truck_id": "trucks", "driver_id": "drivers", "trailer_id": "trailers", "load_id": "loads"},
            "fuel_purchases": {"truck_id": "trucks", "driver_id": "drivers", "trip_id": "trips"},
            "maintenance_records": {"truck_id": "trucks"},
            "loads": {"customer_id": "customers", "route_id": "routes"},
        }
        for name, frame in tables.items():
            key = key_columns.get(name)
            clean = frame.copy()
            for column in clean.columns:
                if column.endswith("_date") or column.endswith("_datetime") or column in {"dispatch_date", "month"}:
                    clean[column] = pd.to_datetime(clean[column], errors="coerce")
            bad = pd.DataFrame()
            if key and key in clean:
                bad = clean[clean[key].isna()].copy()
                clean = clean[clean[key].notna()].drop_duplicates(subset=[key], keep="last")
            if not bad.empty:
                bad["_source_table"] = name
                bad["_error_reason"] = f"missing required key {key}"
                bad["_processed_at"] = started
                dlqfile = DATA / "dlq" / f"{name}.parquet"
                bad.to_parquet(dlqfile, index=False)
            rejected_keys = 0
            for fk, target in foreign_keys.get(name, {}).items():
                if fk not in clean or target not in tables:
                    continue
                normalize = lambda values: values.astype("string").str.replace(r"\.0$", "", regex=True)
                valid = set(normalize(tables[target][fk].dropna())) if fk in tables[target] else set()
                orphan_mask = clean[fk].isna() | ~normalize(clean[fk]).isin(valid)
                if orphan_mask.any():
                    orphaned = clean.loc[orphan_mask].copy()
                    orphaned["_source_table"] = name
                    orphaned["_error_reason"] = f"orphan foreign key {fk} -> {target}"
                    orphaned["_processed_at"] = started
                    dlqfile = DATA / "dlq" / f"{name}.parquet"
                    if dlqfile.exists():
                        prior = pd.read_parquet(dlqfile)
                        orphaned = pd.concat([prior, orphaned], ignore_index=True).drop_duplicates()
                    orphaned.to_parquet(dlqfile, index=False)
                    clean = clean.loc[~orphan_mask].copy()
                    rejected_keys += len(orphaned)
            clean.to_parquet(DATA / "silver" / f"{name}.parquet", index=False)
            silver[name] = clean
            result["quality"].append({"table": name, "rows_in": len(frame), "rows_out": len(clean), "rejected": len(frame) - len(clean), "primary_key_unique": not (key and clean[key].duplicated().any())})

        trucks = silver.get("trucks", pd.DataFrame())
        trips = silver.get("trips", pd.DataFrame())
        fuel = silver.get("fuel_purchases", pd.DataFrame())
        maintenance = silver.get("maintenance_records", pd.DataFrame())
        utilization = silver.get("truck_utilization_metrics", pd.DataFrame())
        if not trucks.empty and not trips.empty:
            alerts = fuel_alerts(fuel, trips, trucks) if not fuel.empty else pd.DataFrame()
            alerts.to_parquet(DATA / "gold" / "fuel_anomalies.parquet", index=False)
            mri = build_mri(trucks, maintenance, utilization) if not maintenance.empty else pd.DataFrame()
            mri.to_parquet(DATA / "gold" / "maintenance_risk.parquet", index=False)
            cost = build_cost_per_mile(trips, fuel, maintenance)
            cost.to_parquet(DATA / "gold" / "cost_per_mile.parquet", index=False)

            dim = trucks.copy()
            dim["truck_sk"] = dim["truck_id"].astype(str).map(lambda x: int(hashlib.sha256(x.encode()).hexdigest()[:15], 16))
            dim["effective_from"] = pd.Timestamp("2022-01-01")
            dim["effective_to"] = pd.NaT
            dim["is_current"] = True
            dim["row_hash"] = pd.util.hash_pandas_object(dim.drop(columns=["_batch_id", "_ingested_at", "_source_file", "_source_sha256"], errors="ignore"), index=False).astype(str)
            history_path = DATA / "gold" / "dim_truck_scd2.parquet"
            history = pd.read_parquet(history_path) if history_path.exists() else pd.DataFrame()
            if not history.empty and ("truck_id" not in history or history.truck_id.isna().any()):
                # Rebuild a corrupt generated dimension snapshot from source rather than perpetuate null keys.
                history = pd.DataFrame()
            # Current snapshots have effective dates and stable keys. As this source has no change log,
            # only observed changes between repeated source snapshots can be historized.
            if not history.empty:
                current = history[history.is_current].set_index("truck_id")
                next_versions = []
                for _, row in dim.iterrows():
                    truck_id = row["truck_id"]
                    if truck_id in current.index and str(current.loc[truck_id, "row_hash"]) == str(row["row_hash"]):
                        previous_version = current.loc[[truck_id]].iloc[0].to_dict()
                        previous_version["truck_id"] = truck_id
                        next_versions.append(previous_version)
                    else:
                        if truck_id in current.index:
                            history.loc[history.truck_id.eq(truck_id) & history.is_current, "effective_to"] = pd.Timestamp.utcnow()
                            history.loc[history.truck_id.eq(truck_id) & history.is_current, "is_current"] = False
                        row["effective_from"] = pd.Timestamp.utcnow()
                        next_versions.append(row.to_dict())
                history = pd.concat([history[~history.is_current], pd.DataFrame(next_versions)], ignore_index=True)
            else:
                history = dim
            history.to_parquet(history_path, index=False)

            mart = trips.merge(mri[["truck_id", "mri_score", "dispatch_blocked"]], how="left", on="truck_id", suffixes=("", "_risk"))
            mart.to_parquet(DATA / "gold" / "fact_trips.parquet", index=False)
            result["gold"] = {"fuel_alerts": len(alerts), "high_risk_trucks": int(mri.dispatch_blocked.sum()) if not mri.empty else 0, "trip_rows": len(mart), "fleet_cost_per_mile": float(cost.observed_cost.sum() / cost.total_miles.sum()) if cost.total_miles.sum() else None}

        # The dashboard serves Parquet directly. Skip catalog writes in hosted app
        # workers, where concurrent Streamlit sessions can race on embedded DuckDB DDL.
        if os.getenv("FLEETPULSE_SKIP_DUCKDB", "0") != "1":
            db = duckdb.connect(str(DATA / "fleetpulse.duckdb"))
            try:
                db.execute("BEGIN TRANSACTION")
                for layer in ("bronze", "silver", "gold"):
                    for file in (DATA / layer).glob("*.parquet"):
                        table = f"{layer}_{file.stem}"
                        escaped = str(file).replace("'", "''")
                        db.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM read_parquet('{escaped}')")
                db.execute("CREATE TABLE IF NOT EXISTS pipeline_runs (run_id VARCHAR, started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ, status VARCHAR, records BIGINT, details JSON)")
                result["status"] = "success"
                result["finished_at"] = datetime.now(timezone.utc).isoformat()
                result["duration_seconds"] = round(time.perf_counter() - start, 3)
                total = sum(t["source_rows"] for t in result["tables"].values())
                db.execute("INSERT INTO pipeline_runs VALUES (?, ?, ?, ?, ?, ?)", [run_id, started, result["finished_at"], result["status"], total, json.dumps(result)])
                db.execute("COMMIT")
            finally:
                db.close()
        else:
            result["status"] = "success"
            result["finished_at"] = datetime.now(timezone.utc).isoformat()
            result["duration_seconds"] = round(time.perf_counter() - start, 3)
    except Exception as exc:
        result["status"] = "failed"
        result["errors"].append(f"{type(exc).__name__}: {exc}")
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        LOG.exception("Pipeline failed: run_id=%s", run_id)
    report = DATA / "reports" / f"{run_id}.json"
    report.write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    (DATA / "reports" / "latest.json").write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    return result


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(run_pipeline(), indent=2, default=str))

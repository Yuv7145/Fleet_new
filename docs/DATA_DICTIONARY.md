# Data dictionary

The CSV schema supplied by the dataset is retained in Bronze. Detailed source field definitions are in `data/raw/DATABASE_SCHEMA.txt`. The main serving outputs are:

| Output | Grain | Key fields |
|---|---|---|
| `silver/trips.parquet` | One valid trip | `trip_id`, `truck_id`, `driver_id`, `dispatch_date` |
| `gold/fact_trips.parquet` | One valid trip with risk context | trip source columns, `mri_score`, `dispatch_blocked` |
| `gold/fuel_anomalies.parquet` | One anomalous fuel transaction | `fuel_purchase_id`, `trip_id`, `trip_mpg`, `alert_reason` |
| `gold/maintenance_risk.parquet` | One truck | `truck_id`, `mri_score`, proxy input columns, `dispatch_blocked` |
| `gold/cost_per_mile.parquet` | One truck | `truck_id`, total miles, fuel and maintenance spend, `cost_per_mile` |
| `gold/dim_truck_scd2.parquet` | One observed truck version | `truck_sk`, `truck_id`, `effective_from`, `effective_to`, `is_current` |

All Parquet records in Bronze also have `_source_file`, `_source_sha256`, `_ingested_at`, and `_batch_id`. Silver DLQ rows add `_source_table`, `_error_reason`, and `_processed_at`.

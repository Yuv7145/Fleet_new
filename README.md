# FleetPulse

FleetPulse is a local-first fleet analytics pipeline built from the supplied Logistics Operations Database. It ingests the CSV source tables, keeps checksum-tracked Bronze snapshots, validates and normalizes Silver tables, and produces Gold trip, fuel anomaly, truck SCD snapshot, and maintenance risk outputs. DuckDB provides a local ACID catalog over the Parquet layers; Streamlit serves the results.

## Business goal

The challenge focuses on fuel loss, costly unplanned maintenance, dispatch readiness, delivery performance, and fleet cost visibility. The supplied archive is historical batch data. This implementation runs as a repeatable batch pipeline; it does not claim live GPS/telematics streaming.

## Architecture

```mermaid
flowchart LR
  CSV[Supplied CSV tables] --> ING[Python ingestion and checksums]
  ING --> BR[Bronze Parquet snapshots]
  BR --> SI[Silver standardized tables and DLQ]
  SI --> GO[Gold marts and operational rules]
  GO --> DU[DuckDB ACID catalog]
  GO --> ST[Streamlit dashboard]
  ING --> RP[Run and quality reports]
```

The original CSVs remain under `data/raw`. Bronze records include source file, checksum, ingestion timestamp, and batch ID. Silver parses date fields and deduplicates configured primary keys; missing business keys are written to the DLQ. Gold includes a trip fact, fuel anomaly queue, and truck dimension history. Re-running the same source preserves Bronze snapshots and replaces derived layer outputs deterministically.

## Dataset

The supplied archive contains 14 CSV tables and `DATABASE_SCHEMA.txt` (15 archive members total). The CSVs contain 549,706 records; table counts are listed in `docs/PROJECT_ASSESSMENT.md`. The dataset has 120 trucks, 150 drivers, 85,410 trips, 196,442 fuel purchases, and 2,920 maintenance records. Its dates cover 2022–2024, while some fuel records extend into January 2025. These verified values differ from some challenge estimates.

## Setup and run

Python 3.10+ is required. Docker is optional and is not needed for the local pipeline.

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python scripts/run_pipeline.py
streamlit run dashboard/app.py
```

Open the URL printed by Streamlit, usually `http://localhost:8501`. Run `python -m pytest -q` for the unit tests. The pipeline writes `data/reports/latest.json`; query the local catalog with Python DuckDB or the `duckdb` CLI if installed.

For a guided end-to-end demo with rerun/idempotency checks, run `python scripts/demo.py`. See `docs/DEMO_GUIDE.md` for expected results and dashboard walkthrough.

## Hosted dashboard

The Streamlit Community Cloud app is live at [fleetpulse-fleetnew.streamlit.app](https://fleetpulse-fleetnew.streamlit.app/), deployed from `Yuv7145/Fleet_new` on `main`. The hosted app builds its Parquet analytics on first launch and serves them directly; the local DuckDB catalog remains available when running the pipeline outside Streamlit.

## Business rules

Fuel flags include trip MPG below 5.2, refuels over the truck tank capacity (falling back to 300 gallons), and odometer changes below zero or above 1,500 miles when odometer data exists. The supplied fuel table has no odometer-reading column, so the odometer rule remains dormant until an odometer source is added.

The maintenance risk index is `0.40 × (miles since PM / 15,000) + 0.35 × (unscheduled repairs in 90 days / 3) + 0.25 × idle ratio`; scores at or above 1 block dispatch. The source does not include daily mileage since PM or truck-level idle ratio inputs. The current output exposes proxies and should be treated as a demonstration until the needed telemetry or odometer inputs arrive.

## Implementation boundaries

- Processing is local batch. No Kafka, Airflow, MinIO, Spark, cloud resources, or paid APIs are started.
- Parquet is used for portable layer files, while DuckDB stores transactional catalog tables. Parquet by itself is not a transactional table format; this setup does not claim Delta/Iceberg table semantics.
- The truck dimension records observed snapshot changes only. The CSV source provides current snapshots, not CDC events, so past status/terminal changes cannot be reconstructed from the provided extract.
- RAG and text-to-SQL are not activated: the challenge data is structured and there is no configured model/vector service. A future AI feature can be attached without credentials being required for core operation.
- Airflow orchestration and deployment containers can be added when a Docker-capable host is available.

See `docs/` for assessment, data flow, business rules, and run instructions.

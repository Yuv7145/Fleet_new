# FleetPulse: verified end-to-end learning guide

This guide explains the code that is in this repository. It separates working code from optional scaffolding and ideas that are not implemented. The examples and counts refer to the supplied historical CSV extract and the latest checked-in run report; they are not claims about live truck telemetry.

## Pehle simple mental model (Hinglish)

FleetPulse ko ek data cleaning aur reporting machine samjho. Company CSV files deti hai; Python rows padhta aur checks karta hai; valid data Parquet layers mein likha jaata hai; business calculations banti hain; Streamlit browser mein summary dikhata hai. Technical terms English mein rahenge, explanation simple Hinglish mein hai. Repo mein Spark, Kafka ya LLM chatbot nahi chal raha—interview mein project ka yahi real scope batana.

## 1. Verified project inventory

### What exists

| Area | Files | Verified role |
|---|---|---|
| Application entry points | `scripts/run_pipeline.py`, `scripts/demo.py` | Run the batch pipeline; run a guided data and business-rule demonstration. |
| Core pipeline | `src/fleetpulse/pipeline.py` | CSV checksum, Bronze snapshots, Silver validation, Gold outputs, optional DuckDB catalog, JSON run reports. |
| Analytics | `src/fleetpulse/analytics.py` | Fuel flags, maintenance risk, truck cost per mile. |
| Local AI/query helpers | `src/fleetpulse/ai.py` | Lexical document retrieval and a conservative read-only SQL validator/query helper. No model calls. |
| Dashboard | `dashboard/app.py` | Streamlit KPIs, Plotly charts, anomaly and risk tables; reads Gold Parquet. |
| Orchestration wrapper | `dags/fleetpulse_batch.py` | One optional Airflow PythonOperator that calls the full pipeline. Airflow is not a required dependency or running service. |
| Tests | `tests/test_analytics.py` | Four unit tests for MRI, fuel alerts, SQL guard, and cost-per-mile. |
| Dataset | `data/raw/*.csv`, `data/raw/DATABASE_SCHEMA.txt` | 14 historical source tables and a text schema. |
| Documentation | `README.md`, `docs/*.md` | Architecture, setup, assessment, demo, rules, data flow, and boundaries. |
| Packaging | `requirements.txt`, `pyproject.toml`, `.env.example` | Python dependencies, package metadata, optional paths and future API-key placeholder. |

### Not present / not implemented

There is no Dockerfile or Compose file, SQL model directory, dbt project, Spark/PySpark job, Kafka producer/consumer, object storage service such as S3 or MinIO, Delta/Iceberg/Hudi table, running Airflow deployment, monitoring stack, active LLM API call, embeddings model, vector database, chatbot UI, or Text-to-SQL model. The repository has no `AGENTS.md`. The Streamlit app is deployed separately on Streamlit Community Cloud, from GitHub `Yuv7145/Fleet_new`, branch `main`, entry point `dashboard/app.py`.

The module named `ai.py` is not a generative AI implementation: `retrieve_context` ranks paragraphs using token overlap, and the SQL helper validates and can execute a supplied query. The dashboard does not expose either helper as a chatbot or natural-language query feature.

## 2. FleetPulse in plain language

**Hinglish mein:** Alag alag CSV files ko ek jagah samajhne layak banana main kaam hai. Pehle data ki safai aur key checks, phir fuel/risk/cost ki calculation, aur aakhir mein dashboard. Manager exceptions dekhkar investigation prioritize kar sakta hai; code khud truck dispatch control nahi karta.

FleetPulse takes a company's historical logistics CSV exports, checks and standardizes them, then creates useful fleet summaries: which trips are valid, which fuel purchases look unusual, which trucks have higher maintenance-risk proxy scores, and how much observed fuel plus maintenance cost is associated with each mile. A Streamlit page presents those results.

The business problem is fragmented operations data. Trip, truck, driver, fuel, and maintenance information live in separate records. Fleet managers need joined views to see operating cost, data issues, and potential exceptions. In this implementation the company operator is the intended user: a manager can inspect trips, fuel alerts, the risk proxy, and cost per mile. The system supports investigation and planning; it does not control dispatch or issue production maintenance instructions.

Example: a trip row references truck `TRK...`, a driver, a load, and a trailer. The pipeline checks those keys against source tables. If a required reference is absent or unknown, the trip is quarantined in a DLQ Parquet file. A valid trip is included in Silver and later the Gold trip fact. Fuel purchase rows are checked against their trip, truck, and driver; valid purchases can be compared with trip MPG and truck tank capacity. The dashboard then summarizes the valid trip count, miles, alerts, and risk outputs.

**Problem statement:** turn inconsistent historical fleet exports into repeatable, traceable, queryable analytics. **Technical approach:** local Python/pandas batch processing, checksum-tracked Parquet layers, DuckDB catalog tables on local runs, and Streamlit/Plotly for viewing. **Expected value:** faster investigation and cost/exception visibility. No measured savings, real-time detection, or automated dispatch outcome is claimed by this code.

## 3. Architecture and execution flow

**Flow ko aise bolo:** Raw CSV input hai. Bronze source ko metadata ke saath save karta hai. Silver mein selected dates aur relationships check hote hain; kharab references DLQ mein jaate hain. Gold mein business metrics nikalte hain. Local machine par DuckDB catalog banta hai, par hosted dashboard seedha Parquet padhta hai.

```mermaid
flowchart LR
  CSV[14 source CSVs] --> P[Python and pandas batch]
  P -->|hash, metadata| B[Bronze Parquet snapshots]
  B -->|parse dates, keys, dedupe| S[Silver Parquet]
  S -->|bad required references| D[DLQ Parquet]
  S -->|rules and joins| G[Gold Parquet marts]
  B --> DB[DuckDB local catalog]
  S --> DB
  G --> DB
  G --> UI[Streamlit + Plotly dashboard]
  P --> R[JSON run reports]
  AF[Optional Airflow DAG] --> P
  GH[GitHub main] --> SC[Streamlit Community Cloud]
  SC --> UI
```

The core path is `data/raw` → `run_pipeline()` → `data/bronze`, `data/silver`, `data/dlq`, `data/gold`, `data/reports`, and `data/metadata`. On local runs the pipeline also refreshes a DuckDB database. The dashboard reads Gold Parquet files directly. On hosted Streamlit, `FLEETPULSE_SKIP_DUCKDB=1` skips embedded catalog DDL to avoid worker/session write contention; it still builds and serves the same Parquet analytics.

```mermaid
sequenceDiagram
  participant User
  participant Script as scripts/run_pipeline.py
  participant Pipe as fleetpulse.pipeline.run_pipeline
  participant CSV as data/raw/*.csv
  participant Layers as Bronze/Silver/Gold/DLQ Parquet
  participant DB as Local DuckDB (optional)
  participant Report as data/reports/*.json
  participant Dash as dashboard/app.py
  User->>Script: run pipeline command
  Script->>Pipe: call run_pipeline()
  Pipe->>CSV: read tables and calculate SHA-256
  Pipe->>Layers: write/check Bronze; validate Silver; calculate Gold
  Pipe->>DB: transactionally replace layer catalog tables (local only)
  Pipe->>Report: write run-specific and latest JSON report
  User->>Dash: open dashboard
  Dash->>Layers: read Gold Parquet
  Dash-->>User: KPIs, charts, tables, refresh button
```

### Component contracts and failure behavior

| Component | Input → output | If it fails |
|---|---|---|
| CSV ingestion in `pipeline.py` | Available CSVs → DataFrames with source, checksum, run ID, timestamp metadata | The run catches the exception, logs it, marks the report failed, and the CLI exits nonzero. |
| Bronze | Source DataFrame → one Parquet snapshot per source table; rewrite only when checksum changes | Pipeline fails; a partially written layer can require a rerun. No atomic directory swap is implemented. |
| Silver and DLQ | Parsed/validated DataFrame → cleaned table and rejected records with reason fields | Error aborts the run. DLQ files are cleared at start because they represent the latest evaluated batch. |
| Gold | Silver trucks, trips, fuel, maintenance, utilization → four marts plus truck history snapshot | Gold build fails and the run report carries an error. |
| DuckDB local catalog | Bronze/Silver/Gold Parquet paths → SQL tables in `fleetpulse.duckdb` | Transaction rolls back on errors, though Parquet outputs may already have been written. Hosted mode skips this catalog. |
| Dashboard | Gold Parquet → visual summaries | Missing initial fact file triggers pipeline initialization; a failed initialization shows an error and stops the page. |
| Optional DAG | Airflow task → `run_pipeline()` | Airflow would mark the single task failed; there are no separate layer-level tasks or retry settings in this DAG. |

## 4. Dataset, grain, relationships, and data dictionary

There are **14 CSV tables**, 549,706 rows in total, plus `DATABASE_SCHEMA.txt`. The extract has 120 trucks, 150 drivers, 85,410 trips, 196,442 fuel purchases, and 2,920 maintenance records. Main operational dates span 2022–2024; fuel purchases reach 2025-01-02. These are CSV-extract facts, not a live source connection.

The data dictionary below summarizes every source field. Types are pandas' inferred types from the CSV sample (IDs are strings; blank-containing values may infer differently on another extract). Date-like fields are read as strings and converted by the pipeline when their names end in `_date`/`_datetime`, or are `dispatch_date`/`month`. The source schema text supplies the key descriptions; foreign-key checks in code are narrower than all relationships named in that text.

| Table (rows; grain) | Key and checked relationships | Columns (inferred type) | Purpose |
|---|---|---|---|
| `customers` (200; one customer) | PK `customer_id`; `loads.customer_id` points here in code | `customer_id` str, `customer_name` str, `customer_type` str, `credit_terms_days` int, `primary_freight_type` str, `account_status` str, `contract_start_date` str/date, `annual_revenue_potential` int | Customer/account dimension. |
| `delivery_events` (170,820; one event) | schema says `event_id`; code does not configure its PK/FKs | `event_id` str, `load_id` str, `trip_id` str, `event_type` str, `facility_id` str, `scheduled_datetime` str/date, `actual_datetime` str/date, `detention_minutes` int, `on_time_flag` bool, `location_city` str, `location_state` str | Pickup/delivery event timeline, detention, timeliness. |
| `driver_monthly_metrics` (4,464; driver-month) | composite key per source schema (`driver_id`, `month`); no PK enforcement in code | `driver_id` str, `month` str/date, `trips_completed` int, `total_miles` int, `total_revenue` float, `average_mpg` float, `total_fuel_gallons` float, `on_time_delivery_rate` float, `average_idle_hours` float | Monthly driver aggregates. |
| `drivers` (150; one driver) | PK `driver_id`; checked as target for trip/fuel | `driver_id` str, `first_name` str, `last_name` str, `hire_date` str/date, `termination_date` str/date, `license_number` str, `license_state` str, `date_of_birth` str/date, `home_terminal` str, `employment_status` str, `cdl_class` str, `years_experience` int | Driver master attributes. |
| `facilities` (50; one facility) | PK `facility_id` configured; no current FK check targets it | `facility_id` str, `facility_name` str, `facility_type` str, `city` str, `state` str, `latitude` float, `longitude` float, `dock_doors` int, `operating_hours` str | Terminal/warehouse locations and capacity. |
| `fuel_purchases` (196,442; one purchase) | PK `fuel_purchase_id`; checked FKs `truck_id`, `driver_id`, `trip_id` | `fuel_purchase_id` str, `trip_id` str, `truck_id` str, `driver_id` str, `purchase_date` str/date, `location_city` str, `location_state` str, `gallons` float, `price_per_gallon` float, `total_cost` float, `fuel_card_number` str | Fuel transactions and spend. No `odometer_reading` field exists here. |
| `loads` (85,410; one load) | PK `load_id`; checked FKs `customer_id`, `route_id` | `load_id` str, `customer_id` str, `route_id` str, `load_date` str/date, `load_type` str, `weight_lbs` int, `pieces` int, `revenue` float, `fuel_surcharge` float, `accessorial_charges` int, `load_status` str, `booking_type` str | Shipment/load facts and revenue. |
| `maintenance_records` (2,920; one service event) | PK `maintenance_id`; checked FK `truck_id` | `maintenance_id` str, `truck_id` str, `maintenance_date` str/date, `maintenance_type` str, `odometer_reading` int, `labor_hours` float, `labor_cost` float, `parts_cost` float, `total_cost` float, `facility_location` str, `downtime_hours` float, `service_description` str | Truck service history, cost, downtime, narrative. This table does contain an odometer value. |
| `routes` (58; one lane/route) | PK `route_id`; referenced by loads in code | `route_id` str, `origin_city` str, `origin_state` str, `destination_city` str, `destination_state` str, `typical_distance_miles` int, `base_rate_per_mile` float, `fuel_surcharge_rate` float, `typical_transit_days` int | Origin-destination and rate reference. |
| `safety_incidents` (170; one incident) | source schema says `incident_id`; code does not configure PK/FKs for this table | `incident_id` str, `trip_id` str, `truck_id` str, `driver_id` str, `incident_date` str/date, `incident_type` str, `location_city` str, `location_state` str, `at_fault_flag` bool, `injury_flag` bool, `vehicle_damage_cost` float, `cargo_damage_cost` float, `claim_amount` float, `preventable_flag` bool, `description` str | Safety events, cost, narrative. |
| `trailers` (180; one trailer) | PK `trailer_id`; checked as target for trip | `trailer_id` str, `trailer_number` int, `trailer_type` str, `length_feet` int, `model_year` int, `vin` str, `acquisition_date` str/date, `status` str, `current_location` str | Trailer inventory. |
| `trips` (85,410; one trip) | PK `trip_id`; checked FKs `truck_id`, `driver_id`, `trailer_id`, `load_id` | `trip_id` str, `load_id` str, `driver_id` str, `truck_id` str, `trailer_id` str, `dispatch_date` str/date, `actual_distance_miles` int, `actual_duration_hours` float, `fuel_gallons_used` float, `average_mpg` float, `idle_time_hours` float, `trip_status` str | Trip performance and assignments. |
| `truck_utilization_metrics` (3,312; truck-month) | composite key per source schema (`truck_id`, `month`); no PK enforcement in code | `truck_id` str, `month` str/date, `trips_completed` int, `total_miles` int, `total_revenue` float, `average_mpg` float, `maintenance_events` int, `maintenance_cost` float, `downtime_hours` float, `utilization_rate` float | Monthly fleet utilization aggregates. No idle-hours column is supplied. |
| `trucks` (120; one current truck snapshot) | PK `truck_id`; checked as target for trips/fuel/maintenance | `truck_id` str, `unit_number` int, `make` str, `model_year` int, `vin` str, `acquisition_date` str/date, `acquisition_mileage` int, `fuel_type` str, `tank_capacity_gallons` int, `status` str, `home_terminal` str | Truck/equipment attributes and current status. |

### Relationship sketch

```mermaid
erDiagram
  CUSTOMERS ||--o{ LOADS : customer_id
  ROUTES ||--o{ LOADS : route_id
  LOADS ||--o{ TRIPS : load_id
  DRIVERS ||--o{ TRIPS : driver_id
  TRUCKS ||--o{ TRIPS : truck_id
  TRAILERS ||--o{ TRIPS : trailer_id
  TRIPS ||--o{ FUEL_PURCHASES : trip_id
  TRUCKS ||--o{ MAINTENANCE_RECORDS : truck_id
  TRIPS ||--o{ DELIVERY_EVENTS : trip_id
  TRIPS ||--o{ SAFETY_INCIDENTS : trip_id
  DRIVERS ||--o{ DRIVER_MONTHLY_METRICS : driver_id
  TRUCKS ||--o{ TRUCK_UTILIZATION_METRICS : truck_id
```

This diagram depicts the source schema's intended relationships. Actual `foreign_keys` validation in `pipeline.py` checks only trips→trucks/drivers/trailers/loads, fuel→trucks/drivers/trips, maintenance→trucks, and loads→customers/routes. It does not enforce every relationship shown. Trips→loads can be one-to-many in the pipeline's validation model even though the text schema calls it one-to-one. Grain matters: a fuel purchase is not a trip; joining purchases to trips can multiply trip-level rows if aggregated without care.

## 5. Ingestion and Medallion layers

`run_pipeline()` generates a UUID run ID and UTC start time, creates output folders, clears the previous DLQ files, and loops over a fixed list of 14 table names. A missing source file is skipped. For each present file, `sha256()` streams one-megabyte chunks into SHA-256, `pandas.read_csv()` loads it, then four columns are attached: `_source_file`, `_source_sha256`, `_ingested_at`, `_batch_id`.

### Bronze

**Input → transformation → output:** CSV → append metadata in memory and compare the source checksum with `data/metadata/<table>.sha256` → `data/bronze/<table>.parquet`.

Bronze is a source snapshot with enough metadata to trace the input file and the run. It is not an immutable history store: if source checksum changes, the one Bronze file is replaced. Identical checksums prevent a rewrite. There is no file ledger, per-record checksum, ingestion event store, or append-only batch folder. This is a checksum-gated snapshot design.

### Silver

**Input → transformation → output:** Bronze-like in-memory source frames → parse selected date fields, remove rows with null configured primary keys, keep the last duplicate key, check a subset of foreign keys → `data/silver/<table>.parquet`; invalid key records → `data/dlq/<table>.parquet`.

Foreign-key IDs are normalized to strings, stripping a trailing `.0`, before membership tests. A missing or orphan FK is written with `_source_table`, `_error_reason`, `_processed_at`. The pipeline then removes those rows from Silver. Note: date parsing uses `errors="coerce"`, so invalid dates become null; there is no separate date-quality rejection rule for them. Foreign-key loops do not validate every table relationship. `rejected_keys` is accumulated but not added to the emitted quality object; `rejected` is computed as `rows_in - rows_out`.

Example based on the measured run: 85,410 trip source rows enter; 4,952 invalid trip rows are quarantined because a checked truck/driver/trailer/load reference is missing or orphaned; 80,458 remain. 196,442 fuel rows enter; 7,774 are quarantined; 188,668 remain. The code's DLQ message may be “orphan foreign key” even for a null foreign key, because the same mask treats null as invalid. Duplicate non-null primary keys are resolved by keeping the last row, not separately reported to the DLQ.

### Gold

Gold writes the following when truck and trip frames are present:

| Output | Grain and recipe |
|---|---|
| `gold/fuel_anomalies.parquet` | One flagged fuel purchase; joins purchase to trip and truck, computes trip MPG, marks low-MPG and over-capacity cases, and marks odometer jump only if the fuel frame has `odometer_reading`. |
| `gold/maintenance_risk.parquet` | One row per truck; uses latest monthly utilization miles as a proxy, estimates recent non-preventive maintenance events relative to the max maintenance date in the extract, derives idle proxy only if required duration columns exist, computes MRI. |
| `gold/cost_per_mile.parquet` | One row per truck with trip miles, fuel spend, maintenance spend, observed spend, and cost/mile. This sums all supplied fuel and maintenance spend by truck against trip distance. |
| `gold/dim_truck_scd2.parquet` | One row per truck snapshot version, stable hash-derived surrogate, row hash, effective bounds, current flag. Repeated runs can detect a changed truck snapshot. |
| `gold/fact_trips.parquet` | One valid trip with the matching truck's MRI and dispatch-blocked flag added by join. |

The project calls these medallion layers; Gold outputs are useful marts, but there is not a broad, fully normalized star schema with surrogate keys on every dimension and fact. Only the truck snapshot has a surrogate key. The `fact_trips` grain is one valid trip. Fuel anomaly grain is one fuel purchase. Maintenance risk and cost mart grain is one truck.

| Layer | Goal | FleetPulse output | Main caveat |
|---|---|---|---|
| Bronze | Traceable source snapshot | CSV-shaped Parquet plus ingestion metadata | Replaced on changed checksum; not append-only history. |
| Silver | Standardized/validated source records | Parquet tables, selected key checks, DLQ | Not a full schema contract; limited FK validation; null dates can remain. |
| Gold | Business-oriented results | Trips, fuel alerts, risk, cost, truck history | Formula/input limits and one source snapshot restrict interpretation. |

## 6. Storage, DuckDB, Parquet, and Lakehouse concepts

**Seedhi baat:** Parquet data file ka format hai; DuckDB local SQL engine hai. DuckDB transaction uske catalog ko refresh karti hai, lekin isse Parquet file Delta/Iceberg transactional table nahi ban jaati.

**Parquet** is a columnar file format. It stores data efficiently for analytics and is readable by many engines. **DuckDB** is an embedded analytical database that can query Parquet and store tables locally. Here `pipeline.py` reads each Bronze/Silver/Gold Parquet file and issues `CREATE OR REPLACE TABLE <layer>_<file>` inside a DuckDB transaction, then inserts a row into `pipeline_runs`.

The transaction makes the DuckDB catalog refresh atomic from a database reader's perspective. The Parquet file writes occur before that database transaction, so a failure can leave changed Parquet alongside a rolled-back catalog. DuckDB's ACID behavior does **not** turn arbitrary Parquet files into a Delta/Iceberg/Hudi table. There are no transaction logs next to Gold files, no `MERGE INTO` table format, no time travel, schema evolution protocol, compaction job, partitioning, clustering, or Z-ordering. The current layer output is one file per table, not partitioned by date.

For a local check, a developer may query DuckDB using `fleetpulse.ai.query_gold("SELECT ...")` from Python after the pipeline has created the database tables. The app itself reads `pd.read_parquet`, so its hosted operation does not depend on DuckDB. A future larger system could place a transactional table format on object storage and add partitioning, but that is a proposed next step, not current behavior.

## 7. Business rules and calculations

### Fuel anomaly flags

`analytics.fuel_alerts()` joins fuel purchase to a deduplicated trip lookup and truck tank capacity. It computes `trip_mpg = actual_distance_miles / fuel_gallons_used` when gallons are positive. Reasons are appended when:

- `trip_mpg < 5.2` → `LOW_MPG;`
- purchase `gallons > tank_capacity_gallons`, using 300 if truck capacity is missing → `OVER_TANK_CAPACITY;`
- only if the input fuel table has `odometer_reading`, a per-truck sorted difference below 0 or above 1,500 → `ODOMETER_JUMP;`

Current CSV does not have `fuel_purchases.odometer_reading`, so the odometer branch is dormant in the real pipeline. Also, the 5.2 threshold is applied to trip MPG joined to **each purchase on the trip**; it is not a per-fill-up MPG calculation. The output has one row per anomalous purchase, not a de-duplicated alert lifecycle or notification. No persistent alert ID/dedup table is implemented. Identical reruns deterministically rebuild the same alert output.

### Maintenance Risk Index

The exact function in `analytics.py` is:

```python
0.40 * (max(miles_since_pm, 0) / 15_000)
+ 0.35 * (max(unscheduled_repairs_90d, 0) / 3)
+ 0.25 * min(max(idle_ratio, 0), 1)
```

The result is dispatch-blocked when `mri_score >= 1.0`. Negative inputs are floored at zero; idle ratio is bounded to 0–1. Example: miles proxy 12,000, repairs 2, idle ratio proxy 0.5 gives `0.40×0.8 + 0.35×0.6667 + 0.25×0.5 = 0.6833` (approximately), below the block threshold.

What the implementation actually supplies is approximate: mileage is the latest monthly `total_miles` from utilization, not odometer miles since PM; the 90-day window is relative to the latest maintenance date in the entire dataset, not current wall-clock date; idle ratio is 0 for the supplied utilization schema because it has no idle and actual-duration columns; PM date is identified from maintenance-type text containing `prevent`, `scheduled`, or `pm`. The exact input proxy named `miles_since_last_pm_proxy` may not correspond to literal miles since PM. The weights/threshold are challenge rule values; the code does not establish their empirical validity. “High risk” is a demonstration score, not approved dispatch guidance.

### Cost and other fleet measures

`build_cost_per_mile()` sums `actual_distance_miles` by truck, sums `total_cost` in fuel purchases and maintenance by truck, fills absent costs with zero, then divides combined cost by positive total miles. The whole-fleet KPI is total observed fuel+maintenance cost divided by total miles. The recorded value is approximately **$0.84 per mile** from the latest report/dashboard.

The dashboard also shows trip count and total miles, month-level trip count, a histogram of MRI with the blocked flag, top 20 trucks by cost/mile, a first-500-row fuel anomaly queue, and a sorted maintenance risk table. It does not currently chart safety incident rates, truck availability, on-time completion, customer/route profitability, driver scorecards, or utilization-rate trends, even though source data contains fields related to some of these.

## 8. CDC and SCD Type 2

**CDC** means capturing inserts, updates, and deletes as changes rather than rereading a full current snapshot. This CSV archive contains snapshots, not a change log or event sequence. The project has no source CDC connector, CDC operation column, watermark, or delete handling.

`pipeline.py` implements a limited observed-snapshot SCD-style history for trucks. It hashes the truck business key into a stable integer `truck_sk`; computes `row_hash` on truck attributes after excluding ingestion metadata; stores `effective_from`, `effective_to`, and `is_current`. First run creates one current row per truck. On later runs, unchanged hashes reuse the current version. A changed observed truck closes the current row (`effective_to` now, `is_current=False`) and adds a new current row with a new effective start. This is not an event-time-correct history: the effective boundary is processing time and missing/deleted trucks are not handled as deletes. The source extract only supplies one snapshot, so it cannot reconstruct when status or terminal changed during 2022–2024.

Illustration (concept only):

| Truck key | Status | From | To | Current |
|---|---|---|---|---|
| TRK-7 | Active | observed run 1 | observed run 2 time | false |
| TRK-7 | In Shop | observed run 2 time | null | true |

The conceptual row sequence is possible only if the source changes between runs. No `MERGE INTO` is used; pandas constructs the versioned Parquet snapshot. SCD idempotency for an unchanged current row is handled by `row_hash`. Late-arriving historical changes and corrected effective dates are not handled.

## 9. Airflow orchestration

**Interview mein:** “Airflow DAG ek optional wrapper hai. Tested pipeline local script se chala. DAG mein ek hi task hai jo poora pipeline function call karta hai; scheduler deployment ya retry policy is repo mein set nahi hai.”

An Airflow DAG describes scheduled tasks and dependencies; the scheduler decides when to run them and executors run them. Here `dags/fleetpulse_batch.py` defines DAG `fleetpulse_local_batch`, start date 2024-01-01, schedule `@daily`, `catchup=False`, tag `fleetpulse/local-batch`, and exactly one `PythonOperator` task `ingest_transform_and_publish` calling `run_pipeline`.

```mermaid
flowchart LR
  A[ingest_transform_and_publish: PythonOperator] --> B[run_pipeline: all ingestion, validation, marts, catalog, report]
```

There are no separate ingest/bronze/silver/gold tasks, explicit retries, sensors, pools, resource limits, alert callbacks, or Airflow dependency in `requirements.txt`. Airflow must be installed and configured separately; the repository does not provide exact start/UI commands or a containerized Airflow service, so do not claim one was run. The checked execution path is `python scripts/run_pipeline.py`. In a real Airflow installation, task state and logs are inspected in its UI/CLI according to that installation's config; that is operational guidance, not a project-verified command sequence.

## 10. AI helper, RAG, and Text-to-SQL boundary

**Simple difference:** RAG pehle relevant evidence dhoondhta hai, phir LLM us evidence ke basis par answer banata hai. Yahan sirf documentation ke matching words dhoondhe jaate hain; answer generate nahi hota. Is feature ko “AI chatbot” kehna accurate nahi hoga.

### What `ai.py` does

- `retrieve_context(question, documents=None, top_k=3)` loads README/business-rules/data-flow docs by default, splits them into blank-line-delimited paragraphs, tokenizes lowercase alphanumeric words, and ranks each paragraph by overlap count divided by question token count. It returns matching paragraphs. This is lexical search, not embeddings, vector search, cosine similarity, LLM generation, or a fleet-record index.
- `validate_readonly_sql(sql)` trims a trailing semicolon, requires the first token to be `SELECT`, rejects a list of mutation/DDL/administrative keywords, rejects any remaining semicolon, extracts `FROM`/`JOIN` table names and allows only four exact Gold catalog tables. It returns the validated SQL string.
- `query_gold(sql, database=None)` passes SQL through that validator and opens DuckDB `read_only=True` before returning a DataFrame.

The SQL guard is a useful demo gate, not a security sandbox. It uses regular expressions rather than a full SQL parser; quoted identifiers, nested SQL syntax, comments, functions, resource consumption, and authorization are not comprehensively controlled. Do not expose it directly to untrusted users. There is no LLM prompt, natural-language-to-SQL generation, chart generation from query results, retry, JSON output mode, or external API call. `.env.example` has `OPENAI_API_KEY=` as a future placeholder only.

### RAG concepts versus code

In a true RAG system, documents/records are chunked, converted to embedding vectors, stored in a vector index, and searched semantically for a question. The retrieved context is then passed to an LLM to generate a grounded answer with references. FleetPulse does only a small lexical retrieval baseline over three documentation files. It does not chunk operational maintenance records, embed them, store vectors, call an LLM, or display source citations in a chat interface. So the example “Which trucks have recurring engine problems?” has no implemented FleetPulse chatbot answer path.

## 11. Streamlit dashboard and deployment

`dashboard/app.py` sets page metadata, points to `data/gold`, and sets `FLEETPULSE_SKIP_DUCKDB=1` by default before importing the pipeline. If `fact_trips.parquet` is absent, it runs the pipeline, checks status, then reruns the app. The sidebar button reruns analytics from the committed CSVs. The page loads four Parquet outputs and builds five KPIs and charts/tables.

The charts answer operational questions: trip trend over months; distribution of per-truck maintenance-risk proxy and which scores are blocked; trucks with highest observed combined cost per mile; individual flagged fuel records; truck risk detail. Streamlit reruns the Python script when the user interacts. Plotly supplies interactive charts. Pandas does in-memory aggregation.

Deployment facts: the app is hosted on **Streamlit Community Cloud**, sourced from GitHub `main` with `dashboard/app.py` as entry point. Streamlit detects commits and rebuilds. On first hosted launch the included raw CSVs are processed into Parquet; the app reads Parquet from its runtime workspace and a refresh button can regenerate them. Do not infer durable object storage or a separate database from this setup. A Streamlit worker's local filesystem is not a production persistent lake. `FLEETPULSE_SKIP_DUCKDB` avoids embedded catalog initialization on hosted concurrent sessions. Updating means pushing a commit to the configured branch; Community Cloud pulls it and restarts/reloads the app. The repo does not define Docker image build, port mapping, compose networks, health-check service, or container restart policies.

Practical troubleshooting: if the page shows its first-launch preparation message, wait for pipeline completion; if it reports preparation failed, inspect `data/reports/latest.json` in an available runtime/log context; if a deployment build fails, check Streamlit app logs and dependency installation (`requirements.txt`). If data changes between sessions are lost, that is consistent with ephemeral app storage—persist them to an external durable store for production. These are platform troubleshooting pointers, not additional project features.

## 12. End-to-end sample record and failure scenarios

**Ek line mein journey:** trip CSV se aaya → source metadata laga → keys validate hue → valid hai toh Silver → fuel/risk/cost calculations → Gold Parquet → dashboard. Invalid reference ho toh DLQ. Is chain mein streaming ya AI step implemented nahi hai.

Take one illustrative trip row. Its exact ID and values depend on source CSV; this walkthrough does not invent a real record value.

1. `data/raw/trips.csv` contains one trip at grain `trip_id`, with load/driver/truck/trailer references and distance, duration, fuel, and status.
2. `pipeline.run_pipeline()` hashes the file, reads all rows, adds source metadata and a batch ID.
3. If the source hash differs, the trip source snapshot is written to `data/bronze/trips.parquet`.
4. Silver parses `dispatch_date`, checks required `trip_id`, keeps the last duplicate key, and checks the truck/driver/trailer/load IDs against source tables.
5. Invalid/missing references go to `data/dlq/trips.parquet`; valid records go to `data/silver/trips.parquet`.
6. `fuel_alerts()` joins trip performance to fuel purchases and truck capacity. `build_mri()` aggregates the available maintenance/utilization inputs by truck. `build_cost_per_mile()` sums costs and miles.
7. Gold fact joins trip rows to risk columns and is written to `gold/fact_trips.parquet`. Other marts are written alongside it.
8. Local mode refreshes DuckDB catalog tables transactionally. Hosted mode skips this section and uses the Parquet outputs.
9. `dashboard/app.py` loads the Parquet files and presents summary KPIs, plots, and tables.
10. An optional Airflow task can call the same `run_pipeline()` function. It does not split the stages into DAG tasks.

Failure behavior:

- **Duplicate source row:** configured PKs keep the last row. There is no duplicate quarantine or count field beyond output row/rejected count.
- **Invalid/missing checked key:** row is removed from Silver and saved in latest-batch DLQ with reason metadata.
- **Late arriving record:** it is included on a later full refresh if in a source CSV; there is no watermark or event-time reconciliation logic.
- **Truck status change:** if the truck source snapshot changes across two runs, row hash can add a new observed SCD version. Historical effective date is processing time; missing truck deletes are not captured.
- **Fuel alert:** record gets one or more semicolon-separated `alert_reason` flags, then appears in Gold anomaly output and dashboard table. No notification is sent.
- **Pipeline exception:** run status becomes failed, error text is written to JSON report and logged; CLI returns nonzero. Previously written layer files may remain partially updated.
- **LLM unavailable:** core path is unaffected because there is no LLM dependency or request. Lexical retrieval remains local.

## 13. Important source walkthrough

### `src/fleetpulse/pipeline.py`

1. Imports Python hashing/JSON/logging/filesystem/timing/UUID tools, DuckDB, pandas, and analytics helpers.
2. `ROOT`, `RAW`, and `DATA` define project paths; `FLEETPULSE_RAW` and `FLEETPULSE_DATA` can override data locations.
3. `TABLES` is the controlled ingestion list. `sha256(path)` streams bytes in chunks and returns a reproducible source fingerprint.
4. `run_pipeline()` initializes a run ID and report dictionary; creates layer folders; clears prior DLQ Parquet files.
5. Ingestion loop reads present CSVs, adds four metadata fields, writes run row counts/hash, and writes Bronze only when source hash differs.
6. Silver loop converts named dates, rejects null configured PKs, removes duplicate keys with keep-last, checks a defined mapping of foreign keys, writes DLQ reasons, then writes Silver and quality summaries.
7. Gold calls three functions in `analytics.py`, constructs truck dimension snapshot history, adds risk columns to valid trips, and records counts/whole-fleet cost ratio.
8. Local catalog block opens DuckDB, begins a transaction, replaces tables from each Parquet layer, ensures `pipeline_runs`, inserts run metadata, and commits. Hosted skip path marks success without DuckDB.
9. Exception handling captures exception type/message, marks failed, and logs stack trace. JSON run and `latest.json` reports are written after either outcome.

### `src/fleetpulse/analytics.py`

- `maintenance_risk`: bounded arithmetic implementation of the challenge formula.
- `fuel_alerts`: prepare joins, calculate MPG, order by truck/date/purchase for possible odometer diff, append reasons, return flagged rows.
- `build_mri`: selects the latest monthly utilization row per truck; finds maintenance rows classified as PM; uses latest maintenance date in dataset for the 90-day comparison; computes available proxies and threshold flag.
- `build_cost_per_mile`: group trip miles, fuel cost, and maintenance cost by truck; combine and divide by positive miles.

### `src/fleetpulse/ai.py`

`ROOT`, table allowlist, and blocked-keyword regex are module constants. SQL validation is lexical. Query execution opens database read-only. Retrieval reads selected markdown files, splits paragraphs, and scores word overlap. There are no classes, model clients, embedding libraries, prompt templates, or secrets reads here.

### `dashboard/app.py`

Path setup and imports precede Streamlit page configuration. The hosted DuckDB flag is set before pipeline import. The initialization guard checks only the fact-trip file. It then loads Gold Parquet, derives fleet cost/mile, renders KPI metrics, monthly aggregation/line chart, MRI histogram, highest cost/mile bar chart, anomaly table (first 500), and risk table (all sorted). `width="stretch"` makes components fill available space.

### Scripts, DAG, tests, configuration

- `scripts/run_pipeline.py` adds `src` to import path, runs pipeline, prints JSON, exits 0 only for success.
- `scripts/demo.py` runs the full pipeline and checks counts, business rules, SQL guard, SCD shape, DLQ, and identical rerun signatures. It has `--single-run` to skip the idempotency rerun.
- `dags/fleetpulse_batch.py` defines the one-task optional wrapper described above.
- `tests/test_analytics.py` has four focused tests; tests do not cover cloud deployment, full data quality, Airflow execution, streaming, or CDC history.
- `requirements.txt` includes pandas, PyArrow, DuckDB, Streamlit, Plotly, pytest. `pyproject.toml` packages the `src/fleetpulse` module. `.env.example` lists local path variables and an unused optional API-key placeholder.
- There is no Dockerfile/Compose, dbt config, SQL file, monitoring config, or Airflow install config to walk through.

## 14. Running and demonstrating this project

Commands documented by the repository, from project root:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python scripts/run_pipeline.py
streamlit run dashboard/app.py
python scripts/demo.py
python scripts/demo.py --single-run
python -m pytest -q
```

The repo's demo guide states the expected source count is 549,706, valid trips 80,458, valid fuel 188,668, quarantined trips 4,952, quarantined fuel 7,774, fuel alert rows 17,763, and 68 high-risk trucks under proxy inputs. Its purpose is to exercise reruns and rules. These values can vary if raw CSVs are changed.

Suggested live presentation: explain the problem and limitations; show the architecture; run the guided demo; point out the valid vs quarantined row counts; explain one fuel rule and the MRI proxy caveat; open the Streamlit KPIs, trend, risk chart, cost chart, and tables; finish by describing what would be required for streaming, durable cloud storage, and genuine AI. Don't call the demo a real-time platform or a production dispatch optimizer.

## 15. Interview introductions (professional English)

### 30 seconds

“I built FleetPulse as a reproducible batch analytics project for historical trucking data. It ingests 14 CSV tables, tracks source checksums, writes Bronze and Silver Parquet layers, quarantines records with invalid required references, and produces Gold trip, fuel-alert, maintenance-risk proxy, and cost-per-mile outputs. DuckDB provides a local SQL catalog, and Streamlit presents the results. The current version is batch-only; it does not include live telematics or an active LLM.”

### 1 minute

“FleetPulse helps a fleet operator inspect cost and operational exceptions across trips, trucks, fuel, and maintenance. The Python pipeline reads the supplied historical CSV files, adds file hash and run metadata, writes checksum-gated Bronze snapshots, parses dates and checks selected primary/foreign keys in Silver, and sends invalid rows to a DLQ. It then calculates trip fuel flags, a source-proxy maintenance-risk score, and observed fuel-plus-maintenance cost per mile. Gold outputs are Parquet. Local runs refresh DuckDB tables in a transaction, while the deployed Streamlit dashboard reads Parquet directly. The app is on Streamlit Community Cloud. I call out that MRI inputs are proxies, no odometer is present in fuel purchases, and AI/RAG, streaming, and production Airflow are not implemented.”

### 3 minutes

“The business motivation is that trip, fuel, equipment, and repair records are separate, making it hard to inspect exception rates and operating costs together. FleetPulse uses the supplied historical extract: 14 CSV tables and about 550 thousand rows. It is intentionally a local-first batch pipeline, not live GPS ingestion.

The entry point is `scripts/run_pipeline.py`, which calls `fleetpulse.pipeline.run_pipeline()`. The function creates a run ID, hashes each source CSV, attaches source metadata, and writes one Bronze Parquet snapshot per table only when the checksum changes. It builds Silver data by parsing selected date columns, keeping the last row for configured duplicate keys, validating a selected set of foreign keys, and writing bad references to a DLQ. For the checked dataset, 80,458 trips survive and 4,952 are quarantined; 188,668 fuel rows survive and 7,774 are quarantined.

The Gold layer creates a fuel anomaly queue, truck risk output, cost-per-mile mart, truck snapshot history, and trip fact enriched with risk flags. The fuel logic compares trip MPG with 5.2 and purchase gallons with tank capacity. The MRI follows the challenge formula, but the dataset lacks exact miles-since-maintenance and idle inputs, so the displayed score is a proxy. Local DuckDB table refreshes happen inside a transaction; the Streamlit app reads Parquet directly and has a refresh button. The hosted app is on Streamlit Community Cloud.

I would describe this as a clear demonstration of batch data engineering, data quality, medallion layering, and operational analytics. I would not claim that it contains Kafka, Spark, Delta Lake, running Airflow, a vector database, or generated Text-to-SQL. Those would be potential extensions after adding suitable sources and runtime infrastructure.”

### 5 minutes: architecture and trade-offs

Use the 3-minute explanation, then deepen the design discussion: SHA-256 prevents rewriting an unchanged Bronze snapshot but does not create append-only raw history; Silver DLQ makes rejected records visible rather than silently losing them; Gold outputs use explicit grains; DuckDB offers local SQL and transactional catalog replacement but does not make standalone Parquet files a transactional lakehouse format; hosted mode skips the DuckDB catalog to avoid concurrent embedded DDL and serves the Parquet layer. The dataset's lack of CDC events, fuel odometer readings, and idle observations limits historical reconstruction and risk accuracy. A next production iteration would add source contracts, persistent object storage and a transactional table format, incremental ingestion with event-time and deletion semantics, task-level orchestration/observability, and validated operational signals before dispatch decisions. AI features would need a defined use case, model/data governance, evaluation, and secure query execution before being exposed.

## 16. Interview questions and FleetPulse-specific answers

The short answer gives a beginner explanation; the technical note gives the deeper answer. Keep the project-specific example truthful. Questions about absent technologies are deliberately answered as gaps rather than claimed features.

1. **What is FleetPulse?** Beginner: A fleet CSV analytics demo. Technical: Python batch processing creates layered Parquet marts plus a Streamlit view. Example: trips/fuel are combined into flags and spend summaries.
2. **What business problem does it address?** Beginner: It makes separate fleet records easier to review together. Technical: It standardizes and joins historical relational extracts for KPI/exception analysis. Example: show fuel alerts with truck context.
3. **What is the source?** Beginner: Supplied CSV exports. Technical: 14 local CSVs plus a schema text file, no source API or streaming connection. Example: `data/raw/trips.csv`.
4. **What is batch processing?** Beginner: Process a group of records at once. Technical: This run reads whole available CSV tables and refreshes derived outputs. Example: `run_pipeline()` reads all tables per run.
5. **How does ingestion trace data?** Beginner: It records which file and run produced rows. Technical: `_source_file`, SHA-256, UTC timestamp, and UUID batch ID are attached. Example: inspect a Bronze Parquet row.
6. **What does SHA-256 do here?** Beginner: Identifies whether file contents changed. Technical: A streaming hash is compared with metadata to decide Bronze rewrite. Example: same CSV hash skips rewriting Bronze.
7. **Is Bronze immutable?** Beginner: It keeps a raw-like copy. Technical: It is a single checksum-gated snapshot, replaced after source change, not immutable append-only history. Example: corrected source CSV overwrites its Bronze table.
8. **What is Parquet?** Beginner: A compact column-oriented data file. Technical: A file format usable by pandas, Arrow, and analytical engines; not a table transaction protocol. Example: every layer output is `.parquet`.
9. **What is DuckDB's role?** Beginner: A local SQL database. Technical: It materializes layer files as tables in one transaction and records runs. Example: `silver_trips` on local execution.
10. **Is this a Lakehouse?** Beginner: It borrows lakehouse-style layers. Technical: It uses Parquet files and DuckDB, but has no Delta/Iceberg/Hudi log/catalog semantics. Example: say “medallion-style local analytics demo.”
11. **What is Silver?** Beginner: Cleaned, checked records. Technical: Selected date parsing, PK dedupe, required-key quarantine, and configured FK checks. Example: invalid trip truck reference is DLQ'd.
12. **What is a DLQ?** Beginner: A place to inspect rejected rows. Technical: Latest-batch Parquet records gain source table, error reason, and processing time. Example: 4,952 trip rejects.
13. **How are duplicate records handled?** Beginner: One copy stays. Technical: Configured primary keys use `drop_duplicates(..., keep="last")`; duplicates are not separately quarantined. Example: trips dedup by `trip_id`.
14. **What does referential integrity mean?** Beginner: References point to real rows. Technical: Membership validation checks selected FK mappings using normalized string IDs. Example: fuel `trip_id` is compared to trip IDs.
15. **Are all relationships validated?** Beginner: No. Technical: The validation map covers trip, fuel, maintenance, and load relationships only. Example: delivery event facility links are not checked.
16. **What is fact grain?** Beginner: What one row means. Technical: Gold fact trips are one valid trip; anomaly output one flagged purchase; risk one truck. Example: do not sum trip miles after a many-purchase join without controlling duplication.
17. **What is an SCD Type 2?** Beginner: Keep old and new versions of an entity. Technical: Effective interval/current fields preserve observed attribute changes. Example: changed truck status across two runs can add a version.
18. **Is CDC implemented?** Beginner: No source change feed is used. Technical: There is no insert/update/delete log or incremental watermark; only repeated snapshot comparison for truck attributes. Example: cannot reconstruct every historical 2022 status.
19. **How does SCD snapshot tracking work?** Beginner: Compare the current truck record with previous run. Technical: Hash business key for surrogate, hash attributes, close changed current row, append a version. Example: a changed `status` changes row hash.
20. **How are deletes handled in SCD?** Beginner: They are not tracked. Technical: Missing trucks in a later input are not closed as deleted; no tombstone semantics. Example: do not claim full SCD2 CDC.
21. **How is MRI calculated?** Beginner: A weighted score of service mileage, repairs, and idle ratio. Technical: Formula weights 0.40/0.35/0.25 with bounded nonnegative mileage/repairs and idle in 0–1. Example: 12,000 / 2 / 0.5 gives ~0.683.
22. **What are MRI's limitations?** Beginner: The data does not provide all exact inputs. Technical: monthly miles substitute for since-PM mileage; idle proxy is zero for current schema; repair window is anchored to latest dataset maintenance date. Example: score is not dispatch advice.
23. **What fuel rules exist?** Beginner: Low MPG or refuel exceeds tank size. Technical: `<5.2` trip MPG and gallons > capacity (300 fallback), with optional odometer delta branch if column exists. Example: 320 gallons against a 300-gallon capacity flags.
24. **Does odometer anomaly detection run on this data?** Beginner: No, fuel CSV has no odometer field. Technical: Branch is conditional; absent column sets delta missing and produces no odometer flags. Example: explain it as dormant logic.
25. **How is cost per mile computed?** Beginner: Fuel and repair spend divided by miles. Technical: Group each by truck, fill absent cost with zero, divide combined observed cost by positive trip miles. Example: demo unit test 250 cost/100 miles = 2.5.
26. **Why pandas?** Beginner: It makes table operations straightforward. Technical: DataFrames provide CSV/parquet IO, joins, groupby, and vectorized transforms for this dataset scale. Example: used for Silver and mart building.
27. **What role does SQL play?** Beginner: Query output tables. Technical: DuckDB materializes tables and helper allows bounded SELECT queries. Example: count rows from `gold_fact_trips`.
28. **What is idempotency here?** Beginner: Repeating the same run gives stable results. Technical: source checksums skip Bronze writes; Silver/Gold/DLQ are deterministic latest-batch rebuilds. Example: demo compares output hashes after rerun.
29. **What if a run fails halfway?** Beginner: The report records an error and you rerun. Technical: exception catches, status failed, report writes, CLI exits nonzero; layer files may have been partly replaced. Example: DuckDB transaction rolls back catalog only, not prior Parquet writes.
30. **Does the pipeline support late events?** Beginner: It can include a late row when it appears in a later CSV. Technical: full refresh has no event-time watermark, correction policy, or lateness window. Example: later source file update recomputes derived outputs.
31. **What is Airflow?** Beginner: A scheduler for pipeline tasks. Technical: DAG metadata defines a daily single PythonOperator that calls the whole function. Example: one task `ingest_transform_and_publish`.
32. **Was Airflow run/deployed?** Beginner: No. Technical: DAG file is optional; Airflow is absent from requirements and no Airflow environment is configured. Example: tested path is local CLI.
33. **What retries does the DAG configure?** Beginner: None explicitly. Technical: No `default_args`/retry configuration is set in this DAG. Example: do not claim automatic retry policy.
34. **What is dbt?** Beginner: A SQL transformation framework. Technical: No dbt project/models/package are present. Example: no dbt models create FleetPulse Gold.
35. **Is Spark implemented?** Beginner: No. Technical: Processing is pandas in one Python process, not distributed Spark. Example: avoid saying Spark scales this pipeline.
36. **Is Kafka implemented?** Beginner: No. Technical: No broker, producer, consumer, or stream processing code; source is historical batch CSV. Example: Kafka could be a future ingestion path.
37. **Is Docker used?** Beginner: No. Technical: no Dockerfile/Compose; local Python and Streamlit run directly, hosted by Streamlit Cloud. Example: no container build step.
38. **How is deployment done?** Beginner: Streamlit Cloud runs the GitHub app. Technical: connected repo/branch and `dashboard/app.py` entry point; commits trigger rebuild. Example: live FleetPulse Streamlit URL.
39. **Why skip DuckDB in hosted app?** Beginner: Multiple app sessions could conflict initializing the same embedded catalog. Technical: env flag bypasses DDL/catalog writes; dashboard reads Parquet directly. Example: `FLEETPULSE_SKIP_DUCKDB=1`.
40. **How is dashboard performance handled?** Beginner: The page reads precomputed Parquet. Technical: pipeline materializes marts; app performs small in-memory aggregation and displays at most 500 anomaly rows. Example: chart does not rerun every analytics rule on each render unless refresh clicked.
41. **What is Plotly used for?** Beginner: Interactive charts. Technical: Express builds the monthly trend, risk histogram, and cost-per-mile bar chart. Example: inspect tooltips/zoom in hosted dashboard.
42. **What metrics are not implemented in dashboard?** Beginner: Many source fields aren't yet charted. Technical: no safety rates, route/customer profitability, trip completion trend, availability, or driver scorecard pages. Example: monthly source driver metrics are not visualized.
43. **What does `retrieve_context` do?** Beginner: Finds docs with matching words. Technical: paragraph token overlap score; no vectors, embeddings or generated answer. Example: ask about MRI and retrieve matching documentation.
44. **What is RAG?** Beginner: Search relevant information, then have a language model answer with it. Technical: retrieval grounding adds evidence context at generation time; this repository lacks model generation/index. Example: no operational maintenance chatbot exists.
45. **What is an embedding?** Beginner: A number vector representing text meaning. Technical: learned dense representation used for semantic similarity. Example: no embedding model/library configured here.
46. **What is Text-to-SQL?** Beginner: Convert a natural-language question to SQL. Technical: requires schema prompting, generation, parsing/validation and bounded execution; only the validation/query helper exists. Example: no NL question is translated by an LLM.
47. **How safe is the SQL gate?** Beginner: It blocks many risky statements. Technical: regex checks are not a complete parser/sandbox and do not enforce resource quotas or user authorization. Example: keep helper for local demo only.
48. **Does the project call OpenAI?** Beginner: No. Technical: no client or API invocation; `.env.example` is a placeholder. Example: core run works without API credentials.
49. **What happens if an LLM is unavailable?** Beginner: Nothing in the main project breaks because no LLM is used. Technical: AI helpers are local; there is no active enrichment fallback path. Example: batch pipeline requires no external API.
50. **What is schema evolution?** Beginner: Handling columns changing over time. Technical: no formal schema registry/contract/evolution protocol; pandas infers source dtypes and writes Parquet. Example: new nullable column may pass through but needs validation.
51. **What is partitioning?** Beginner: Split data files by values like date. Technical: reduces scanned data with pruning when query filters match partitions; not configured here. Example: one output file per table today.
52. **What is the small-file problem?** Beginner: Too many tiny files slow reads. Technical: metadata/open overhead grows with file count; current output is not many partition fragments, and no compaction exists. Example: scaling to many daily files would require compaction strategy.
53. **How would you scale the pipeline?** Beginner: Use cloud storage and distributed processing as volumes grow. Technical: first profile, batch/partition, use transactional table format and orchestrated incremental workloads; Spark is a future choice, not current code. Example: preserve same Gold contracts while replacing pandas implementation.
54. **How do you reduce cost?** Beginner: Avoid rereading unchanged sources and unnecessary cloud services. Technical: SHA-256 gated Bronze writes and local execution avoid paid runtime; however full reads/transforms still happen each run. Example: unchanged Bronze does not mean whole pipeline incremental.
55. **How are types standardized?** Beginner: Date fields are parsed. Technical: field-name based `to_datetime(errors="coerce")`; no complete schema registry/coercion contract. Example: invalid date becomes null.
56. **Does the system calculate driver safety?** Beginner: Source incidents exist but dashboard logic does not use them. Technical: no safety metric/mart or incident enrichment is implemented. Example: could add incident rate per mile with grain and exposure definitions.
57. **What tests exist?** Beginner: Four rule-focused tests. Technical: MRI, threshold flag, SQL guard, and cost-per-mile; no full cloud, DAG, CDC, or dataset-wide regression tests. Example: test report says 4 passed.
58. **How would you improve data consistency?** Beginner: Add strict table schemas and validate every relationship. Technical: enforce contracts, atomic publish/versioned paths, referential checks, metrics, and a transactional table layer. Example: current Parquet files are written before DuckDB transaction.
59. **Why not a traditional data warehouse?** Beginner: The small supplied project can run locally without provisioning a warehouse. Technical: DuckDB + Parquet is low-cost/reproducible for this batch extract; a managed warehouse may be better for concurrent governed enterprise BI. Example: this is a portfolio demo trade-off, not universal superiority.
60. **Why not Kafka?** Beginner: There is no live event feed in the provided data. Technical: Kafka adds broker, producer, consumer, operations and ordering concerns without a streaming source/use case. Example: CSV snapshots are batch inputs.
61. **Why not Delta/Iceberg?** Beginner: The project needed straightforward portable files. Technical: no transactional lakehouse catalog requirement was implemented; DuckDB manages local tables, but file-level Parquet lacks those table guarantees. Example: add Iceberg when object storage/concurrent table writers matter.
62. **How do you explain limitations honestly?** Beginner: State what works and what's a proxy. Technical: separate implemented metrics from missing event/source infrastructure and validate before operational decisions. Example: MRI is not dispatch-grade.

## 17. Scenario prompts to practice

- **Pipeline fails after Silver writes:** Explain that report is marked failed; DuckDB catalog transaction rolls back if it was active, but Parquet may be partially refreshed. Rerun can rebuild derived data. A production improvement is write to a staging/versioned directory and atomically publish only after validation.
- **Duplicate arrives:** configured PK rows keep last; add a duplicate count/quarantine metric if auditing duplicates matters.
- **Late trip arrives:** next full refresh can include it; no watermark/correction window exists. Define event-time semantics before incremental processing.
- **Truck status changes:** changed snapshot hash can create a version with processing-time effective boundary; input lacks complete history and deleted-row handling.
- **Schema adds a column:** CSV reader may infer and pass it through, but there is no explicit schema contract or compatibility review; test downstream joins and types.
- **LLM API goes down:** no active LLM is on the critical path. For a future integration, add bounded retries, deterministic fallback, and observable failure status only after specifying user expectations.
- **Dashboard feels slow:** identify whether bottleneck is startup pipeline, Parquet load, rendering, or network; current tables are precomputed and anomaly table limited to 500. Consider Streamlit caching and durable precomputed outputs after measuring; neither is currently used.
- **Need real-time MPG:** add a telemetry/fuel event source and event-time logic; current batch trip MPG cannot provide continuous detection.
- **Need trustworthy maintenance dispatch score:** obtain odometer at service/fill-up, time-bounded repair definitions, and idle telemetry; validate score against outcomes before control use.
- **Need secure Text-to-SQL:** don't rely on regex alone; use a SQL parser/AST allowlist, read-only least privilege, query time/row/resource caps, approved views, and auditing. These are recommendations, not current implementation.

## 18. Architecture trade-offs and sensible next steps

**Trade-off Hinglish mein:** Is historical dataset ke liye stack simple, low-cost aur repeatable hai. Real-time data, zyada concurrent users, durable cloud storage, ya full change history chahiye toh naye components ki need justify hogi. Har technology add karna goal nahi; pehle actual workload need samajhni chahiye.

The stack is intentionally small: Python/pandas is approachable and fits the supplied dataset; Parquet is portable and analytical; DuckDB avoids a separate database service for local work; Streamlit makes a quick operational review page; GitHub plus Streamlit Cloud provides simple hosted updates. The trade-off is one-process batch execution and local/ephemeral file storage, with limited concurrency and no robust event history.

Potential improvements in sequence: (1) complete data contracts and FK rules, include duplicate and date-quality counts; (2) atomic/versioned layer publication and reproducible input versioning; (3) persistent object storage and a transactional table format if concurrent cloud data is needed; (4) real telemetry/CDC source plus event-time, correction, and delete semantics; (5) split Airflow tasks with retry/alert/monitoring and a deployed scheduler; (6) production-grade secret, access, and SQL controls; (7) only then add tested LLM enrichment/RAG with evaluation and citations if a real user need exists.

When discussing Spark, Kafka, dbt, Docker, Delta/Iceberg, vector databases, or managed warehouses, frame them as alternatives or future architecture decisions. They are not technologies running in this repository.

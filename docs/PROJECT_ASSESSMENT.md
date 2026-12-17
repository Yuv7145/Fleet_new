# Project assessment

## Initial state and runtime

The working directory was empty. The supplied archive was extracted to `data/raw`. Python 3.12.1, Git, Java 17, DuckDB, pandas, PyArrow, Streamlit, Plotly, and pytest are available. Docker is not installed. PySpark, Delta Lake, and PyIceberg are unavailable.

## Dataset inventory

The archive has 15 members: 14 CSVs plus `DATABASE_SCHEMA.txt`. Counts below are measured from the extracted CSVs.

| Table | Rows |
|---|---:|
| customers | 200 |
| delivery_events | 170,820 |
| driver_monthly_metrics | 4,464 |
| drivers | 150 |
| facilities | 50 |
| fuel_purchases | 196,442 |
| loads | 85,410 |
| maintenance_records | 2,920 |
| routes | 58 |
| safety_incidents | 170 |
| trailers | 180 |
| trips | 85,410 |
| truck_utilization_metrics | 3,312 |
| trucks | 120 |
| **Total CSV records** | **549,706** |

The challenge brief says 15 relational tables and estimates 92 trucks and 120+ drivers. The archive instead has 14 CSV tables, 120 trucks, and 150 drivers. Trip and fuel counts closely match the stated 85,000 and 196,000; maintenance is 2,920. Main operating dates span 2022-01-01 through 2024-12-31; fuel purchases extend to 2025-01-02.

Configured primary keys are unique in the source tables. Trips have 1,672 missing truck IDs, 1,714 missing driver IDs, and 1,680 missing trailer IDs. Fuel purchases have 3,880 missing truck IDs and 3,988 missing driver IDs. Safety incidents have one missing truck and one missing driver. Driver termination dates are blank for 124 current/active records. The supplied fuel schema has no odometer-reading column.

The verified run processed all 549,706 source rows. It quarantined 4,952 trips and 7,774 fuel purchases for missing/orphan required references, leaving 80,458 Gold trip rows and 188,668 Silver fuel rows. It produced 17,763 fuel alert rows and marked 68 trucks high risk using the documented proxy inputs. The DLQ represents the latest batch and is replaced on rerun to keep quarantine outputs idempotent.

## Architecture and reusable components

There was no existing code to reuse. The implementation is a local batch pipeline: CSV → checksum-tracked Bronze Parquet → standardized Silver Parquet and DLQ → Gold Parquet and DuckDB catalog → Streamlit. The source files remain unchanged. The DuckDB catalog provides ACID transactions for catalog table refreshes, but the Parquet layer files are not Delta or Iceberg tables.

## Remaining gaps versus challenge

No telemetry event stream, source CDC log, daily odometer/idle observations, or complete historical truck changes are present. Therefore streaming, true CDC reconstruction, precise MRI inputs, Kafka/Airflow operation, RAG, and text-to-SQL are not represented as working features. Docker was unavailable, and no containers were started. The implementation documents these limits and runs the available historical batch analytics locally.

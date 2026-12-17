# Pipeline guide

Run `python scripts/run_pipeline.py` from the repository root. The script reads each available CSV under `data/raw`, creates a run ID, writes Bronze snapshots, validates Silver records, calculates Gold analytics, refreshes the DuckDB catalog in a transaction, then writes a JSON report under `data/reports`.

The run report records per-table input/output/rejected counts, uniqueness checks, Gold output counts, duration, and errors. `data/reports/latest.json` identifies the most recent run. Failed runs return a non-zero status through the script. DLQ files contain source records and rejection reasons.

Reruns are safe for unchanged CSV inputs. Bronze only changes when its source checksum changes. Derived Silver and Gold outputs are full refreshes. The optional `dags/fleetpulse_batch.py` wraps the same batch entry point in Airflow; Airflow is not installed or running in the current environment.

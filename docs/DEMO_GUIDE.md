# FleetPulse hands-on demo

## One-command end-to-end demo

From the project root, run:

```powershell
python scripts/demo.py
```

This runs the complete pipeline twice using the supplied CSV files. It checks ingestion totals, Silver reference validation, DLQ counts, Gold analytics, truck SCD keys, MRI and fuel business rules, the read-only SQL guard, and unchanged Gold/DLQ outputs on an identical rerun. It takes about 20 seconds on the inspected machine. A faster one-pass check is `python scripts/demo.py --single-run`.

The expected source is 549,706 records. Expected output for this dataset is 80,458 valid trip rows, 188,668 valid fuel purchases, 4,952 quarantined trips, and 7,774 quarantined fuel purchases. Gold currently reports 17,763 fuel alert rows and 68 high-risk trucks; maintenance risk uses documented source proxies and must not be used as live dispatch advice.

## Explore the dashboard

Start the pipeline and dashboard:

```powershell
python scripts/run_pipeline.py
streamlit run dashboard/app.py
```

Open the local URL printed by Streamlit (normally `http://localhost:8501`). Review the monthly trip trend, cost per mile chart, fuel anomaly queue, and maintenance-risk table. The dashboard reads the generated Gold files in `data/gold/`.

## Run the unit suite

```powershell
python -m pytest -q
```

Expected result: four passing tests. `data/reports/latest.json` contains the detailed counts and duration for the latest pipeline run.

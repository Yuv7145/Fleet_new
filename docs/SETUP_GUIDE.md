# Setup guide

Use Python 3.10 or newer. Create a virtual environment, install `requirements.txt`, run `python scripts/run_pipeline.py`, and launch `streamlit run dashboard/app.py`. The local pipeline requires no account, cloud credentials, paid service, Docker, or external API key. Set `FLEETPULSE_RAW` and `FLEETPULSE_DATA` to use alternate input/output directories.

Run `python -m pytest -q` for unit tests. The current environment has Docker unavailable; Airflow and cloud services are optional and are not part of the local run.

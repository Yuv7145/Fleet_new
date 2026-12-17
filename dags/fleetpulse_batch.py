"""Optional Airflow wrapper. Install Airflow separately to use this DAG."""
from datetime import datetime
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from airflow import DAG
from airflow.operators.python import PythonOperator
from fleetpulse.pipeline import run_pipeline

with DAG(
    dag_id="fleetpulse_local_batch",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["fleetpulse", "local-batch"],
) as dag:
    PythonOperator(task_id="ingest_transform_and_publish", python_callable=run_pipeline)

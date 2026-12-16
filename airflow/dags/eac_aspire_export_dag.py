from __future__ import annotations

import os
import sys
from datetime import datetime

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

# ETLScripts-main is mounted at /opt/airflow/project by docker-compose.
PROJECT_ROOT = os.environ.get("PROJECT_ROOT", "/opt/airflow/project")
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)


def run_export_aspire_eac_data(**context):
    """Run the ASPIRE EAC CSV export from the ETL package."""
    from etl.CSV_FIle_Exporters.EACDataExport import export_aspire_eac_data

    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run and dag_run.conf else {}

    cutoff_str = conf.get("cutoff_datetime")
    cutoff_datetime = datetime.fromisoformat(cutoff_str) if cutoff_str else None

    filename = conf.get("filename")
    output_path = export_aspire_eac_data(
        cutoff_datetime=cutoff_datetime,
        filename=filename,
    )

    print(f"ASPIRE EAC export completed: {output_path}")


with DAG(
    dag_id="eac_aspire_export_dag",
    description="Run export_aspire_eac_data from etl/CSV_FIle_Exporters/EACDataExport.py",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["eac", "aspire", "etl"],
    default_args={"owner": "etl", "retries": 1},
) as dag:
    run_export = PythonOperator(
        task_id="run_export_aspire_eac_data",
        python_callable=run_export_aspire_eac_data,
    )

    run_export


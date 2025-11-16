from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from etl_core.config.loader import load_pipeline_config
from etl_core.orchestration.runner import run_job


PIPELINE_NAME = "products_bronze_silver_gold"


with DAG(
    dag_id="products_bronze_silver_gold",
    description="Products pipeline: raw bronze -> silver -> gold.",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["etl", "products"],
) as dag:
    pipeline_config = load_pipeline_config(PIPELINE_NAME)

    airflow_tasks = {}
    for job in pipeline_config.jobs:
        airflow_tasks[job.name] = PythonOperator(
            task_id=job.name,
            python_callable=run_job,
            op_kwargs={
                "pipeline_name": PIPELINE_NAME,
                "job_name": job.name,
            },
        )

    # Set dependencies according to pipeline configuration.
    for job in pipeline_config.jobs:
        for dep in job.depends_on:
            airflow_tasks[dep] >> airflow_tasks[job.name]

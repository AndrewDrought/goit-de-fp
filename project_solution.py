"""Part 2, stage 4. Sequential Spark jobs orchestrated by Airflow."""
import os
from datetime import datetime, timezone
from pathlib import Path
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

PROJECT = Path(os.environ.get('FP_PROJECT_DIR', str(Path(__file__).resolve().parent)))
DATA = os.environ.get('FP_DATA_ROOT', str(PROJECT / 'data'))

with DAG('zasukha_final_project', start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
         schedule=None, catchup=False, max_active_runs=1,
         tags=['final-project', 'spark', 'zasukha']) as dag:
    tasks = []
    for stage in ('landing_to_bronze', 'bronze_to_silver', 'silver_to_gold'):
        tasks.append(SparkSubmitOperator(
            task_id=stage, application=str(PROJECT / f'{stage}.py'),
            conn_id='spark_default', py_files=str(PROJECT / 'common.py'),
            application_args=['--data-root', DATA],
            driver_memory='1g', executor_memory='1g',
            conf={'spark.sql.shuffle.partitions': '2', 'spark.ui.showConsoleProgress': 'false'},
            verbose=True))
    tasks[0] >> tasks[1] >> tasks[2]

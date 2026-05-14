from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from processing.silver_processor import SilverProcessor


def _run_silver_processing(**_context):
    return SilverProcessor().process_all()


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="silver_processing_dag",
    default_args=default_args,
    description="Process bronze MinIO objects into cleaned silver and load into Postgres",
    start_date=datetime(2024, 1, 1),
    schedule="*/30 * * * *",
    catchup=False,
    tags=["processing", "silver", "quality"],
) as dag:
    silver_processing = PythonOperator(
        task_id="run_silver_processing",
        python_callable=_run_silver_processing,
    )

    silver_processing

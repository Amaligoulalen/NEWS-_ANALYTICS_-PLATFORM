from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from ingestion.batch_ingestor import run_batch_ingestion


def _run_batch_ingestion(**_context):
    return run_batch_ingestion()


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="batch_ingestion_dag",
    default_args=default_args,
    description="Batch scrape real news websites and store raw JSON to MinIO bronze",
    start_date=datetime(2024, 1, 1),
    schedule="0 */6 * * *",
    catchup=False,
    tags=["ingestion", "bronze", "batch"],
) as dag:
    batch_ingestion = PythonOperator(
        task_id="run_batch_ingestion",
        python_callable=_run_batch_ingestion,
    )

    batch_ingestion

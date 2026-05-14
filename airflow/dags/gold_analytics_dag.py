from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from processing.gold_processor import GoldProcessor


def _run_gold_analytics(**_context):
    return GoldProcessor().run()


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


with DAG(
    dag_id="gold_analytics_dag",
    default_args=default_args,
    description="Compute gold analytics from Postgres articles and write gold tables + MinIO snapshot",
    start_date=datetime(2024, 1, 1),
    schedule="0 * * * *",
    catchup=False,
    tags=["processing", "gold", "analytics"],
) as dag:
    gold_analytics = PythonOperator(
        task_id="run_gold_analytics",
        python_callable=_run_gold_analytics,
    )

    gold_analytics

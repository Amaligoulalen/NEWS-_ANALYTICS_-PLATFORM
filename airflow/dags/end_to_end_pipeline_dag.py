from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from ingestion.batch_ingestor import MAX_ARTICLES_PER_SOURCE, SCRAPERS
from processing.gold_processor import GoldProcessor
from processing.silver_processor import SilverProcessor
from streaming.kafka_consumer import KafkaNewsConsumer
from streaming.kafka_producer import KafkaNewsProducer


def _produce_news_to_kafka(**_context):
    producer = KafkaNewsProducer()
    try:
        total = 0
        for scraper in SCRAPERS:
            scraped = scraper.scrape()
            for art in scraped:
                art["ingestion_layer"] = "stream"
            total += producer.send_articles(scraped[:MAX_ARTICLES_PER_SOURCE])
        return {"produced": total}
    finally:
        producer.close()


def _consume_kafka_to_minio(**_context):
    consumer = KafkaNewsConsumer()
    try:
        return consumer.consume_to_minio(
            max_messages=200,
            timeout_seconds=30,
        )
    finally:
        consumer.close()


def _run_silver(**_context):
    return SilverProcessor().process_all()


def _run_gold(**_context):
    return GoldProcessor().run()


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}


with DAG(
    dag_id="end_to_end_pipeline_dag",
    default_args=default_args,
    description="End-to-end pipeline: scrape -> Kafka -> MinIO bronze -> silver -> gold -> Postgres -> Grafana",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["end-to-end"],
) as dag:
    produce = PythonOperator(
        task_id="produce_news_to_kafka",
        python_callable=_produce_news_to_kafka,
    )

    consume = PythonOperator(
        task_id="consume_kafka_to_minio",
        python_callable=_consume_kafka_to_minio,
    )

    silver = PythonOperator(
        task_id="run_silver_processing",
        python_callable=_run_silver,
    )

    gold = PythonOperator(
        task_id="run_gold_analytics",
        python_callable=_run_gold,
    )

    produce >> consume >> silver >> gold

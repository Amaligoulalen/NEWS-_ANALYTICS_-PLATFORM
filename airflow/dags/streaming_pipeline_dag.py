import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from ingestion.batch_ingestor import MAX_ARTICLES_PER_SOURCE, SCRAPERS
from streaming.kafka_consumer import KafkaNewsConsumer
from streaming.kafka_producer import KafkaNewsProducer


def _produce_news_to_kafka(**_context):
    producer = KafkaNewsProducer()
    summary = {}
    try:
        for scraper in SCRAPERS:
            source = scraper.source_name
            scraped = scraper.scrape()
            for art in scraped:
                art["ingestion_layer"] = "stream"
            produced = producer.send_articles(scraped[:MAX_ARTICLES_PER_SOURCE])
            summary[source] = produced
        summary["total"] = sum(v for k, v in summary.items() if k != "total")
        return summary
    finally:
        producer.close()


def _consume_kafka_to_minio(**_context):
    max_messages = int(os.getenv("STREAM_MAX_MESSAGES", "200"))
    timeout_seconds = int(os.getenv("STREAM_TIMEOUT_SECONDS", "30"))
    consumer = KafkaNewsConsumer()
    try:
        return consumer.consume_to_minio(max_messages=max_messages, timeout_seconds=timeout_seconds)
    finally:
        consumer.close()


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}


with DAG(
    dag_id="streaming_pipeline_dag",
    default_args=default_args,
    description="Stream real scraped articles through Kafka and store raw JSON to MinIO bronze",
    start_date=datetime(2024, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    tags=["streaming", "kafka", "bronze"],
) as dag:
    produce = PythonOperator(
        task_id="produce_news_to_kafka",
        python_callable=_produce_news_to_kafka,
    )

    consume = PythonOperator(
        task_id="consume_kafka_to_minio",
        python_callable=_consume_kafka_to_minio,
    )

    produce >> consume

from streaming.kafka_consumer import KafkaNewsConsumer
from streaming.kafka_producer import KafkaNewsProducer, produce_from_scrapers

__all__ = ["KafkaNewsConsumer", "KafkaNewsProducer", "produce_from_scrapers"]

"""
Configuration module for Kafka streaming system.
Loads environment variables and provides centralized configuration.
"""
import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()


class KafkaConfig:
    """Kafka configuration settings."""
    
    BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    TOPIC_PRODUCT_EVENTS = os.getenv('KAFKA_TOPIC_PRODUCT_EVENTS', 'product-events')
    TOPIC_USER_EVENTS = os.getenv('KAFKA_TOPIC_USER_EVENTS', 'user-events')
    TOPIC_PURCHASES = os.getenv('KAFKA_TOPIC_PURCHASES', 'purchases')


class ProducerConfig:
    """Producer configuration settings."""
    
    BATCH_SIZE = int(os.getenv('PRODUCER_BATCH_SIZE', '10'))
    SLEEP_INTERVAL = float(os.getenv('PRODUCER_SLEEP_INTERVAL', '1.0'))


class ConsumerConfig:
    """Consumer configuration settings."""
    
    GROUP_ID = os.getenv('CONSUMER_GROUP_ID', 'kafka-analytics-group')
    AUTO_OFFSET_RESET = os.getenv('CONSUMER_AUTO_OFFSET_RESET', 'earliest')


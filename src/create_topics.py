"""
Script to create Kafka topics with appropriate configuration.
"""
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from config import KafkaConfig


def create_topics():
    """Create Kafka topics if they don't exist."""
    admin_client = KafkaAdminClient(
        bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
        client_id='topic-creator'
    )
    
    topics = [
        NewTopic(
            name=KafkaConfig.TOPIC_PRODUCT_EVENTS,
            num_partitions=3,
            replication_factor=1
        ),
        NewTopic(
            name=KafkaConfig.TOPIC_USER_EVENTS,
            num_partitions=2,
            replication_factor=1
        ),
        NewTopic(
            name=KafkaConfig.TOPIC_PURCHASES,
            num_partitions=2,
            replication_factor=1
        )
    ]
    
    try:
        result = admin_client.create_topics(new_topics=topics, validate_only=False)
        print("✓ Topics created successfully:")
        for topic_name, future in result.items():
            try:
                future.result()  # Wait for topic creation
                print(f"   - {topic_name}")
            except TopicAlreadyExistsError:
                print(f"   - {topic_name} (already exists)")
    except Exception as e:
        print(f"✗ Error creating topics: {e}")
    finally:
        admin_client.close()


if __name__ == '__main__':
    create_topics()


"""
Kafka Producer for generating product interaction events.
Simulates real-time user behavior patterns.
"""
import json
import time
import random
from typing import Dict, Any
from kafka import KafkaProducer
from kafka.errors import KafkaError

from config import KafkaConfig, ProducerConfig
from utils import (
    load_json_file,
    generate_event_id,
    get_current_timestamp,
    select_random_user,
    select_random_product,
    generate_event_type
)


class ProductEventProducer:
    """
    Producer class for generating and sending product interaction events to Kafka.
    """
    
    def __init__(self, bootstrap_servers: str = None):
        """
        Initialize the Kafka producer.
        
        Args:
            bootstrap_servers: Kafka broker address (defaults to config)
        """
        self.bootstrap_servers = bootstrap_servers or KafkaConfig.BOOTSTRAP_SERVERS
        self.topic = KafkaConfig.TOPIC_PRODUCT_EVENTS
        
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',  # Wait for all replicas to acknowledge
                retries=3,
                max_in_flight_requests_per_connection=1
            )
            print(f"✓ Producer connected to Kafka at {self.bootstrap_servers}")
        except KafkaError as e:
            print(f"✗ Failed to connect to Kafka: {e}")
            raise
    
    def create_product_event(self, user: Dict[str, Any], product: Dict[str, Any]) -> Dict[str, Any]:
        """
        Create a product interaction event.
        
        Args:
            user: User dictionary
            product: Product dictionary
            
        Returns:
            Event dictionary with all required fields
        """
        event_type = generate_event_type()
        
        event = {
            'event_id': generate_event_id(),
            'timestamp': get_current_timestamp(),
            'event_type': event_type,
            'user_id': user['user_id'],
            'user_name': user['name'],
            'user_region': user['region'],
            'user_customer_type': user['customer_type'],
            'product_id': product['product_id'],
            'product_name': product['name'],
            'product_category': product['category'],
            'product_price': product['price'],
            'product_brand': product['brand']
        }
        
        return event
    
    def send_event(self, event: Dict[str, Any]) -> bool:
        """
        Send a single event to Kafka topic.
        
        Args:
            event: Event dictionary to send
            
        Returns:
            True if successful, False otherwise
        """
        try:
            # Use product_id as key for partitioning (events for same product go to same partition)
            future = self.producer.send(
                self.topic,
                key=event['product_id'],
                value=event
            )
            
            # Wait for the message to be sent (optional, for synchronous behavior)
            # record_metadata = future.get(timeout=10)
            # print(f"Event sent to {record_metadata.topic}[{record_metadata.partition}]")
            
            return True
        except KafkaError as e:
            print(f"✗ Error sending event: {e}")
            return False
    
    def run(self, num_events: int = None, duration: int = None):
        """
        Run the producer to generate and send events.
        
        Args:
            num_events: Number of events to generate (None for infinite)
            duration: Duration in seconds to run (None for infinite)
        """
        # Load data files
        try:
            products = load_json_file('data/products.json')
            users = load_json_file('data/users.json')
            print(f"✓ Loaded {len(products)} products and {len(users)} users")
        except Exception as e:
            print(f"✗ Error loading data files: {e}")
            return
        
        event_count = 0
        start_time = time.time()
        
        print(f"\n🚀 Starting producer...")
        print(f"   Topic: {self.topic}")
        print(f"   Batch size: {ProducerConfig.BATCH_SIZE}")
        print(f"   Sleep interval: {ProducerConfig.SLEEP_INTERVAL}s\n")
        
        try:
            while True:
                # Check if we've reached the event limit
                if num_events and event_count >= num_events:
                    break
                
                # Check if we've exceeded the duration
                if duration and (time.time() - start_time) >= duration:
                    break
                
                # Generate and send a batch of events
                for _ in range(ProducerConfig.BATCH_SIZE):
                    user = select_random_user(users)
                    product = select_random_product(products)
                    event = self.create_product_event(user, product)
                    
                    if self.send_event(event):
                        event_count += 1
                        print(f"📤 Event #{event_count}: {event['event_type']} - {event['product_name']} by {event['user_name']}")
                
                # Flush to ensure messages are sent
                self.producer.flush()
                
                # Sleep between batches
                time.sleep(ProducerConfig.SLEEP_INTERVAL)
                
        except KeyboardInterrupt:
            print("\n\n⚠️  Producer interrupted by user")
        finally:
            # Close the producer
            self.producer.close()
            print(f"\n✓ Producer closed. Total events sent: {event_count}")


def main():
    """Main function to run the producer."""
    producer = ProductEventProducer()
    
    # Run indefinitely until interrupted
    # You can modify this to run for a specific number of events or duration
    producer.run()


if __name__ == '__main__':
    main()


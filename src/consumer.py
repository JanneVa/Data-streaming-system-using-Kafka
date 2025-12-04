"""
Kafka Consumer for processing product interaction events in real-time.
Calculates metrics and performs user segmentation analysis.
"""
import json
from collections import defaultdict
from typing import Dict, Any, DefaultDict
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from tabulate import tabulate

from config import KafkaConfig, ConsumerConfig
from utils import get_current_timestamp


class ProductEventConsumer:
    """
    Consumer class for processing product interaction events and calculating metrics.
    """
    
    def __init__(self, bootstrap_servers: str = None):
        """
        Initialize the Kafka consumer.
        
        Args:
            bootstrap_servers: Kafka broker address (defaults to config)
        """
        self.bootstrap_servers = bootstrap_servers or KafkaConfig.BOOTSTRAP_SERVERS
        self.topic = KafkaConfig.TOPIC_PRODUCT_EVENTS
        
        # Metrics storage
        self.event_counts: DefaultDict[str, int] = defaultdict(int)
        self.product_views: DefaultDict[str, int] = defaultdict(int)
        self.region_stats: DefaultDict[str, DefaultDict[str, int]] = defaultdict(lambda: defaultdict(int))
        self.customer_type_stats: DefaultDict[str, DefaultDict[str, int]] = defaultdict(lambda: defaultdict(int))
        self.total_events = 0
        
        try:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=ConsumerConfig.GROUP_ID,
                auto_offset_reset=ConsumerConfig.AUTO_OFFSET_RESET,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                enable_auto_commit=True,
                consumer_timeout_ms=1000  # Timeout for polling
            )
            print(f"✓ Consumer connected to Kafka at {self.bootstrap_servers}")
            print(f"✓ Subscribed to topic: {self.topic}")
            print(f"✓ Consumer group: {ConsumerConfig.GROUP_ID}\n")
        except KafkaError as e:
            print(f"✗ Failed to connect to Kafka: {e}")
            raise
    
    def process_event(self, event: Dict[str, Any]):
        """
        Process a single event and update metrics.
        
        Args:
            event: Event dictionary
        """
        self.total_events += 1
        event_type = event.get('event_type', 'unknown')
        product_id = event.get('product_id', 'unknown')
        product_name = event.get('product_name', 'unknown')
        user_region = event.get('user_region', 'unknown')
        customer_type = event.get('user_customer_type', 'unknown')
        
        # Update event type counts
        self.event_counts[event_type] += 1
        
        # Update product view counts (only for view events)
        if event_type == 'view':
            self.product_views[product_name] += 1
        
        # Update region statistics
        self.region_stats[user_region][event_type] += 1
        
        # Update customer type statistics
        self.customer_type_stats[customer_type][event_type] += 1
        
        # Print event details
        print(f" Event #{self.total_events}: [{event_type.upper()}] {product_name} - "
              f"User: {event.get('user_name', 'unknown')} ({user_region}, {customer_type})")
    
    def display_metrics(self):
        """Display calculated metrics in a formatted table."""
        print("\n" + "="*80)
        print(" REAL-TIME METRICS DASHBOARD")
        print("="*80)
        
        # Event counts by type
        print("\n1. Event Counts by Type:")
        event_table = [[event_type, count] for event_type, count in sorted(self.event_counts.items())]
        print(tabulate(event_table, headers=['Event Type', 'Count'], tablefmt='grid'))
        
        # Top viewed products
        print("\n2. Top Viewed Products:")
        sorted_products = sorted(self.product_views.items(), key=lambda x: x[1], reverse=True)[:10]
        product_table = [[i+1, product, views] for i, (product, views) in enumerate(sorted_products)]
        print(tabulate(product_table, headers=['Rank', 'Product', 'Views'], tablefmt='grid'))
        
        # Region segmentation
        print("\n3. Event Distribution by Region:")
        region_data = []
        for region, events in self.region_stats.items():
            total = sum(events.values())
            region_data.append([region, total, events.get('view', 0), 
                              events.get('add_to_cart', 0), events.get('remove_from_cart', 0)])
        print(tabulate(region_data, headers=['Region', 'Total', 'Views', 'Add to Cart', 'Remove from Cart'], 
                      tablefmt='grid'))
        
        # Customer type segmentation
        print("\n4. Event Distribution by Customer Type:")
        customer_data = []
        for customer_type, events in self.customer_type_stats.items():
            total = sum(events.values())
            customer_data.append([customer_type, total, events.get('view', 0),
                                 events.get('add_to_cart', 0), events.get('remove_from_cart', 0)])
        print(tabulate(customer_data, headers=['Customer Type', 'Total', 'Views', 'Add to Cart', 'Remove from Cart'],
                      tablefmt='grid'))
        
        # Summary
        print(f"\n Total Events Processed: {self.total_events}")
        print("="*80 + "\n")
    
    def run(self, display_interval: int = 10):
        """
        Run the consumer to process events.
        
        Args:
            display_interval: Number of events between metric displays
        """
        print(" Starting consumer...")
        print("   Press Ctrl+C to stop\n")
        
        try:
            while True:
                # Poll for messages
                message_batch = self.consumer.poll(timeout_ms=1000)
                
                if not message_batch:
                    continue
                
                # Process each message
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        event = message.value
                        self.process_event(event)
                        
                        # Display metrics periodically
                        if self.total_events % display_interval == 0:
                            self.display_metrics()
                
        except KeyboardInterrupt:
            print("\n\n  Consumer interrupted by user")
        finally:
            # Display final metrics
            print("\n" + "="*80)
            print(" FINAL METRICS")
            print("="*80)
            self.display_metrics()
            
            # Close the consumer
            self.consumer.close()
            print("✓ Consumer closed")


def main():
    """Main function to run the consumer."""
    consumer = ProductEventConsumer()
    consumer.run(display_interval=10)


if __name__ == '__main__':
    main()


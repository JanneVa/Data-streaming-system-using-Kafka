# Real-Time Data Streaming System with Apache Kafka

A comprehensive real-time data streaming system using Apache Kafka to simulate, visualize, and analyze user behavior patterns, demonstrating information model visualization techniques.

##  Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Project Structure](#project-structure)
- [Data Models](#data-models)
- [Features](#features)
- [Monitoring and Visualization](#monitoring-and-visualization)
- [Extending the System](#extending-the-system)

## 🎯 Overview

This project implements a distributed event-driven architecture using Apache Kafka to:

- **Simulate** real-time product interaction events (views, add-to-cart, remove-from-cart)
- **Process** event streams in real-time with multiple consumers
- **Analyze** user behavior patterns across different segments
- **Visualize** data flows and metrics through Kafka UI
- **Demonstrate** scalable streaming architecture patterns

## 🏗️ Architecture

### System Components

```
┌─────────────┐     ┌──────────────┐     ┌─────────────┐
│  Producers  │────▶│ Kafka Broker │────▶│  Consumers  │
│  (Python)   │     │   (Docker)    │     │   (Python)   │
└─────────────┘     └──────────────┘     └─────────────┘
                            │
                            ▼
                    ┌──────────────┐
                    │   Kafka UI   │
                    │  (Port 8080) │
                    └──────────────┘
```

### Topics Structure

- **product-events**: Main topic for product interaction events (3 partitions)
- **user-events**: User-related events (2 partitions)
- **purchases**: Purchase completion events (2 partitions)

### Event Flow

1. **Producers** generate product interaction events with realistic user behavior patterns
2. **Kafka** distributes events across partitions for parallel processing
3. **Consumers** process events in real-time, calculating metrics and performing segmentation
4. **Kafka UI** provides visualization of topics, partitions, and message flow

## 📦 Prerequisites

- **Docker** and **Docker Compose** (for Kafka infrastructure)
- **Python 3.8+** (for producers and consumers)
- **pip** or **conda** (for Python package management)

## 🚀 Installation

### Quick Setup (Automated)

Run the setup script for automated installation:

```bash
cd "Visual Modeling for Info/KFK"
./setup.sh
```

This script will:
- Check prerequisites (Python, Docker, Docker Compose)
- Create a Python virtual environment
- Install all dependencies
- Create the `.env` configuration file

### Manual Setup

### 1. Clone or Navigate to Project Directory

```bash
cd "Visual Modeling for Info/KFK"
```

### 2. Set Up Python Environment

#### Using venv (Recommended):

```bash
python3 -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

#### Using conda:

```bash
conda create -n kafka-env python=3.9
conda activate kafka-env
pip install -r requirements.txt
```

### 3. Configure Environment Variables

Create a `.env` file in the project root:

```bash
cp .env.example .env  # If .env.example exists, or create manually
```

Edit `.env` with your configuration:

```env
# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC_PRODUCT_EVENTS=product-events
KAFKA_TOPIC_USER_EVENTS=user-events
KAFKA_TOPIC_PURCHASES=purchases

# Producer Configuration
PRODUCER_BATCH_SIZE=10
PRODUCER_SLEEP_INTERVAL=1.0

# Consumer Configuration
CONSUMER_GROUP_ID=kafka-analytics-group
CONSUMER_AUTO_OFFSET_RESET=earliest
```

### 4. Start Kafka Infrastructure

```bash
docker-compose up -d
```

This starts:
- **Zookeeper** (port 2181)
- **Kafka Broker** (port 9092)
- **Kafka UI** (port 8080)

Wait 30-60 seconds for services to initialize.

### 5. Create Topics (Optional)

Topics are auto-created, but you can explicitly create them:

```bash
python src/create_topics.py
```

## ⚙️ Configuration

### Environment Variables

All configuration is managed through the `.env` file:

- `KAFKA_BOOTSTRAP_SERVERS`: Kafka broker address
- `KAFKA_TOPIC_*`: Topic names
- `PRODUCER_BATCH_SIZE`: Events per batch
- `PRODUCER_SLEEP_INTERVAL`: Seconds between batches
- `CONSUMER_GROUP_ID`: Consumer group identifier
- `CONSUMER_AUTO_OFFSET_RESET`: Offset reset policy (earliest/latest)

### Data Files

- `data/products.json`: Product catalog (8+ products)
- `data/users.json`: User database with segmentation (region, customer type)

## 💻 Usage

### Start Kafka Infrastructure

```bash
docker-compose up -d
```

### Run a Single Producer

```bash
python src/producer.py
```

The producer will continuously generate events until interrupted (Ctrl+C).

### Run Multiple Producers Concurrently

```bash
python run_producers.py [num_producers]
```

Example:
```bash
python run_producers.py 3  # Run 3 producers concurrently
```

### Run Consumer

In a separate terminal:

```bash
python src/consumer.py
```

The consumer will:
- Process events in real-time
- Calculate metrics (event counts, top products)
- Perform user segmentation analysis
- Display metrics every 10 events

### Access Kafka UI

Open your browser and navigate to:
```
http://localhost:8080
```

You can:
- View all topics and partitions
- Browse messages in real-time
- Monitor consumer groups
- Inspect message content and metadata

### Stop Services

```bash
docker-compose down
```

## Project Structure

```
KFK/
├── docker-compose.yml          # Docker services configuration
├── requirements.txt            # Python dependencies
├── .env                        # Environment variables (create from .env.example)
├── README.md                   # This file
├── run_producers.py           # Script to run multiple producers
├── data/
│   ├── products.json          # Product catalog
│   └── users.json             # User database
└── src/
    ├── __init__.py
    ├── config.py              # Configuration management
    ├── utils.py               # Utility functions
    ├── producer.py            # Kafka producer implementation
    ├── consumer.py            # Kafka consumer implementation
    └── create_topics.py       # Topic creation script
```

##  Data Models

### Product Event Schema

```json
{
  "event_id": "uuid",
  "timestamp": "ISO 8601",
  "event_type": "view | add_to_cart | remove_from_cart",
  "user_id": "U001",
  "user_name": "Alice Johnson",
  "user_region": "North America",
  "user_customer_type": "Premium",
  "product_id": "P001",
  "product_name": "Wireless Bluetooth Headphones",
  "product_category": "Electronics",
  "product_price": 79.99,
  "product_brand": "TechSound"
}
```

### Product Schema

```json
{
  "product_id": "P001",
  "name": "Product Name",
  "category": "Category",
  "price": 79.99,
  "brand": "Brand Name",
  "rating": 4.5
}
```

### User Schema

```json
{
  "user_id": "U001",
  "name": "User Name",
  "email": "user@email.com",
  "region": "North America | Europe | Asia Pacific",
  "customer_type": "Premium | Standard",
  "age": 32,
  "registration_date": "2022-01-15"
}
```

##  Features

### 1. Event Generation
- **Multiple event types**: view, add_to_cart, remove_from_cart
- **Realistic patterns**: Weighted probabilities (60% views, 30% add, 10% remove)
- **Concurrent streams**: Multiple producers generating events simultaneously
- **User segmentation**: Events from different regions and customer types

### 2. Real-Time Processing
- **Event consumption**: Process events as they arrive
- **Metrics calculation**: 
  - Event counts by type
  - Top viewed products
  - Regional distribution
  - Customer type analysis
- **Live dashboard**: Metrics displayed in formatted tables

### 3. Scalability
- **Partitioning**: Events distributed across partitions for parallel processing
- **Consumer groups**: Multiple consumers can process different partitions
- **Horizontal scaling**: Add more producers/consumers as needed

### 4. Visualization
- **Kafka UI**: Web-based interface for monitoring
- **Real-time metrics**: Consumer displays live statistics
- **Message inspection**: View event content and metadata

##  Monitoring and Visualization

### Kafka UI Dashboard

Access at `http://localhost:8080`:

1. **Topics**: View all topics, partitions, and message counts
2. **Messages**: Browse and search messages in real-time
3. **Consumer Groups**: Monitor consumer lag and offsets
4. **Brokers**: View broker status and configuration

### Consumer Metrics

The consumer displays:
- **Event counts by type**: Total views, add-to-cart, remove-from-cart
- **Top products**: Most viewed products ranked by view count
- **Regional analysis**: Event distribution across regions
- **Customer segmentation**: Behavior patterns by customer type

##  Extending the System

### Adding New Event Types

1. Update `utils.py` → `generate_event_type()` to include new types
2. Modify `producer.py` → `create_product_event()` if needed
3. Update `consumer.py` → `process_event()` to handle new types

### Adding New Topics

1. Add topic name to `config.py`
2. Create topic using `create_topics.py` or Kafka UI
3. Create new producer/consumer for the topic

### Advanced Analytics

Extend `consumer.py` to:
- Calculate conversion rates
- Detect anomalies
- Perform time-series analysis
- Store metrics in a database
- Create real-time dashboards (Grafana, etc.)

### Integration Examples

- **Database**: Store events in PostgreSQL/MongoDB
- **Stream Processing**: Use Kafka Streams or Apache Flink
- **Visualization**: Connect to Grafana, Tableau, or custom dashboards
- **Machine Learning**: Real-time model inference on events

##  Troubleshooting

### Kafka Connection Issues

```bash
# Check if Kafka is running
docker-compose ps

# View Kafka logs
docker-compose logs kafka

# Restart services
docker-compose restart
```

### Python Import Errors

```bash
# Ensure you're in the project directory
cd "Visual Modeling for Info/KFK"

# Verify virtual environment is activated
which python  # Should show venv path

# Reinstall dependencies
pip install -r requirements.txt
```

### Topic Not Found

```bash
# Create topics explicitly
python src/create_topics.py

# Or use Kafka UI to create topics
```

##  Best Practices

1. **Error Handling**: All producers/consumers include try-except blocks
2. **Configuration Management**: Centralized config via `.env` file
3. **Code Organization**: Modular structure with separate concerns
4. **Documentation**: Comprehensive docstrings and comments
5. **Scalability**: Partitioned topics for parallel processing

##  References

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kafka Python Client](https://kafka-python.readthedocs.io/)
- [Kafka UI Documentation](https://github.com/provectus/kafka-ui)

##  License

This project is for educational purposes as part of the "Visual Modeling for Information" course.

---

**Developed for**: Visual Modeling for Information Course  
**Technology Stack**: Apache Kafka, Python, Docker, Kafka UI


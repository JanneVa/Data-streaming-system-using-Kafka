#!/bin/bash

# Setup script for Kafka Streaming System
# This script helps set up the environment and configuration

echo " Setting up Kafka Streaming System..."
echo ""

# Check if Python is installed
if ! command -v python3 &> /dev/null; then
    echo " Python 3 is not installed. Please install Python 3.8+ first."
    exit 1
fi

# Check if Docker is installed
if ! command -v docker &> /dev/null; then
    echo " Docker is not installed. Please install Docker first."
    exit 1
fi

# Check if Docker Compose is installed
if ! command -v docker-compose &> /dev/null; then
    echo " Docker Compose is not installed. Please install Docker Compose first."
    exit 1
fi

echo "✓ Python found: $(python3 --version)"
echo "✓ Docker found: $(docker --version)"
echo "✓ Docker Compose found: $(docker-compose --version)"
echo ""

# Create virtual environment
if [ ! -d "venv" ]; then
    echo " Creating Python virtual environment..."
    python3 -m venv venv
    echo "✓ Virtual environment created"
else
    echo "✓ Virtual environment already exists"
fi

# Activate virtual environment
echo "🔌 Activating virtual environment..."
source venv/bin/activate

# Install dependencies
echo "Installing Python dependencies..."
pip install --upgrade pip
pip install -r requirements.txt
echo "✓ Dependencies installed"
echo ""

# Create .env file if it doesn't exist
if [ ! -f ".env" ]; then
    echo " Creating .env file..."
    cat > .env << EOF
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
EOF
    echo "✓ .env file created"
else
    echo "✓ .env file already exists"
fi

echo ""
echo " Setup complete!"
echo ""
echo "Next steps:"
echo "1. Start Kafka infrastructure: docker-compose up -d"
echo "2. Wait 30-60 seconds for services to initialize"
echo "3. Run producer: python src/producer.py"
echo "4. Run consumer (in another terminal): python src/consumer.py"
echo "5. Access Kafka UI: http://localhost:8080"
echo ""


#!/bin/bash

# Kafka Book Streaming Deployment Script
# This script sets up and starts the complete Kafka streaming pipeline

set -e  # Exit on any error

echo "🚀 Starting Kafka Book Streaming Deployment..."

# Color codes for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    print_error "Docker is not running. Please start Docker and try again."
    exit 1
fi

# Check if docker-compose is available
if ! command -v docker-compose &> /dev/null; then
    print_error "docker-compose is not installed. Please install it and try again."
    exit 1
fi

# Stop any existing containers
print_status "Stopping existing containers..."
docker-compose down --remove-orphans || true

# Clean up old data (optional)
read -p "Do you want to clean up existing Kafka data? (y/N): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    print_status "Cleaning up existing data..."
    docker volume rm kafka-streaming-replica_kafka-data 2>/dev/null || true
fi

# Build and start services
print_status "Building and starting Kafka infrastructure..."
docker-compose up -d --build

# Wait for services to be healthy
print_status "Waiting for services to be ready..."

# Function to wait for a service to be healthy
wait_for_service() {
    local service_name=$1
    local max_attempts=30
    local attempt=1
    
    while [ $attempt -le $max_attempts ]; do
        if docker-compose ps $service_name | grep "Up (healthy)" > /dev/null 2>&1; then
            print_success "$service_name is ready!"
            return 0
        fi
        
        print_status "Waiting for $service_name to be ready... (attempt $attempt/$max_attempts)"
        sleep 10
        attempt=$((attempt + 1))
    done
    
    print_error "$service_name failed to start properly"
    return 1
}

# Wait for ZooKeeper
wait_for_service "zookeeper"

# Wait for Kafka
wait_for_service "kafka"

# Check if Python dependencies are installed
print_status "Checking Python dependencies..."

# Check if we're in project root and poetry is available
if [ -f "../pyproject.toml" ] && command -v poetry &> /dev/null; then
    print_status "Using Poetry environment..."
    cd .. && poetry install --no-dev && cd kafka-streaming-replica
elif ! python3 -c "import kafka" 2>/dev/null; then
    print_warning "Python kafka library not found. Installing dependencies..."
    pip3 install -r requirements.txt
fi

# Verify Kafka connectivity
print_status "Verifying Kafka connectivity..."
python3 -c "
from kafka_utils import wait_for_kafka
if wait_for_kafka():
    print('✅ Kafka is accessible from Python')
else:
    print('❌ Failed to connect to Kafka')
    exit(1)
"

# Display service information
print_success "Deployment completed successfully!"
echo
echo "📊 Service Information:"
echo "  • Kafka Broker: localhost:9093 (external), localhost:9092 (internal)"
echo "  • Kafka UI: http://localhost:8080"
echo "  • ZooKeeper: localhost:2181"
echo
echo "🔐 Kafka Credentials:"
echo "  • Username: admin"
echo "  • Password: admin"
echo
echo "📖 Available Topics (will be auto-created):"
echo "  • book-ratings (raw book rating data)"
echo "  • processed-books (enriched book analytics)"
echo
echo "🎯 Usage Examples:"
if [ -f "../pyproject.toml" ] && command -v poetry &> /dev/null; then
    echo "  • Start Producer:    cd .. && poetry run python kafka-streaming-replica/producer.py"
    echo "  • Start Consumer:    cd .. && poetry run python kafka-streaming-replica/consumer.py"  
    echo "  • Start Processor:   cd .. && poetry run python kafka-streaming-replica/stream_processor.py"
    echo "  • Management:        cd .. && poetry run python kafka-streaming-replica/manage.py health"
else
    echo "  • Start Producer:    python3 producer.py"
    echo "  • Start Consumer:    python3 consumer.py"
    echo "  • Start Processor:   python3 stream_processor.py"
    echo "  • Management:        python3 manage.py health"
fi
echo "  • View Topics:       python3 -c \"from kafka_utils import *; admin = KafkaAdminClient(**KAFKA_CONFIG); print(admin.list_topics())\""
echo
echo "🔍 Monitoring:"
echo "  • View logs:         docker-compose logs -f kafka"
echo "  • Check status:      docker-compose ps"
echo "  • Stop services:     docker-compose down"

# Offer to start demo
echo
read -p "Would you like to start a demo streaming session? (y/N): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    print_status "Starting demo streaming session..."
    echo "This will start the producer, stream processor, and consumer in separate terminals."
    echo "Press Ctrl+C in each terminal to stop the respective component."
    
    # Start producer in background
    print_status "Starting producer..."
    gnome-terminal --title="Book Producer" -- bash -c "python3 producer.py --delay 0.5; read -p 'Press Enter to close...'" 2>/dev/null || \
    osascript -e 'tell app "Terminal" to do script "cd '$(pwd)' && python3 producer.py --delay 0.5"' 2>/dev/null || \
    echo "Please manually run: python3 producer.py --delay 0.5"
    
    sleep 3
    
    # Start stream processor in background
    print_status "Starting stream processor..."
    gnome-terminal --title="Stream Processor" -- bash -c "python3 stream_processor.py; read -p 'Press Enter to close...'" 2>/dev/null || \
    osascript -e 'tell app "Terminal" to do script "cd '$(pwd)' && python3 stream_processor.py"' 2>/dev/null || \
    echo "Please manually run: python3 stream_processor.py"
    
    sleep 3
    
    # Start consumer in background
    print_status "Starting consumer..."
    gnome-terminal --title="Book Consumer" -- bash -c "python3 consumer.py --input-topic processed-books; read -p 'Press Enter to close...'" 2>/dev/null || \
    osascript -e 'tell app "Terminal" to do script "cd '$(pwd)' && python3 consumer.py --input-topic processed-books"' 2>/dev/null || \
    echo "Please manually run: python3 consumer.py --input-topic processed-books"
    
    print_success "Demo started! Check the new terminal windows for streaming output."
fi

print_success "Deployment script completed!"

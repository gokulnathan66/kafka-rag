# 📚 Kafka Book Streaming Pipeline

A complete real-time data streaming solution for book ratings using Apache Kafka. This project demonstrates end-to-end streaming with producers, consumers, and stream processors working with books.csv data.

## 🎯 Features

- **Real-time Book Rating Streaming**: Stream book ratings from CSV to Kafka topics
- **Stream Processing**: Process and enrich data in real-time between topics  
- **Multi-topic Architecture**: Raw data → Processing → Analytics pipeline
- **External Access**: Kafka accessible from external applications
- **Web UI**: Kafka management interface
- **Production Ready**: Docker-based deployment with health checks
- **Easy Management**: Scripts for deployment and management

## 🏗️ Architecture

```
books.csv → Producer → [book-ratings] → Stream Processor → [processed-books] → Consumer
                                    ↓
                               Analytics & Enrichment
```

### Components

1. **Producer** (`producer.py`): Reads books.csv and streams to `book-ratings` topic
2. **Stream Processor** (`stream_processor.py`): Consumes from `book-ratings`, enriches data, produces to `processed-books`
3. **Consumer** (`consumer.py`): Consumes from any topic with analytics and processing
4. **Management Tools**: Scripts for easy deployment and monitoring

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose
- Python 3.8+
- 1GB+ free disk space

### 1. Deploy Infrastructure

```bash
# Run the deployment script
./deploy.sh

# Or manually:
docker-compose up -d --build
pip install -r requirements.txt
```

### 2. Verify Setup

```bash
# Check health
python3 manage.py health

# List topics
python3 manage.py list-topics

# Create default topics
python3 manage.py create-topics
```

### 3. Start Streaming

**Option A: Manual Start**
```bash
# Terminal 1: Start producer
python3 producer.py --delay 0.5

# Terminal 2: Start stream processor  
python3 stream_processor.py

# Terminal 3: Start consumer
python3 consumer.py --input-topic processed-books
```

**Option B: Automated Demo**
```bash
./deploy.sh
# Select 'y' when prompted for demo
```

## 📋 Usage Guide

### Producer Options

```bash
# Basic streaming (2 second delay)
python3 producer.py

# Fast streaming (0.1 second delay)
python3 producer.py --delay 0.1

# Custom topic
python3 producer.py --topic my-book-topic
```

### Consumer Options

```bash
# Consume raw book ratings
python3 consumer.py --input-topic book-ratings

# Consume processed data
python3 consumer.py --input-topic processed-books

# Enable processing mode (consume + produce)
python3 consumer.py --process --input-topic book-ratings --output-topic my-processed-topic
```

### Stream Processor

```bash
# Default: book-ratings → processed-books
python3 stream_processor.py

# Custom topics
python3 stream_processor.py --input-topic book-ratings --output-topic analytics-output
```

### Management Commands

```bash
# Health check
python3 manage.py health

# List all topics
python3 manage.py list-topics

# View topic details
python3 manage.py topic-info book-ratings

# Peek at messages
python3 manage.py peek book-ratings --max 5

# Start components
python3 manage.py start producer --delay 1.0
python3 manage.py start consumer --topic processed-books
python3 manage.py start processor
```

## 🔧 Configuration

### Kafka Connection

Default configuration in `config.py`:

```python
KAFKA_CONFIG = {
    'bootstrap_servers': 'localhost:9093',
    'security_protocol': 'SASL_PLAINTEXT', 
    'sasl_mechanism': 'PLAIN',
    'sasl_plain_username': 'admin',
    'sasl_plain_password': 'admin'
}
```

### Topics

- `book-ratings`: Raw book rating data from CSV
- `processed-books`: Enriched analytics data
- Custom topics can be created as needed

## 🌐 External Access

### Kafka Ports

- **9093**: External access (from outside Docker)
- **9092**: Internal access (between Docker containers)
- **2181**: ZooKeeper
- **8080**: Kafka UI web interface

### Connect from External Applications

```python
from kafka import KafkaProducer, KafkaConsumer

# Producer example
producer = KafkaProducer(
    bootstrap_servers=['localhost:9093'],
    security_protocol='SASL_PLAINTEXT',
    sasl_mechanism='PLAIN',
    sasl_plain_username='admin',
    sasl_plain_password='admin',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Consumer example  
consumer = KafkaConsumer(
    'book-ratings',
    bootstrap_servers=['localhost:9093'],
    security_protocol='SASL_PLAINTEXT',
    sasl_mechanism='PLAIN', 
    sasl_plain_username='admin',
    sasl_plain_password='admin',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)
```

## 📊 Monitoring

### Kafka UI

Access the web interface at: http://localhost:8080

Features:
- Topic management
- Message browsing
- Consumer group monitoring
- Broker statistics

### Docker Logs

```bash
# View Kafka logs
docker-compose logs -f kafka

# View all services
docker-compose logs -f

# Check container status
docker-compose ps
```

### Application Logs

All Python components provide detailed logging:
- Connection status
- Message processing statistics  
- Error handling
- Performance metrics

## 📈 Data Format

### Input (books.csv)

```csv
bookId,userId,rating,timestamp,title
1501172786,A3PHMW8UUZ338X,3.0,1529366400,Full Disclosure: A Novel
```

### Raw Topic Message (book-ratings)

```json
{
    "bookId": "1501172786",
    "userId": "A3PHMW8UUZ338X", 
    "rating": 3.0,
    "timestamp": 1529366400,
    "title": "Full Disclosure: A Novel",
    "message_type": "book_rating",
    "stream_timestamp": 1640995200
}
```

### Processed Topic Message (processed-books)

```json
{
    "bookId": "1501172786",
    "title": "Full Disclosure: A Novel",
    "latest_rating": 3.0,
    "latest_user": "A3PHMW8UUZ338X",
    "original_timestamp": 1529366400,
    "analytics": {
        "total_ratings": 15,
        "average_rating": 3.47,
        "min_rating": 1.0,
        "max_rating": 5.0,
        "rating_variance": 1.23,
        "unique_users": 12,
        "rating_category": "average"
    },
    "processing": {
        "processed_at": 1640995200,
        "processed_by": "BookStreamProcessor",
        "processing_latency_ms": 45,
        "message_type": "enriched_book_analytics"
    }
}
```

## 🔧 Troubleshooting

### Common Issues

**Kafka Connection Failed**
```bash
# Check if containers are running
docker-compose ps

# Restart services
docker-compose restart kafka

# Check logs
docker-compose logs kafka
```

**Topics Not Found**
```bash
# Create default topics
python3 manage.py create-topics

# Or manually create
python3 -c "from kafka_utils import create_topic; create_topic('book-ratings')"
```

**Permission Denied**
```bash
# Make scripts executable
chmod +x deploy.sh manage.py

# Check file permissions
ls -la *.py *.sh
```

**Memory Issues**
```bash
# Clean up old data
docker-compose down
docker volume prune

# Restart with fresh data
./deploy.sh
```

### Performance Tuning

**For High Throughput**
```bash
# Reduce producer delay
python3 producer.py --delay 0.1

# Increase topic partitions
python3 -c "from kafka_utils import create_topic; create_topic('book-ratings', num_partitions=6)"
```

**For Low Latency**
- Use smaller batch sizes in consumer polling
- Reduce processing complexity in stream processor
- Monitor JVM heap usage in Kafka

## 🧪 Testing

### Integration Test

```bash
# Start infrastructure
./deploy.sh

# Run quick test
python3 producer.py --delay 0.5 &
PRODUCER_PID=$!

python3 consumer.py --input-topic book-ratings &
CONSUMER_PID=$!

# Let it run for 30 seconds
sleep 30

# Stop processes
kill $PRODUCER_PID $CONSUMER_PID
```

### Message Verification

```bash
# Send test message
python3 -c "
from kafka_utils import create_producer
p = create_producer()
p.send('book-ratings', {'test': 'message'})
p.close()
"

# Verify received
python3 manage.py peek book-ratings --max 1
```

## 🚢 Production Deployment

### Environment Variables

```bash
export KAFKA_BOOTSTRAP_SERVERS=your-kafka-cluster:9092
export KAFKA_SECURITY_PROTOCOL=SASL_SSL
export KAFKA_SASL_USERNAME=your-username
export KAFKA_SASL_PASSWORD=your-password
```

### Scaling

- Increase topic partitions for higher throughput
- Run multiple consumer instances with same group ID
- Deploy stream processors as separate services
- Use Kafka Connect for production data ingestion

### Monitoring

- Integrate with Prometheus/Grafana
- Set up alerts for consumer lag
- Monitor disk usage and retention policies
- Track throughput and latency metrics

## 🤝 Contributing

1. Fork the repository
2. Create feature branch (`git checkout -b feature/amazing-feature`)
3. Commit changes (`git commit -m 'Add amazing feature'`)
4. Push to branch (`git push origin feature/amazing-feature`)  
5. Open Pull Request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🙏 Acknowledgments

- Apache Kafka community
- Confluent for Docker images
- Books dataset contributors
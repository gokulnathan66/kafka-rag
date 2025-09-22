# Kafka Streaming Replica

This is a minimal replica of the Kafka streaming system from the data-streams project.

## Quick Start

1. Start Kafka infrastructure:
```bash
docker-compose up -d kafka zookeeper
```

2. Run the producer and consumer:
```bash
python producer.py
python consumer.py
```

## Project Structure
```
kafka-streaming-replica/
├── docker-compose.yml
├── kafka/
│   ├── Dockerfile
│   ├── kafka_server_jaas.conf
│   └── connect.properties
├── data/
│   └── sample_data.csv
├── requirements.txt
├── producer.py
├── consumer.py
└── kafka_utils.py
```


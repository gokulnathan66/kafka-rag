#!/bin/bash

# Wait for Kafka to be ready
sleep 10

# Create ACLs for topics (optional, since KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=true)
kafka-acls --bootstrap-server localhost:9092 --command-config /etc/kafka/connect.properties --add --allow-principal User:public --operation READ --topic movie-ratings || true
kafka-acls --bootstrap-server localhost:9092 --command-config /etc/kafka/connect.properties --add --allow-principal User:admin --operation WRITE --topic movie-ratings || true

echo "Kafka ACLs configured"


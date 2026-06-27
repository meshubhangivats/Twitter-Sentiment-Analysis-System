#!/bin/bash
set -e

KAFKA_CONTAINER="kafka"
BOOTSTRAP_SERVER="localhost:9092"
PARTITIONS=${KAFKA_NUM_PARTITIONS:-3}
REPLICATION=${KAFKA_REPLICATION_FACTOR:-1}

echo "Waiting for Kafka to be ready..."
until docker exec $KAFKA_CONTAINER kafka-broker-api-versions --bootstrap-server $BOOTSTRAP_SERVER > /dev/null 2>&1; do
    echo "  Kafka not ready yet, retrying in 2s..."
    sleep 2
done
echo "Kafka is ready!"

echo "Creating topic: raw-tweets"
docker exec $KAFKA_CONTAINER kafka-topics --create \
    --bootstrap-server $BOOTSTRAP_SERVER \
    --topic raw-tweets \
    --partitions $PARTITIONS \
    --replication-factor $REPLICATION \
    --if-not-exists

echo "Creating topic: analyzed-tweets"
docker exec $KAFKA_CONTAINER kafka-topics --create \
    --bootstrap-server $BOOTSTRAP_SERVER \
    --topic analyzed-tweets \
    --partitions $PARTITIONS \
    --replication-factor $REPLICATION \
    --if-not-exists

echo "Listing topics:"
docker exec $KAFKA_CONTAINER kafka-topics --list --bootstrap-server $BOOTSTRAP_SERVER

echo "Topics created successfully!"

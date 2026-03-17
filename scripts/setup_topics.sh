#!/bin/bash
# Create Kafka topics in Confluent Cloud
# Usage: bash scripts/setup_topics.sh <cluster-id>
#
# Prerequisites:
#   confluent login
#   confluent environment use <env-id>
#   confluent kafka cluster use <cluster-id>

set -e

echo "Creating Kafka topics..."

confluent kafka topic create market.bars \
  --partitions 6 \
  --config retention.ms=3600000

confluent kafka topic create market.indicators \
  --partitions 6 \
  --config retention.ms=86400000

confluent kafka topic create market.signals \
  --partitions 6 \
  --config retention.ms=86400000

confluent kafka topic create market.anomalies \
  --partitions 6 \
  --config retention.ms=86400000

confluent kafka topic create agent.signals \
  --partitions 6 \
  --config retention.ms=86400000

confluent kafka topic create agent.trades \
  --partitions 6 \
  --config retention.ms=604800000

echo "Done. Topics created:"
confluent kafka topic list

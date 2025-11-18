#!/usr/bin/env bash
set -euo pipefail
echo "Creating weather_stream topic with replication factor 3..."
docker exec kafka-1 kafka-topics --create --topic weather_stream --bootstrap-server kafka-1:19092 --replication-factor 3 --partitions 3 || true
echo "Listing all topics..."
docker exec kafka-1 kafka-topics --list --bootstrap-server kafka-1:19092
echo "Describing weather_stream topic..."
docker exec kafka-1 kafka-topics --describe --topic weather_stream --bootstrap-server kafka-1:19092

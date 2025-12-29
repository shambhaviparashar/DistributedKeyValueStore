#!/bin/bash
# Start a 3-node single-shard cluster for demo

echo "=== RAFT Distributed KV Store Demo ==="
echo "Starting 3-node cluster..."

cd "$(dirname "$0")/.."

# Build the project first
./mvnw clean install -DskipTests

# Run the demo
./mvnw exec:java -pl demo

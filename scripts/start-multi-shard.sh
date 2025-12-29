#!/bin/bash
# Start a 9-node 3-shard cluster

echo "=== RAFT Distributed KV Store - Multi-Shard Demo ==="
echo "Starting 9-node 3-shard cluster..."

cd "$(dirname "$0")/.."

# Build the project first
./mvnw clean install -DskipTests

# Run the multi-shard demo
./mvnw exec:java -pl demo -Dexec.args="multi-shard"


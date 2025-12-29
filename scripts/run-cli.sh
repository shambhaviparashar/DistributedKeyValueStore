#!/bin/bash
# Run the CLI client

echo "=== RAFT KV Store CLI ==="

cd "$(dirname "$0")/.."

./mvnw exec:java -pl client


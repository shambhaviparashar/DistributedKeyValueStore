# Distributed Key-Value Store with RAFT Consensus

A production-style distributed key-value store implemented in Java that uses the RAFT consensus protocol for leader election and log replication, with sharding via consistent hashing.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Client Layer                              │
│                    (CLI + Client Library)                        │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Router/Coordinator                          │
│           (Consistent Hash Ring + Shard Discovery)               │
└─────────────────────────────────────────────────────────────────┘
                              │
          ┌───────────────────┼───────────────────┐
          ▼                   ▼                   ▼
    ┌──────────┐        ┌──────────┐        ┌──────────┐
    │ Shard 0  │        │ Shard 1  │        │ Shard 2  │
    │ (RAFT    │        │ (RAFT    │        │ (RAFT    │
    │  Group)  │        │  Group)  │        │  Group)  │
    └──────────┘        └──────────┘        └──────────┘
         │                   │                   │
    ┌────┴────┐         ┌────┴────┐         ┌────┴────┐
    ▼    ▼    ▼         ▼    ▼    ▼         ▼    ▼    ▼
   N1   N2   N3        N4   N5   N6        N7   N8   N9
```

## Features

- **RAFT Consensus**: Complete implementation with leader election, log replication, and safety guarantees
- **Sharding**: Consistent hashing for key distribution across multiple RAFT groups
- **gRPC Communication**: Efficient inter-node communication using Protocol Buffers
- **Interactive CLI**: Full-featured command-line client for demo and testing
- **Design Patterns**: Clean implementation using State, Command, Observer, Strategy, and Builder patterns

## Project Structure

```
distributed-kv-store/
├── common/          # Shared utilities, config, events, exceptions
├── raft-core/       # RAFT consensus implementation
├── kv-store/        # Key-value storage engine
├── sharding/        # Consistent hashing and shard management
├── network/         # gRPC communication layer
├── coordinator/     # Client request routing
├── client/          # Client library and CLI
└── demo/            # Demo scripts and visualization
```

## Design Patterns Implemented

### 1. State Pattern (RAFT Node States)
Clean state transitions between Follower → Candidate → Leader with each state handling RPCs differently.

### 2. Command Pattern (Log Entries)
Operations encapsulated as PutCommand, DeleteCommand, NoOpCommand for replication.

### 3. Observer Pattern (Event Bus)
Decoupled notifications for leadership changes, commits, and state transitions.

### 4. Strategy Pattern (Hashing)
Pluggable hashing algorithms (Murmur3, Jump Consistent Hash) for key distribution.

### 5. Builder Pattern (Configuration)
Immutable configuration objects with fluent builders for nodes, clusters, and RAFT settings.

## Building

```bash
# Windows
mvnw.cmd clean install

# Linux/Mac
./mvnw clean install
```

To skip tests during build:
```bash
mvnw.cmd clean install -DskipTests
```

## Running the Demo

### Single Shard (3 nodes)
```bash
# Windows
scripts\start-cluster.bat

# Linux/Mac
./scripts/start-cluster.sh
```

### Multi-Shard (9 nodes, 3 shards)
```bash
# Windows
scripts\start-multi-shard.bat
```

## Demo Commands

Once the cluster is running:

```
demo> put user:1 {"name":"Alice","age":30}
OK (latency: 8ms)

demo> get user:1
{"name":"Alice","age":30}
(latency: 2ms)

demo> kill node-0
[DEMO] Killing node node-0...
[node-1] Election timeout - transitioning to CANDIDATE
[node-1] ✓ Elected leader for term 2

demo> status
╔════════════════════════════════════════════════════╗
║              Cluster Status                         ║
║ Shard: shard-0                                      ║
║ Leader: node-1                                      ║
║ Nodes:                                              ║
║   - node-0               STOPPED    term=1         ║
║   - node-1               LEADER     term=2         ║
║   - node-2               FOLLOWER   term=2         ║
╚════════════════════════════════════════════════════╝

demo> restart node-0
[node-0] Restarted
[node-0] Entered FOLLOWER state for term 2
```

## CLI Client

```bash
# Start CLI
scripts\run-cli.bat

kv> connect localhost:6000
✓ Connected to localhost:6000

kv> put key value
OK (latency: 12ms)

kv> get key
value
(latency: 3ms)

kv> cluster status
╔════════════════════════════════════════════════════╗
║              Cluster Status                         ║
╠════════════════════════════════════════════════════╣
║ Shard │ Leader  │ Followers    │ Term │ Status    ║
╠═══════╪═════════╪══════════════╪══════╪═══════════╣
║   0   │ node-1  │ node-0,node-2│  2   │ ONLINE    ║
╚════════════════════════════════════════════════════╝
```

## RAFT Implementation Details

### Persistent State
- `currentTerm`: Latest term server has seen
- `votedFor`: CandidateId that received vote in current term
- `log[]`: Log entries with command and term

### Leader Election
1. Follower doesn't receive heartbeat within election timeout
2. Converts to Candidate, increments term, votes for self
3. Sends RequestVote RPCs to all other servers in parallel
4. Wins if receives majority votes → becomes Leader
5. Loses if discovers higher term → becomes Follower

### Log Replication
1. Client sends command to Leader
2. Leader appends to local log
3. Leader sends AppendEntries to all Followers in parallel
4. When majority acknowledge → Leader commits entry
5. Leader applies to state machine, responds to client

### Timing Configuration
- Election timeout: 150-300ms (randomized)
- Heartbeat interval: 50ms
- RPC timeout: 100ms

## Consistent Hashing

Two strategies are supported:

### Hash Ring
- 2^32 hash space with virtual nodes (100-150 per shard)
- Keys assigned to first shard clockwise on ring
- Minimal key movement when adding/removing shards

### Jump Consistent Hash
- O(1) time complexity
- No ring storage needed
- Optimal minimal movement guarantee

## Testing

```bash
# Run all tests
mvnw.cmd test

# Run specific module tests
mvnw.cmd test -pl raft-core
mvnw.cmd test -pl sharding
mvnw.cmd test -pl kv-store
```

## Key-Value Operations

```java
// Basic operations
CompletableFuture<Optional<byte[]>> get(String key);
CompletableFuture<Void> put(String key, byte[] value);
CompletableFuture<Boolean> delete(String key);

// Atomic operations
CompletableFuture<Boolean> compareAndSwap(String key, byte[] expected, byte[] newValue);

// Range operations
CompletableFuture<Map<String, byte[]>> scan(String startKey, String endKey, int limit);
```

## Configuration

```yaml
cluster:
  name: demo-cluster
  shards:
    - id: shard-0
      nodes:
        - id: node-0
          host: localhost
          raftPort: 5000
          clientPort: 6000

raft:
  electionTimeoutMin: 150
  electionTimeoutMax: 300
  heartbeatInterval: 50
  snapshotThreshold: 10000
```

## Requirements

- Java 17+
- Maven 3.9+ (wrapper included)

## Dependencies

- gRPC for inter-node communication
- SLF4J + Logback for logging
- JUnit 5 + Mockito for testing
- Guava for consistent hashing utilities
- Jackson for JSON serialization
- JLine3 for interactive CLI

## License

MIT License


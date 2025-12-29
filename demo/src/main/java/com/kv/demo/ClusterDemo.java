package com.kv.demo;

import com.kv.common.config.ClusterConfig;
import com.kv.common.config.NodeConfig;
import com.kv.common.config.RaftConfig;
import com.kv.common.event.*;
import com.kv.raft.node.RaftNode;
import com.kv.network.grpc.RaftGrpcClient;
import com.kv.network.grpc.RaftServer;
import com.kv.store.InMemoryStorageEngine;
import com.kv.store.KVStateMachine;
import com.kv.store.RaftKVStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/**
 * Demo application for the distributed key-value store.
 * 
 * Starts a multi-node cluster and demonstrates RAFT consensus.
 */
public class ClusterDemo {
    
    private static final Logger log = LoggerFactory.getLogger(ClusterDemo.class);
    
    private final ClusterConfig config;
    private final Map<String, RaftNode> nodes = new ConcurrentHashMap<>();
    private final Map<String, RaftServer> servers = new ConcurrentHashMap<>();
    private final Map<String, RaftKVStore> stores = new ConcurrentHashMap<>();
    private final EventBus eventBus = new EventBus();
    
    public ClusterDemo(ClusterConfig config) {
        this.config = config;
        setupEventListeners();
    }
    
    private void setupEventListeners() {
        eventBus.subscribe(StateTransitionEvent.class, event -> {
            log.info("[{}] State: {} → {}, term={}",
                    event.sourceNodeId(),
                    event.fromState(),
                    event.toState(),
                    event.term());
        });
        
        eventBus.subscribe(LeadershipChangeEvent.class, event -> {
            if (event.hasLeader()) {
                log.info("[{}] ✓ {} became leader for term {}",
                        event.shardId(),
                        event.newLeaderId().get(),
                        event.term());
            } else {
                log.info("[{}] Leader lost (was {})",
                        event.shardId(),
                        event.oldLeaderId().orElse("unknown"));
            }
        });
        
        eventBus.subscribe(CommitEvent.class, event -> {
            log.debug("[{}] Committed entry {} at term {}",
                    event.sourceNodeId(),
                    event.commitIndex(),
                    event.term());
        });
    }
    
    /**
     * Start all nodes in the cluster.
     */
    public void start() throws IOException {
        log.info("=== RAFT Distributed KV Store Demo ===\n");
        log.info("[STARTUP] Initializing {} shards with {} total nodes...",
                config.totalShards(), config.totalNodes());
        
        for (String shardId : config.shardIds()) {
            startShard(shardId);
        }
        
        log.info("\n[STARTUP] All nodes started. Waiting for leader election...\n");
    }
    
    private void startShard(String shardId) throws IOException {
        List<NodeConfig> shardNodes = config.nodesForShard(shardId);
        
        for (NodeConfig nodeConfig : shardNodes) {
            // Get peers (all nodes in shard except self)
            List<NodeConfig> peers = shardNodes.stream()
                    .filter(n -> !n.nodeId().equals(nodeConfig.nodeId()))
                    .toList();
            
            // Create components
            InMemoryStorageEngine storage = new InMemoryStorageEngine();
            KVStateMachine stateMachine = new KVStateMachine(nodeConfig.nodeId(), storage);
            RaftGrpcClient rpcClient = new RaftGrpcClient(
                    config.raftConfig().rpcTimeout().toMillis());
            
            // Create RAFT node
            RaftNode node = new RaftNode(
                    nodeConfig,
                    config.raftConfig(),
                    peers,
                    stateMachine,
                    rpcClient,
                    eventBus
            );
            
            // Create gRPC server with the node's handlers
            RaftServer server = new RaftServer(
                    nodeConfig.raftPort(),
                    node::handleRequestVote,
                    node::handleAppendEntries,
                    node::currentTerm
            );
            
            // Store references
            nodes.put(nodeConfig.nodeId(), node);
            servers.put(nodeConfig.nodeId(), server);
            stores.put(nodeConfig.nodeId(), new RaftKVStore(node, stateMachine));
            
            // Start server and node
            server.start();
            node.start();
            
            log.info("[{}] Started on {}:{} ({})",
                    nodeConfig.nodeId(),
                    nodeConfig.host(),
                    nodeConfig.raftPort(),
                    "FOLLOWER");
        }
    }
    
    /**
     * Stop a specific node (simulate failure).
     */
    public void stopNode(String nodeId) {
        RaftNode node = nodes.get(nodeId);
        RaftServer server = servers.get(nodeId);
        
        if (node != null) {
            log.info("[DEMO] Killing node {}...", nodeId);
            node.stop();
        }
        
        if (server != null) {
            try {
                server.stop();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
    
    /**
     * Restart a stopped node.
     */
    public void restartNode(String nodeId) throws IOException {
        NodeConfig nodeConfig = config.findNode(nodeId).orElseThrow();
        String shardId = nodeConfig.shardId();
        
        List<NodeConfig> peers = config.nodesForShard(shardId).stream()
                .filter(n -> !n.nodeId().equals(nodeId))
                .toList();
        
        InMemoryStorageEngine storage = new InMemoryStorageEngine();
        KVStateMachine stateMachine = new KVStateMachine(nodeId, storage);
        RaftGrpcClient rpcClient = new RaftGrpcClient(
                config.raftConfig().rpcTimeout().toMillis());
        
        RaftNode node = new RaftNode(
                nodeConfig,
                config.raftConfig(),
                peers,
                stateMachine,
                rpcClient,
                eventBus
        );
        
        RaftServer server = new RaftServer(
                nodeConfig.raftPort(),
                node::handleRequestVote,
                node::handleAppendEntries,
                node::currentTerm
        );
        
        nodes.put(nodeId, node);
        servers.put(nodeId, server);
        stores.put(nodeId, new RaftKVStore(node, stateMachine));
        
        server.start();
        node.start();
        
        log.info("[{}] Restarted", nodeId);
    }
    
    /**
     * Get the current leader for a shard.
     */
    public Optional<String> getLeader(String shardId) {
        return config.nodesForShard(shardId).stream()
                .map(NodeConfig::nodeId)
                .map(nodes::get)
                .filter(Objects::nonNull)
                .filter(RaftNode::isLeader)
                .map(n -> n.nodeConfig().nodeId())
                .findFirst();
    }
    
    /**
     * Perform a put operation on the leader.
     */
    public CompletableFuture<Void> put(String key, String value) {
        // Find the shard for this key and its leader
        String shardId = config.shardIds().iterator().next(); // TODO: proper routing
        
        return getLeader(shardId)
                .map(stores::get)
                .map(store -> store.put(key, value.getBytes(StandardCharsets.UTF_8)))
                .orElseGet(() -> CompletableFuture.failedFuture(
                        new RuntimeException("No leader available")));
    }
    
    /**
     * Perform a get operation.
     */
    public CompletableFuture<Optional<byte[]>> get(String key) {
        String shardId = config.shardIds().iterator().next();
        
        return getLeader(shardId)
                .map(stores::get)
                .map(store -> store.get(key))
                .orElseGet(() -> CompletableFuture.completedFuture(Optional.empty()));
    }
    
    /**
     * Stop all nodes and shutdown.
     */
    public void shutdown() {
        log.info("[SHUTDOWN] Stopping all nodes...");
        
        for (RaftNode node : nodes.values()) {
            node.stop();
        }
        
        for (RaftServer server : servers.values()) {
            try {
                server.stop();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        
        eventBus.shutdown();
        log.info("[SHUTDOWN] Complete");
    }
    
    /**
     * Print cluster status.
     */
    public void printStatus() {
        System.out.println("\n╔════════════════════════════════════════════════════╗");
        System.out.println("║              Cluster Status                         ║");
        System.out.println("╠════════════════════════════════════════════════════╣");
        
        for (String shardId : config.shardIds()) {
            Optional<String> leader = getLeader(shardId);
            
            System.out.printf("║ Shard: %-44s ║%n", shardId);
            System.out.printf("║ Leader: %-43s ║%n", leader.orElse("(none)"));
            System.out.println("║ Nodes:                                              ║");
            
            for (NodeConfig nodeConfig : config.nodesForShard(shardId)) {
                RaftNode node = nodes.get(nodeConfig.nodeId());
                String state = node != null ? node.getStateName() : "STOPPED";
                long term = node != null ? node.currentTerm() : 0;
                
                System.out.printf("║   - %-20s %-10s term=%-8d ║%n",
                        nodeConfig.nodeId(), state, term);
            }
        }
        
        System.out.println("╚════════════════════════════════════════════════════╝\n");
    }
    
    /**
     * Run interactive demo scenarios.
     */
    public void runDemo() throws Exception {
        Scanner scanner = new Scanner(System.in);
        
        System.out.println("\n=== Demo Commands ===");
        System.out.println("1. put <key> <value>  - Store a value");
        System.out.println("2. get <key>          - Retrieve a value");
        System.out.println("3. kill <node-id>     - Kill a node");
        System.out.println("4. restart <node-id>  - Restart a node");
        System.out.println("5. status             - Show cluster status");
        System.out.println("6. quit               - Exit demo");
        System.out.println();
        
        while (true) {
            System.out.print("demo> ");
            String line = scanner.nextLine().trim();
            
            if (line.isEmpty()) continue;
            
            String[] parts = line.split("\\s+", 3);
            String cmd = parts[0].toLowerCase();
            
            try {
                switch (cmd) {
                    case "put" -> {
                        if (parts.length < 3) {
                            System.out.println("Usage: put <key> <value>");
                            continue;
                        }
                        long start = System.currentTimeMillis();
                        put(parts[1], parts[2]).get(5, TimeUnit.SECONDS);
                        System.out.printf("OK (latency: %dms)%n", 
                                System.currentTimeMillis() - start);
                    }
                    case "get" -> {
                        if (parts.length < 2) {
                            System.out.println("Usage: get <key>");
                            continue;
                        }
                        long start = System.currentTimeMillis();
                        Optional<byte[]> value = get(parts[1]).get(5, TimeUnit.SECONDS);
                        if (value.isPresent()) {
                            System.out.println(new String(value.get(), StandardCharsets.UTF_8));
                        } else {
                            System.out.println("(nil)");
                        }
                        System.out.printf("(latency: %dms)%n",
                                System.currentTimeMillis() - start);
                    }
                    case "kill" -> {
                        if (parts.length < 2) {
                            System.out.println("Usage: kill <node-id>");
                            continue;
                        }
                        stopNode(parts[1]);
                    }
                    case "restart" -> {
                        if (parts.length < 2) {
                            System.out.println("Usage: restart <node-id>");
                            continue;
                        }
                        restartNode(parts[1]);
                    }
                    case "status" -> printStatus();
                    case "quit", "exit" -> {
                        shutdown();
                        return;
                    }
                    default -> System.out.println("Unknown command: " + cmd);
                }
            } catch (Exception e) {
                System.out.println("Error: " + e.getMessage());
            }
        }
    }
    
    public static void main(String[] args) throws Exception {
        // Create a 3-node single-shard cluster for demo
        RaftConfig raftConfig = RaftConfig.builder()
                .electionTimeoutMin(Duration.ofMillis(150))
                .electionTimeoutMax(Duration.ofMillis(300))
                .heartbeatInterval(Duration.ofMillis(50))
                .build();
        
        ClusterConfig config = ClusterConfig.builder()
                .clusterName("demo-cluster")
                .raftConfig(raftConfig)
                .addShard("shard-0", List.of(
                        NodeConfig.builder()
                                .nodeId("node-0")
                                .shardId("shard-0")
                                .host("localhost")
                                .raftPort(5000)
                                .clientPort(6000)
                                .build(),
                        NodeConfig.builder()
                                .nodeId("node-1")
                                .shardId("shard-0")
                                .host("localhost")
                                .raftPort(5001)
                                .clientPort(6001)
                                .build(),
                        NodeConfig.builder()
                                .nodeId("node-2")
                                .shardId("shard-0")
                                .host("localhost")
                                .raftPort(5002)
                                .clientPort(6002)
                                .build()
                ))
                .build();
        
        ClusterDemo demo = new ClusterDemo(config);
        
        try {
            demo.start();
            
            // Wait for leader election
            Thread.sleep(1000);
            
            demo.printStatus();
            demo.runDemo();
            
        } finally {
            demo.shutdown();
        }
    }
}

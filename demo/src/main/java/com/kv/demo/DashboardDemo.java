package com.kv.demo;

import com.kv.common.config.ClusterConfig;
import com.kv.common.config.NodeConfig;
import com.kv.common.config.RaftConfig;
import com.kv.common.event.*;
import com.kv.demo.dashboard.DashboardServer;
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
 * Dashboard-enabled demo for the distributed key-value store.
 * 
 * Starts a cluster and serves a web dashboard for visualization.
 */
public class DashboardDemo implements DashboardServer.DashboardEventHandler {
    
    private static final Logger log = LoggerFactory.getLogger(DashboardDemo.class);
    
    private final ClusterConfig config;
    private final Map<String, RaftNode> nodes = new ConcurrentHashMap<>();
    private final Map<String, RaftServer> servers = new ConcurrentHashMap<>();
    private final Map<String, RaftKVStore> stores = new ConcurrentHashMap<>();
    private final Map<String, Boolean> nodeStatus = new ConcurrentHashMap<>(); // true = running
    private final EventBus eventBus = new EventBus();
    private final DashboardServer dashboardServer;
    
    public DashboardDemo(ClusterConfig config, int dashboardPort) {
        this.config = config;
        this.dashboardServer = new DashboardServer(dashboardPort);
        this.dashboardServer.setEventHandler(this);
        setupEventListeners();
    }
    
    private void setupEventListeners() {
        eventBus.subscribe(StateTransitionEvent.class, event -> {
            log.info("[{}] State: {} → {}, term={}",
                    event.sourceNodeId(),
                    event.fromState(),
                    event.toState(),
                    event.term());
            
            // Broadcast to dashboard
            dashboardServer.broadcast("stateChange", Map.of(
                    "nodeId", event.sourceNodeId(),
                    "oldState", event.fromState(),
                    "newState", event.toState(),
                    "term", event.term()
            ));
        });
        
        eventBus.subscribe(LeadershipChangeEvent.class, event -> {
            if (event.hasLeader()) {
                log.info("[{}] ✓ {} became leader for term {}",
                        event.shardId(),
                        event.newLeaderId().get(),
                        event.term());
                
                dashboardServer.broadcast("leaderElected", Map.of(
                        "shardId", event.shardId(),
                        "nodeId", event.newLeaderId().get(),
                        "term", event.term()
                ));
            }
        });
        
        eventBus.subscribe(CommitEvent.class, event -> {
            dashboardServer.broadcast("entryCommitted", Map.of(
                    "nodeId", event.sourceNodeId(),
                    "index", event.commitIndex(),
                    "term", event.term()
            ));
        });
    }
    
    /**
     * Start the cluster and dashboard.
     */
    public void start() throws IOException {
        log.info("=== RAFT Distributed KV Store Dashboard ===\n");
        log.info("[STARTUP] Initializing {} shards with {} total nodes...",
                config.totalShards(), config.totalNodes());
        
        // Start all nodes
        for (String shardId : config.shardIds()) {
            startShard(shardId);
        }
        
        // Start dashboard server
        dashboardServer.start();
        
        log.info("\n[STARTUP] All nodes started. Dashboard available at http://localhost:8080\n");
        log.info("Open your browser and navigate to http://localhost:8080 to see the dashboard!\n");
    }
    
    private void startShard(String shardId) throws IOException {
        List<NodeConfig> shardNodes = config.nodesForShard(shardId);
        
        for (NodeConfig nodeConfig : shardNodes) {
            startNode(nodeConfig, shardNodes);
        }
    }
    
    private void startNode(NodeConfig nodeConfig, List<NodeConfig> shardNodes) throws IOException {
        String nodeId = nodeConfig.nodeId();
        
        // Get peers
        List<NodeConfig> peers = shardNodes.stream()
                .filter(n -> !n.nodeId().equals(nodeId))
                .toList();
        
        // Create components
        InMemoryStorageEngine storage = new InMemoryStorageEngine();
        KVStateMachine stateMachine = new KVStateMachine(nodeId, storage);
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
        
        // Create gRPC server
        RaftServer server = new RaftServer(
                nodeConfig.raftPort(),
                node::handleRequestVote,
                node::handleAppendEntries,
                node::currentTerm
        );
        
        // Store references
        nodes.put(nodeId, node);
        servers.put(nodeId, server);
        stores.put(nodeId, new RaftKVStore(node, stateMachine));
        nodeStatus.put(nodeId, true);
        
        // Start server and node
        server.start();
        node.start();
        
        log.info("[{}] Started on {}:{}", nodeId, nodeConfig.host(), nodeConfig.raftPort());
    }
    
    /**
     * Shutdown everything.
     */
    public void shutdown() {
        log.info("[SHUTDOWN] Stopping dashboard and all nodes...");
        
        dashboardServer.stop();
        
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
    
    // DashboardEventHandler implementation
    
    @Override
    public Map<String, Object> getClusterStatus() {
        List<Map<String, Object>> shards = new ArrayList<>();
        
        for (String shardId : config.shardIds()) {
            List<Map<String, Object>> nodesList = new ArrayList<>();
            
            for (NodeConfig nodeConfig : config.nodesForShard(shardId)) {
                String nodeId = nodeConfig.nodeId();
                RaftNode node = nodes.get(nodeId);
                boolean running = nodeStatus.getOrDefault(nodeId, false);
                
                Map<String, Object> nodeInfo = new HashMap<>();
                nodeInfo.put("nodeId", nodeId);
                nodeInfo.put("host", nodeConfig.host());
                nodeInfo.put("port", nodeConfig.raftPort());
                
                if (running && node != null) {
                    nodeInfo.put("state", node.getStateName());
                    nodeInfo.put("term", node.currentTerm());
                    nodeInfo.put("isLeader", node.isLeader());
                } else {
                    nodeInfo.put("state", "STOPPED");
                    nodeInfo.put("term", 0);
                    nodeInfo.put("isLeader", false);
                }
                
                nodesList.add(nodeInfo);
            }
            
            shards.add(Map.of(
                    "shardId", shardId,
                    "nodes", nodesList
            ));
        }
        
        return Map.of("shards", shards);
    }
    
    @Override
    public void handlePut(String key, String value) throws Exception {
        // Find leader
        String shardId = config.shardIds().iterator().next();
        
        Optional<String> leaderId = config.nodesForShard(shardId).stream()
                .map(NodeConfig::nodeId)
                .filter(nodeStatus::get)
                .map(nodes::get)
                .filter(Objects::nonNull)
                .filter(RaftNode::isLeader)
                .map(n -> n.nodeConfig().nodeId())
                .findFirst();
        
        if (leaderId.isEmpty()) {
            throw new RuntimeException("No leader available");
        }
        
        RaftKVStore store = stores.get(leaderId.get());
        store.put(key, value.getBytes(StandardCharsets.UTF_8)).get(5, TimeUnit.SECONDS);
    }
    
    @Override
    public String handleGet(String key) throws Exception {
        String shardId = config.shardIds().iterator().next();
        
        Optional<String> leaderId = config.nodesForShard(shardId).stream()
                .map(NodeConfig::nodeId)
                .filter(nodeStatus::get)
                .map(nodes::get)
                .filter(Objects::nonNull)
                .filter(RaftNode::isLeader)
                .map(n -> n.nodeConfig().nodeId())
                .findFirst();
        
        if (leaderId.isEmpty()) {
            throw new RuntimeException("No leader available");
        }
        
        RaftKVStore store = stores.get(leaderId.get());
        Optional<byte[]> value = store.get(key).get(5, TimeUnit.SECONDS);
        
        return value.map(bytes -> new String(bytes, StandardCharsets.UTF_8)).orElse(null);
    }
    
    @Override
    public void handleDelete(String key) throws Exception {
        String shardId = config.shardIds().iterator().next();
        
        Optional<String> leaderId = config.nodesForShard(shardId).stream()
                .map(NodeConfig::nodeId)
                .filter(nodeStatus::get)
                .map(nodes::get)
                .filter(Objects::nonNull)
                .filter(RaftNode::isLeader)
                .map(n -> n.nodeConfig().nodeId())
                .findFirst();
        
        if (leaderId.isEmpty()) {
            throw new RuntimeException("No leader available");
        }
        
        RaftKVStore store = stores.get(leaderId.get());
        store.delete(key).get(5, TimeUnit.SECONDS);
    }
    
    @Override
    public void killNode(String nodeId) throws Exception {
        RaftNode node = nodes.get(nodeId);
        RaftServer server = servers.get(nodeId);
        
        if (node != null && nodeStatus.getOrDefault(nodeId, false)) {
            log.info("[DEMO] Killing node {}...", nodeId);
            node.stop();
            nodeStatus.put(nodeId, false);
            
            if (server != null) {
                try {
                    server.stop();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            
            dashboardServer.broadcast("nodeKilled", Map.of("nodeId", nodeId));
        }
    }
    
    @Override
    public void restartNode(String nodeId) throws Exception {
        if (nodeStatus.getOrDefault(nodeId, false)) {
            throw new RuntimeException("Node is already running");
        }
        
        NodeConfig nodeConfig = config.findNode(nodeId).orElseThrow(
                () -> new RuntimeException("Node not found: " + nodeId));
        
        List<NodeConfig> shardNodes = config.nodesForShard(nodeConfig.shardId());
        
        log.info("[DEMO] Restarting node {}...", nodeId);
        startNode(nodeConfig, shardNodes);
        
        dashboardServer.broadcast("nodeRestarted", Map.of("nodeId", nodeId));
    }
    
    public static void main(String[] args) throws Exception {
        // Create a 3-node single-shard cluster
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
        
        DashboardDemo demo = new DashboardDemo(config, 8080);
        
        // Handle shutdown gracefully
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\nShutting down...");
            demo.shutdown();
        }));
        
        try {
            demo.start();
            
            // Keep running until interrupted
            System.out.println("Press Ctrl+C to stop the demo.");
            Thread.currentThread().join();
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            demo.shutdown();
        }
    }
}


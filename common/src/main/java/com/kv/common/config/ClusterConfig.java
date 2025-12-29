package com.kv.common.config;

import java.util.*;

/**
 * Configuration for the entire cluster, including all shards and nodes.
 * 
 * <p>Thread-safety: This class is immutable and thread-safe.
 */
public final class ClusterConfig {
    
    private final String clusterName;
    private final Map<String, List<NodeConfig>> shardNodes;
    private final RaftConfig raftConfig;
    
    private ClusterConfig(Builder builder) {
        this.clusterName = builder.clusterName;
        this.shardNodes = Map.copyOf(builder.shardNodes);
        this.raftConfig = builder.raftConfig;
    }
    
    public String clusterName() {
        return clusterName;
    }
    
    public Set<String> shardIds() {
        return shardNodes.keySet();
    }
    
    public List<NodeConfig> nodesForShard(String shardId) {
        return shardNodes.getOrDefault(shardId, List.of());
    }
    
    public Optional<NodeConfig> findNode(String nodeId) {
        return shardNodes.values().stream()
                .flatMap(List::stream)
                .filter(n -> n.nodeId().equals(nodeId))
                .findFirst();
    }
    
    public List<NodeConfig> allNodes() {
        return shardNodes.values().stream()
                .flatMap(List::stream)
                .toList();
    }
    
    public RaftConfig raftConfig() {
        return raftConfig;
    }
    
    public int totalShards() {
        return shardNodes.size();
    }
    
    public int totalNodes() {
        return shardNodes.values().stream()
                .mapToInt(List::size)
                .sum();
    }
    
    public static Builder builder() {
        return new Builder();
    }
    
    public static final class Builder {
        private String clusterName = "default-cluster";
        private final Map<String, List<NodeConfig>> shardNodes = new LinkedHashMap<>();
        private RaftConfig raftConfig = RaftConfig.defaultConfig();
        
        public Builder clusterName(String name) {
            this.clusterName = Objects.requireNonNull(name);
            return this;
        }
        
        public Builder addShard(String shardId, List<NodeConfig> nodes) {
            this.shardNodes.put(shardId, List.copyOf(nodes));
            return this;
        }
        
        public Builder raftConfig(RaftConfig config) {
            this.raftConfig = Objects.requireNonNull(config);
            return this;
        }
        
        public ClusterConfig build() {
            if (shardNodes.isEmpty()) {
                throw new IllegalStateException("At least one shard is required");
            }
            return new ClusterConfig(this);
        }
    }
    
    @Override
    public String toString() {
        return "ClusterConfig{" +
                "clusterName='" + clusterName + '\'' +
                ", totalShards=" + totalShards() +
                ", totalNodes=" + totalNodes() +
                '}';
    }
}


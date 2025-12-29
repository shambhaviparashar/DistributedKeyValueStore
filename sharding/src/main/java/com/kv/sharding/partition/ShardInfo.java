package com.kv.sharding.partition;

import com.kv.common.config.NodeConfig;

import java.util.List;

/**
 * Information about a shard (RAFT group).
 */
public record ShardInfo(
    String shardId,
    List<NodeConfig> nodes,
    String leaderId,
    long term,
    ShardStatus status
) {
    public enum ShardStatus {
        ONLINE,
        DEGRADED,  // Missing some replicas
        OFFLINE,   // No leader / majority unavailable
        REBALANCING
    }
    
    public ShardInfo {
        nodes = List.copyOf(nodes);
    }
    
    public boolean hasLeader() {
        return leaderId != null && !leaderId.isEmpty();
    }
    
    public int replicaCount() {
        return nodes.size();
    }
}


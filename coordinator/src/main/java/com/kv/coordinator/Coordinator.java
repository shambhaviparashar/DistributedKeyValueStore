package com.kv.coordinator;

import com.kv.common.config.ClusterConfig;
import com.kv.common.config.NodeConfig;
import com.kv.common.exception.NotLeaderException;
import com.kv.common.exception.ShardingException;
import com.kv.sharding.partition.ShardInfo;
import com.kv.sharding.routing.ShardRouter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Coordinator for client request routing.
 * 
 * Routes requests to the appropriate shard based on key.
 * Handles leader discovery and request retry.
 */
public class Coordinator {
    
    private static final Logger log = LoggerFactory.getLogger(Coordinator.class);
    
    private final ClusterConfig clusterConfig;
    private final ShardRouter shardRouter;
    private final Map<String, ShardConnection> shardConnections = new ConcurrentHashMap<>();
    
    public Coordinator(ClusterConfig clusterConfig) {
        this.clusterConfig = clusterConfig;
        this.shardRouter = new ShardRouter();
        initializeShards();
    }
    
    private void initializeShards() {
        for (String shardId : clusterConfig.shardIds()) {
            List<NodeConfig> nodes = clusterConfig.nodesForShard(shardId);
            ShardInfo shardInfo = new ShardInfo(
                shardId,
                nodes,
                null, // Leader unknown initially
                0,
                ShardInfo.ShardStatus.ONLINE
            );
            shardRouter.addShard(shardInfo);
        }
        log.info("Initialized {} shards", clusterConfig.totalShards());
    }
    
    /**
     * Get the value for a key.
     */
    public CompletableFuture<Optional<byte[]>> get(String key) {
        return getShardForKey(key)
                .thenCompose(shard -> getConnection(shard).get(key));
    }
    
    /**
     * Put a key-value pair.
     */
    public CompletableFuture<Void> put(String key, byte[] value) {
        return getShardForKey(key)
                .thenCompose(shard -> getConnection(shard).put(key, value));
    }
    
    /**
     * Delete a key.
     */
    public CompletableFuture<Boolean> delete(String key) {
        return getShardForKey(key)
                .thenCompose(shard -> getConnection(shard).delete(key));
    }
    
    /**
     * Compare and swap.
     */
    public CompletableFuture<Boolean> compareAndSwap(String key, byte[] expected, byte[] newValue) {
        return getShardForKey(key)
                .thenCompose(shard -> getConnection(shard).compareAndSwap(key, expected, newValue));
    }
    
    private CompletableFuture<ShardInfo> getShardForKey(String key) {
        return CompletableFuture.supplyAsync(() -> {
            ShardInfo shard = shardRouter.getShardForKey(key)
                    .orElseThrow(() -> new ShardingException("No shard available for key: " + key));
            
            if (shard.status() == ShardInfo.ShardStatus.OFFLINE) {
                throw new ShardingException("Shard " + shard.shardId() + " is offline");
            }
            
            return shard;
        });
    }
    
    private ShardConnection getConnection(ShardInfo shard) {
        return shardConnections.computeIfAbsent(shard.shardId(),
                id -> new ShardConnection(shard, clusterConfig.raftConfig()));
    }
    
    /**
     * Get cluster status.
     */
    public ClusterStatus getClusterStatus() {
        List<ShardStatus> shardStatuses = new ArrayList<>();
        
        for (ShardInfo shard : shardRouter.getAllShards()) {
            shardStatuses.add(new ShardStatus(
                shard.shardId(),
                shard.leaderId(),
                shard.nodes().stream().map(NodeConfig::nodeId).toList(),
                shard.term(),
                shard.status().name()
            ));
        }
        
        return new ClusterStatus(
            clusterConfig.clusterName(),
            shardStatuses,
            clusterConfig.totalNodes()
        );
    }
    
    /**
     * Update shard info (called when leader changes, etc).
     */
    public void updateShardInfo(String shardId, String leaderId, long term) {
        shardRouter.getShard(shardId).ifPresent(shard -> {
            ShardInfo updated = new ShardInfo(
                shard.shardId(),
                shard.nodes(),
                leaderId,
                term,
                leaderId != null ? ShardInfo.ShardStatus.ONLINE : ShardInfo.ShardStatus.DEGRADED
            );
            shardRouter.updateShard(updated);
            log.info("Updated shard {} leader to {} (term {})", shardId, leaderId, term);
        });
    }
    
    /**
     * Shutdown coordinator and release resources.
     */
    public void shutdown() {
        for (ShardConnection connection : shardConnections.values()) {
            connection.close();
        }
        shardConnections.clear();
    }
    
    public record ClusterStatus(
        String clusterName,
        List<ShardStatus> shards,
        int totalNodes
    ) {}
    
    public record ShardStatus(
        String shardId,
        String leaderId,
        List<String> nodeIds,
        long term,
        String status
    ) {}
}


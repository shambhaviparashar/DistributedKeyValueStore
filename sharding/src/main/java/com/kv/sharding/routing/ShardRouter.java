package com.kv.sharding.routing;

import com.kv.sharding.hash.ConsistentHashRing;
import com.kv.sharding.hash.JumpConsistentHash;
import com.kv.sharding.hash.MurmurHashingStrategy;
import com.kv.sharding.partition.ShardInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Routes keys to shards.
 * 
 * Supports both consistent hash ring and jump consistent hash.
 */
public class ShardRouter {
    
    private static final Logger log = LoggerFactory.getLogger(ShardRouter.class);
    
    public enum RoutingStrategy {
        CONSISTENT_HASH_RING,
        JUMP_CONSISTENT_HASH
    }
    
    private final RoutingStrategy strategy;
    private final ConsistentHashRing<String> hashRing;
    private final Map<String, ShardInfo> shardInfoMap = new ConcurrentHashMap<>();
    private final List<String> shardList = Collections.synchronizedList(new ArrayList<>());
    
    public ShardRouter(RoutingStrategy strategy, int vnodeCount) {
        this.strategy = strategy;
        this.hashRing = new ConsistentHashRing<>(vnodeCount);
    }
    
    public ShardRouter() {
        this(RoutingStrategy.CONSISTENT_HASH_RING, 150);
    }
    
    /**
     * Add a shard to the router.
     */
    public void addShard(ShardInfo shardInfo) {
        shardInfoMap.put(shardInfo.shardId(), shardInfo);
        
        if (strategy == RoutingStrategy.CONSISTENT_HASH_RING) {
            hashRing.addNode(shardInfo.shardId());
        } else {
            if (!shardList.contains(shardInfo.shardId())) {
                shardList.add(shardInfo.shardId());
                Collections.sort(shardList); // Keep sorted for consistency
            }
        }
        
        log.info("Added shard {} with {} nodes", 
                shardInfo.shardId(), shardInfo.replicaCount());
    }
    
    /**
     * Remove a shard from the router.
     */
    public void removeShard(String shardId) {
        shardInfoMap.remove(shardId);
        
        if (strategy == RoutingStrategy.CONSISTENT_HASH_RING) {
            hashRing.removeNode(shardId);
        } else {
            shardList.remove(shardId);
        }
        
        log.info("Removed shard {}", shardId);
    }
    
    /**
     * Update shard info (e.g., leader change).
     */
    public void updateShard(ShardInfo shardInfo) {
        shardInfoMap.put(shardInfo.shardId(), shardInfo);
    }
    
    /**
     * Get the shard responsible for a key.
     */
    public Optional<ShardInfo> getShardForKey(String key) {
        String shardId = getShardIdForKey(key);
        if (shardId == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(shardInfoMap.get(shardId));
    }
    
    /**
     * Get the shard ID responsible for a key.
     */
    public String getShardIdForKey(String key) {
        if (strategy == RoutingStrategy.CONSISTENT_HASH_RING) {
            return hashRing.getNode(key).orElse(null);
        } else {
            if (shardList.isEmpty()) {
                return null;
            }
            int index = JumpConsistentHash.shardForKey(
                    key, shardList.size(), MurmurHashingStrategy.getInstance());
            return shardList.get(index);
        }
    }
    
    /**
     * Get shard info by ID.
     */
    public Optional<ShardInfo> getShard(String shardId) {
        return Optional.ofNullable(shardInfoMap.get(shardId));
    }
    
    /**
     * Get all shards.
     */
    public Collection<ShardInfo> getAllShards() {
        return new ArrayList<>(shardInfoMap.values());
    }
    
    /**
     * Get number of shards.
     */
    public int shardCount() {
        return shardInfoMap.size();
    }
    
    /**
     * Check if a shard exists.
     */
    public boolean hasShard(String shardId) {
        return shardInfoMap.containsKey(shardId);
    }
    
    /**
     * Get distribution of sample keys across shards.
     */
    public Map<String, Double> getDistribution(int sampleSize) {
        Map<String, Integer> counts = new HashMap<>();
        
        for (int i = 0; i < sampleSize; i++) {
            String key = "sample-" + i;
            String shardId = getShardIdForKey(key);
            if (shardId != null) {
                counts.merge(shardId, 1, Integer::sum);
            }
        }
        
        Map<String, Double> distribution = new HashMap<>();
        for (Map.Entry<String, Integer> entry : counts.entrySet()) {
            distribution.put(entry.getKey(), 
                    entry.getValue() * 100.0 / sampleSize);
        }
        return distribution;
    }
}


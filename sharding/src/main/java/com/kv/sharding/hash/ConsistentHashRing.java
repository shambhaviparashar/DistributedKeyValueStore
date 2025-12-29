package com.kv.sharding.hash;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Consistent hash ring implementation.
 * 
 * Uses virtual nodes for even distribution.
 * Keys are assigned to the first node clockwise on the ring.
 * 
 * <p>Thread-safety: This class is thread-safe.
 */
public class ConsistentHashRing<T> {
    
    private static final Logger log = LoggerFactory.getLogger(ConsistentHashRing.class);
    
    private final NavigableMap<Long, T> ring = new TreeMap<>();
    private final Map<T, Integer> nodeVnodes = new HashMap<>();
    private final HashingStrategy hashingStrategy;
    private final int defaultVnodeCount;
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    
    public ConsistentHashRing(HashingStrategy hashingStrategy, int defaultVnodeCount) {
        this.hashingStrategy = hashingStrategy;
        this.defaultVnodeCount = defaultVnodeCount;
    }
    
    public ConsistentHashRing(int defaultVnodeCount) {
        this(MurmurHashingStrategy.getInstance(), defaultVnodeCount);
    }
    
    /**
     * Add a node to the ring with default number of virtual nodes.
     */
    public void addNode(T node) {
        addNode(node, defaultVnodeCount);
    }
    
    /**
     * Add a node to the ring with specified number of virtual nodes.
     */
    public void addNode(T node, int vnodeCount) {
        lock.writeLock().lock();
        try {
            if (nodeVnodes.containsKey(node)) {
                log.warn("Node {} already exists in ring", node);
                return;
            }
            
            for (int i = 0; i < vnodeCount; i++) {
                String vnodeKey = node.toString() + "#" + i;
                long hash = hashingStrategy.hash(vnodeKey);
                ring.put(hash, node);
            }
            
            nodeVnodes.put(node, vnodeCount);
            log.debug("Added node {} with {} virtual nodes", node, vnodeCount);
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Remove a node from the ring.
     */
    public void removeNode(T node) {
        lock.writeLock().lock();
        try {
            Integer vnodeCount = nodeVnodes.remove(node);
            if (vnodeCount == null) {
                log.warn("Node {} not found in ring", node);
                return;
            }
            
            for (int i = 0; i < vnodeCount; i++) {
                String vnodeKey = node.toString() + "#" + i;
                long hash = hashingStrategy.hash(vnodeKey);
                ring.remove(hash);
            }
            
            log.debug("Removed node {} with {} virtual nodes", node, vnodeCount);
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Get the node responsible for a key.
     * 
     * @return The node, or empty if ring is empty
     */
    public Optional<T> getNode(String key) {
        lock.readLock().lock();
        try {
            if (ring.isEmpty()) {
                return Optional.empty();
            }
            
            long hash = hashingStrategy.hash(key);
            
            // Find first node clockwise from hash
            Map.Entry<Long, T> entry = ring.ceilingEntry(hash);
            if (entry == null) {
                // Wrap around to first node
                entry = ring.firstEntry();
            }
            
            return Optional.of(entry.getValue());
            
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Get N nodes for a key (for replication).
     */
    public List<T> getNodes(String key, int count) {
        lock.readLock().lock();
        try {
            if (ring.isEmpty()) {
                return List.of();
            }
            
            Set<T> uniqueNodes = new LinkedHashSet<>();
            long hash = hashingStrategy.hash(key);
            
            // Start from hash position and walk clockwise
            NavigableMap<Long, T> tailMap = ring.tailMap(hash, true);
            
            // First pass: tail of ring from hash
            for (T node : tailMap.values()) {
                uniqueNodes.add(node);
                if (uniqueNodes.size() >= count) {
                    break;
                }
            }
            
            // Second pass: head of ring if we need more
            if (uniqueNodes.size() < count) {
                for (T node : ring.values()) {
                    uniqueNodes.add(node);
                    if (uniqueNodes.size() >= count) {
                        break;
                    }
                }
            }
            
            return new ArrayList<>(uniqueNodes);
            
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Get all nodes in the ring.
     */
    public Set<T> getAllNodes() {
        lock.readLock().lock();
        try {
            return new HashSet<>(nodeVnodes.keySet());
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Get number of nodes in the ring.
     */
    public int size() {
        lock.readLock().lock();
        try {
            return nodeVnodes.size();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Check if ring is empty.
     */
    public boolean isEmpty() {
        lock.readLock().lock();
        try {
            return ring.isEmpty();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Get the distribution of keys across nodes.
     * Useful for debugging and testing.
     */
    public Map<T, Double> getDistribution(int sampleSize) {
        lock.readLock().lock();
        try {
            Map<T, Integer> counts = new HashMap<>();
            for (int i = 0; i < sampleSize; i++) {
                String key = "sample-key-" + i;
                getNode(key).ifPresent(node -> 
                        counts.merge(node, 1, Integer::sum));
            }
            
            Map<T, Double> distribution = new HashMap<>();
            for (Map.Entry<T, Integer> entry : counts.entrySet()) {
                distribution.put(entry.getKey(), 
                        entry.getValue() * 100.0 / sampleSize);
            }
            return distribution;
            
        } finally {
            lock.readLock().unlock();
        }
    }
}


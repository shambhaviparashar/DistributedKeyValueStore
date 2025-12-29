package com.kv.sharding.hash;

/**
 * Strategy Pattern: Interface for different hashing algorithms.
 * 
 * Allows pluggable hash functions for consistent hashing.
 */
public interface HashingStrategy {
    
    /**
     * Compute hash of a key.
     * 
     * @param key The key to hash
     * @return Hash value in range [0, 2^32)
     */
    long hash(String key);
    
    /**
     * @return Name of this hashing strategy
     */
    String name();
}


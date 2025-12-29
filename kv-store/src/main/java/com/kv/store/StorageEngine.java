package com.kv.store;

import java.util.Map;
import java.util.Optional;

/**
 * Storage engine interface for key-value operations.
 * Provides low-level storage operations.
 * 
 * <p>Thread-safety: Implementations must be thread-safe.
 */
public interface StorageEngine {
    
    /**
     * Get a value by key.
     */
    Optional<byte[]> get(String key);
    
    /**
     * Put a key-value pair.
     */
    void put(String key, byte[] value);
    
    /**
     * Delete a key.
     * 
     * @return true if the key existed
     */
    boolean delete(String key);
    
    /**
     * Check if a key exists.
     */
    boolean containsKey(String key);
    
    /**
     * Compare and swap operation.
     * 
     * @return true if the swap was performed
     */
    boolean compareAndSwap(String key, byte[] expected, byte[] newValue);
    
    /**
     * Scan a range of keys.
     * 
     * @param startKey Inclusive start
     * @param endKey Exclusive end
     * @param limit Maximum number of results
     */
    Map<String, byte[]> scan(String startKey, String endKey, int limit);
    
    /**
     * Get all keys and values (for snapshotting).
     */
    Map<String, byte[]> getAll();
    
    /**
     * Clear all data and restore from snapshot.
     */
    void restore(Map<String, byte[]> data);
    
    /**
     * Get the number of keys.
     */
    int size();
    
    /**
     * Close and release resources.
     */
    void close();
}


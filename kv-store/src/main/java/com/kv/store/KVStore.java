package com.kv.store;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * High-level key-value store interface.
 * Provides async operations that go through RAFT consensus.
 */
public interface KVStore {
    
    /**
     * Get a value by key.
     * This is a linearizable read.
     */
    CompletableFuture<Optional<byte[]>> get(String key);
    
    /**
     * Put a key-value pair.
     * Returns when the operation is committed.
     */
    CompletableFuture<Void> put(String key, byte[] value);
    
    /**
     * Delete a key.
     * Returns true if the key existed.
     */
    CompletableFuture<Boolean> delete(String key);
    
    /**
     * Compare and swap.
     * Returns true if the swap was performed.
     */
    CompletableFuture<Boolean> compareAndSwap(String key, byte[] expected, byte[] newValue);
    
    /**
     * Get and set atomically.
     * Returns the old value.
     */
    CompletableFuture<byte[]> getAndSet(String key, byte[] value);
    
    /**
     * Scan a range of keys.
     */
    CompletableFuture<Map<String, byte[]>> scan(String startKey, String endKey, int limit);
}


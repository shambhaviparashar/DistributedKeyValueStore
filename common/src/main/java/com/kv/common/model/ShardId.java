package com.kv.common.model;

import java.util.Objects;

/**
 * Strongly-typed identifier for a shard (RAFT group).
 */
public record ShardId(String value) {
    
    public ShardId {
        Objects.requireNonNull(value, "Shard ID cannot be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException("Shard ID cannot be blank");
        }
    }
    
    public static ShardId of(String value) {
        return new ShardId(value);
    }
    
    @Override
    public String toString() {
        return value;
    }
}


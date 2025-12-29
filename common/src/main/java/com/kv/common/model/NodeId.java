package com.kv.common.model;

import java.util.Objects;

/**
 * Strongly-typed identifier for a RAFT node.
 */
public record NodeId(String value) {
    
    public NodeId {
        Objects.requireNonNull(value, "Node ID cannot be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException("Node ID cannot be blank");
        }
    }
    
    public static NodeId of(String value) {
        return new NodeId(value);
    }
    
    @Override
    public String toString() {
        return value;
    }
}


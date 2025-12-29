package com.kv.common.config;

import java.util.Objects;

/**
 * Configuration for a single RAFT node.
 * 
 * <p>Thread-safety: This class is immutable and thread-safe.
 */
public final class NodeConfig {
    
    private final String nodeId;
    private final String host;
    private final int raftPort;
    private final int clientPort;
    private final String shardId;
    
    private NodeConfig(Builder builder) {
        this.nodeId = builder.nodeId;
        this.host = builder.host;
        this.raftPort = builder.raftPort;
        this.clientPort = builder.clientPort;
        this.shardId = builder.shardId;
    }
    
    public String nodeId() {
        return nodeId;
    }
    
    public String host() {
        return host;
    }
    
    public int raftPort() {
        return raftPort;
    }
    
    public int clientPort() {
        return clientPort;
    }
    
    public String shardId() {
        return shardId;
    }
    
    public String raftAddress() {
        return host + ":" + raftPort;
    }
    
    public String clientAddress() {
        return host + ":" + clientPort;
    }
    
    public static Builder builder() {
        return new Builder();
    }
    
    public static final class Builder {
        private String nodeId;
        private String host = "localhost";
        private int raftPort;
        private int clientPort;
        private String shardId;
        
        public Builder nodeId(String nodeId) {
            this.nodeId = Objects.requireNonNull(nodeId);
            return this;
        }
        
        public Builder host(String host) {
            this.host = Objects.requireNonNull(host);
            return this;
        }
        
        public Builder raftPort(int port) {
            if (port <= 0 || port > 65535) {
                throw new IllegalArgumentException("Invalid port: " + port);
            }
            this.raftPort = port;
            return this;
        }
        
        public Builder clientPort(int port) {
            if (port <= 0 || port > 65535) {
                throw new IllegalArgumentException("Invalid port: " + port);
            }
            this.clientPort = port;
            return this;
        }
        
        public Builder shardId(String shardId) {
            this.shardId = Objects.requireNonNull(shardId);
            return this;
        }
        
        public NodeConfig build() {
            Objects.requireNonNull(nodeId, "Node ID is required");
            Objects.requireNonNull(shardId, "Shard ID is required");
            if (raftPort == 0) {
                throw new IllegalStateException("RAFT port is required");
            }
            if (clientPort == 0) {
                throw new IllegalStateException("Client port is required");
            }
            return new NodeConfig(this);
        }
    }
    
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        NodeConfig that = (NodeConfig) o;
        return Objects.equals(nodeId, that.nodeId);
    }
    
    @Override
    public int hashCode() {
        return Objects.hash(nodeId);
    }
    
    @Override
    public String toString() {
        return "NodeConfig{" +
                "nodeId='" + nodeId + '\'' +
                ", host='" + host + '\'' +
                ", raftPort=" + raftPort +
                ", clientPort=" + clientPort +
                ", shardId='" + shardId + '\'' +
                '}';
    }
}


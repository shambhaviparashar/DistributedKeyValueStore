package com.kv.common.config;

import java.time.Duration;
import java.util.Objects;

/**
 * Immutable configuration for RAFT consensus protocol.
 * Uses Builder pattern for flexible construction.
 * 
 * <p>Thread-safety: This class is immutable and thread-safe.
 */
public final class RaftConfig {
    
    private final Duration electionTimeoutMin;
    private final Duration electionTimeoutMax;
    private final Duration heartbeatInterval;
    private final Duration rpcTimeout;
    private final int snapshotThreshold;
    private final int maxLogEntriesPerAppend;
    private final String dataDir;
    private final boolean walEnabled;
    
    private RaftConfig(Builder builder) {
        this.electionTimeoutMin = builder.electionTimeoutMin;
        this.electionTimeoutMax = builder.electionTimeoutMax;
        this.heartbeatInterval = builder.heartbeatInterval;
        this.rpcTimeout = builder.rpcTimeout;
        this.snapshotThreshold = builder.snapshotThreshold;
        this.maxLogEntriesPerAppend = builder.maxLogEntriesPerAppend;
        this.dataDir = builder.dataDir;
        this.walEnabled = builder.walEnabled;
    }
    
    public Duration electionTimeoutMin() {
        return electionTimeoutMin;
    }
    
    public Duration electionTimeoutMax() {
        return electionTimeoutMax;
    }
    
    public Duration heartbeatInterval() {
        return heartbeatInterval;
    }
    
    public Duration rpcTimeout() {
        return rpcTimeout;
    }
    
    public int snapshotThreshold() {
        return snapshotThreshold;
    }
    
    public int maxLogEntriesPerAppend() {
        return maxLogEntriesPerAppend;
    }
    
    public String dataDir() {
        return dataDir;
    }
    
    public boolean walEnabled() {
        return walEnabled;
    }
    
    public static Builder builder() {
        return new Builder();
    }
    
    public static RaftConfig defaultConfig() {
        return builder().build();
    }
    
    /**
     * Builder for RaftConfig with sensible defaults.
     */
    public static final class Builder {
        private Duration electionTimeoutMin = Duration.ofMillis(150);
        private Duration electionTimeoutMax = Duration.ofMillis(300);
        private Duration heartbeatInterval = Duration.ofMillis(50);
        private Duration rpcTimeout = Duration.ofMillis(100);
        private int snapshotThreshold = 10000;
        private int maxLogEntriesPerAppend = 100;
        private String dataDir = "./data";
        private boolean walEnabled = true;
        
        public Builder electionTimeoutMin(Duration timeout) {
            this.electionTimeoutMin = Objects.requireNonNull(timeout);
            return this;
        }
        
        public Builder electionTimeoutMax(Duration timeout) {
            this.electionTimeoutMax = Objects.requireNonNull(timeout);
            return this;
        }
        
        public Builder heartbeatInterval(Duration interval) {
            this.heartbeatInterval = Objects.requireNonNull(interval);
            return this;
        }
        
        public Builder rpcTimeout(Duration timeout) {
            this.rpcTimeout = Objects.requireNonNull(timeout);
            return this;
        }
        
        public Builder snapshotThreshold(int threshold) {
            if (threshold <= 0) {
                throw new IllegalArgumentException("Snapshot threshold must be positive");
            }
            this.snapshotThreshold = threshold;
            return this;
        }
        
        public Builder maxLogEntriesPerAppend(int max) {
            if (max <= 0) {
                throw new IllegalArgumentException("Max log entries must be positive");
            }
            this.maxLogEntriesPerAppend = max;
            return this;
        }
        
        public Builder dataDir(String dir) {
            this.dataDir = Objects.requireNonNull(dir);
            return this;
        }
        
        public Builder walEnabled(boolean enabled) {
            this.walEnabled = enabled;
            return this;
        }
        
        public RaftConfig build() {
            if (electionTimeoutMin.compareTo(electionTimeoutMax) > 0) {
                throw new IllegalStateException("Election timeout min must be <= max");
            }
            if (heartbeatInterval.compareTo(electionTimeoutMin) >= 0) {
                throw new IllegalStateException("Heartbeat interval must be < election timeout min");
            }
            return new RaftConfig(this);
        }
    }
    
    @Override
    public String toString() {
        return "RaftConfig{" +
                "electionTimeoutMin=" + electionTimeoutMin +
                ", electionTimeoutMax=" + electionTimeoutMax +
                ", heartbeatInterval=" + heartbeatInterval +
                ", rpcTimeout=" + rpcTimeout +
                ", snapshotThreshold=" + snapshotThreshold +
                ", dataDir='" + dataDir + '\'' +
                ", walEnabled=" + walEnabled +
                '}';
    }
}


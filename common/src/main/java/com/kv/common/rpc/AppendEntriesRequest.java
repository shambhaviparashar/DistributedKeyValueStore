package com.kv.common.rpc;

import java.util.List;

/**
 * AppendEntries RPC request.
 * Used for log replication and heartbeats (empty entries list).
 */
public record AppendEntriesRequest(
    long term,           // Leader's term
    String leaderId,     // So followers can redirect clients
    long prevLogIndex,   // Index of log entry immediately preceding new ones
    long prevLogTerm,    // Term of prevLogIndex entry
    List<LogEntryData> entries, // Log entries to store (empty for heartbeat)
    long leaderCommit    // Leader's commitIndex
) {
    
    public AppendEntriesRequest {
        entries = entries != null ? List.copyOf(entries) : List.of();
    }
    
    public boolean isHeartbeat() {
        return entries.isEmpty();
    }
    
    public static Builder builder() {
        return new Builder();
    }
    
    public static final class Builder {
        private long term;
        private String leaderId;
        private long prevLogIndex;
        private long prevLogTerm;
        private List<LogEntryData> entries = List.of();
        private long leaderCommit;
        
        public Builder term(long term) {
            this.term = term;
            return this;
        }
        
        public Builder leaderId(String leaderId) {
            this.leaderId = leaderId;
            return this;
        }
        
        public Builder prevLogIndex(long prevLogIndex) {
            this.prevLogIndex = prevLogIndex;
            return this;
        }
        
        public Builder prevLogTerm(long prevLogTerm) {
            this.prevLogTerm = prevLogTerm;
            return this;
        }
        
        public Builder entries(List<LogEntryData> entries) {
            this.entries = entries;
            return this;
        }
        
        public Builder leaderCommit(long leaderCommit) {
            this.leaderCommit = leaderCommit;
            return this;
        }
        
        public AppendEntriesRequest build() {
            return new AppendEntriesRequest(term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit);
        }
    }
}


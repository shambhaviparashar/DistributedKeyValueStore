package com.kv.raft.replication;

/**
 * Tracks replication progress for a single follower.
 * Used by the leader to manage AppendEntries RPCs.
 * 
 * <p>Thread-safety: Access should be synchronized externally.
 */
public class FollowerProgress {
    
    private final String nodeId;
    private long nextIndex;   // Index of next log entry to send
    private long matchIndex;  // Highest log entry known to be replicated
    
    public FollowerProgress(String nodeId, long nextIndex, long matchIndex) {
        this.nodeId = nodeId;
        this.nextIndex = nextIndex;
        this.matchIndex = matchIndex;
    }
    
    public String nodeId() {
        return nodeId;
    }
    
    public long nextIndex() {
        return nextIndex;
    }
    
    public void setNextIndex(long nextIndex) {
        this.nextIndex = nextIndex;
    }
    
    public long matchIndex() {
        return matchIndex;
    }
    
    public void setMatchIndex(long matchIndex) {
        this.matchIndex = matchIndex;
    }
    
    @Override
    public String toString() {
        return "FollowerProgress{" +
                "nodeId='" + nodeId + '\'' +
                ", nextIndex=" + nextIndex +
                ", matchIndex=" + matchIndex +
                '}';
    }
}


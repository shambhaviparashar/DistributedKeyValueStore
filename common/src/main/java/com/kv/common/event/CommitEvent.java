package com.kv.common.event;

import java.time.Instant;

/**
 * Event fired when log entries are committed.
 */
public record CommitEvent(
    Instant timestamp,
    String sourceNodeId,
    String shardId,
    long commitIndex,
    long term
) implements Event {
    
    public CommitEvent {
        if (timestamp == null) {
            timestamp = Instant.now();
        }
    }
    
    public static CommitEvent of(String sourceNodeId, String shardId, long commitIndex, long term) {
        return new CommitEvent(Instant.now(), sourceNodeId, shardId, commitIndex, term);
    }
}


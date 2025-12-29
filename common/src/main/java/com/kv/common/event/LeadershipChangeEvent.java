package com.kv.common.event;

import java.time.Instant;
import java.util.Optional;

/**
 * Event fired when leadership changes in a RAFT group.
 */
public record LeadershipChangeEvent(
    Instant timestamp,
    String sourceNodeId,
    String shardId,
    long term,
    Optional<String> oldLeaderId,
    Optional<String> newLeaderId
) implements Event {
    
    public LeadershipChangeEvent {
        if (timestamp == null) {
            timestamp = Instant.now();
        }
    }
    
    public static LeadershipChangeEvent newLeader(String sourceNodeId, String shardId, 
            long term, String oldLeaderId, String newLeaderId) {
        return new LeadershipChangeEvent(
            Instant.now(),
            sourceNodeId,
            shardId,
            term,
            Optional.ofNullable(oldLeaderId),
            Optional.ofNullable(newLeaderId)
        );
    }
    
    public static LeadershipChangeEvent leaderLost(String sourceNodeId, String shardId,
            long term, String oldLeaderId) {
        return new LeadershipChangeEvent(
            Instant.now(),
            sourceNodeId,
            shardId,
            term,
            Optional.of(oldLeaderId),
            Optional.empty()
        );
    }
    
    public boolean hasLeader() {
        return newLeaderId.isPresent();
    }
}


package com.kv.common.event;

import java.time.Instant;

/**
 * Event fired when a RAFT node changes state (Follower/Candidate/Leader).
 */
public record StateTransitionEvent(
    Instant timestamp,
    String sourceNodeId,
    String shardId,
    String fromState,
    String toState,
    long term
) implements Event {
    
    public StateTransitionEvent {
        if (timestamp == null) {
            timestamp = Instant.now();
        }
    }
    
    public static StateTransitionEvent of(String sourceNodeId, String shardId,
            String fromState, String toState, long term) {
        return new StateTransitionEvent(
            Instant.now(),
            sourceNodeId,
            shardId,
            fromState,
            toState,
            term
        );
    }
}


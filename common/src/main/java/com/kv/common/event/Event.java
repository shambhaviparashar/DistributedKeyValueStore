package com.kv.common.event;

import java.time.Instant;

/**
 * Base interface for all events in the system.
 * Events are immutable and contain a timestamp.
 */
public sealed interface Event 
    permits LeadershipChangeEvent, CommitEvent, MembershipChangeEvent, StateTransitionEvent {
    
    /**
     * @return The timestamp when this event occurred
     */
    Instant timestamp();
    
    /**
     * @return The source node ID that generated this event
     */
    String sourceNodeId();
}


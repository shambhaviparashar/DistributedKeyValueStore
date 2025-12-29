package com.kv.common.event;

import java.time.Instant;
import java.util.List;

/**
 * Event fired when cluster membership changes.
 */
public record MembershipChangeEvent(
    Instant timestamp,
    String sourceNodeId,
    String shardId,
    ChangeType changeType,
    String affectedNodeId,
    List<String> currentMembers
) implements Event {
    
    public enum ChangeType {
        NODE_ADDED,
        NODE_REMOVED,
        NODE_FAILED
    }
    
    public MembershipChangeEvent {
        if (timestamp == null) {
            timestamp = Instant.now();
        }
        currentMembers = List.copyOf(currentMembers);
    }
    
    public static MembershipChangeEvent nodeAdded(String sourceNodeId, String shardId,
            String addedNodeId, List<String> currentMembers) {
        return new MembershipChangeEvent(
            Instant.now(),
            sourceNodeId,
            shardId,
            ChangeType.NODE_ADDED,
            addedNodeId,
            currentMembers
        );
    }
    
    public static MembershipChangeEvent nodeRemoved(String sourceNodeId, String shardId,
            String removedNodeId, List<String> currentMembers) {
        return new MembershipChangeEvent(
            Instant.now(),
            sourceNodeId,
            shardId,
            ChangeType.NODE_REMOVED,
            removedNodeId,
            currentMembers
        );
    }
    
    public static MembershipChangeEvent nodeFailed(String sourceNodeId, String shardId,
            String failedNodeId, List<String> currentMembers) {
        return new MembershipChangeEvent(
            Instant.now(),
            sourceNodeId,
            shardId,
            ChangeType.NODE_FAILED,
            failedNodeId,
            currentMembers
        );
    }
}


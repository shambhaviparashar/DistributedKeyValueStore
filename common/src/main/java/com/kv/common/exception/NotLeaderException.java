package com.kv.common.exception;

import java.util.Optional;

/**
 * Thrown when an operation is attempted on a non-leader node.
 * Contains optional hint about the current leader.
 */
public class NotLeaderException extends RaftException {
    
    private final String leaderId;
    private final String leaderAddress;
    
    public NotLeaderException(String message) {
        super(message);
        this.leaderId = null;
        this.leaderAddress = null;
    }
    
    public NotLeaderException(String message, String leaderId, String leaderAddress) {
        super(message);
        this.leaderId = leaderId;
        this.leaderAddress = leaderAddress;
    }
    
    public Optional<String> leaderId() {
        return Optional.ofNullable(leaderId);
    }
    
    public Optional<String> leaderAddress() {
        return Optional.ofNullable(leaderAddress);
    }
}


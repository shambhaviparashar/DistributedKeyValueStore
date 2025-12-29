package com.kv.common.exception;

/**
 * Base exception for all RAFT-related errors.
 */
public class RaftException extends RuntimeException {
    
    public RaftException(String message) {
        super(message);
    }
    
    public RaftException(String message, Throwable cause) {
        super(message, cause);
    }
}


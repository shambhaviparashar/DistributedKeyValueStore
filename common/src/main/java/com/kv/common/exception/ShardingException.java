package com.kv.common.exception;

/**
 * Exception for sharding-related errors.
 */
public class ShardingException extends RuntimeException {
    
    public ShardingException(String message) {
        super(message);
    }
    
    public ShardingException(String message, Throwable cause) {
        super(message, cause);
    }
}


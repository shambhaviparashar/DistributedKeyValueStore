package com.kv.common.event;

/**
 * Listener interface for handling RAFT events (Observer Pattern).
 * 
 * @param <E> The type of event this listener handles
 */
@FunctionalInterface
public interface EventListener<E extends Event> {
    
    /**
     * Called when an event occurs.
     * Implementations should be non-blocking and thread-safe.
     * 
     * @param event The event that occurred
     */
    void onEvent(E event);
}


package com.kv.raft.statemachine;

import com.kv.raft.command.Command;

import java.util.Optional;

/**
 * State machine interface for applying committed commands.
 * 
 * The state machine maintains the actual application state.
 * Commands are applied in order of their log index.
 * 
 * <p>Thread-safety: Implementations must be thread-safe.
 */
public interface StateMachine {
    
    /**
     * Apply a committed command to the state machine.
     * 
     * @param command The command to apply
     * @return Result of the command, if any
     */
    Optional<byte[]> apply(Command command);
    
    /**
     * Get a value from the state machine.
     * This is a read-only operation.
     * 
     * @param key The key to retrieve
     * @return The value, or empty if not found
     */
    Optional<byte[]> get(String key);
    
    /**
     * Take a snapshot of the current state.
     * 
     * @return Serialized snapshot data
     */
    byte[] takeSnapshot();
    
    /**
     * Restore state from a snapshot.
     * 
     * @param snapshot The snapshot data
     */
    void restoreFromSnapshot(byte[] snapshot);
}


package com.kv.raft.command;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * Command Pattern: Sealed interface for all commands that can be replicated.
 * 
 * Commands encapsulate operations as objects for replication across the cluster.
 * Each command knows how to serialize itself and can be applied to a state machine.
 * 
 * <p>Thread-safety: Command implementations must be immutable and thread-safe.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
    @JsonSubTypes.Type(value = PutCommand.class, name = "put"),
    @JsonSubTypes.Type(value = DeleteCommand.class, name = "delete"),
    @JsonSubTypes.Type(value = NoOpCommand.class, name = "noop"),
    @JsonSubTypes.Type(value = ConfigChangeCommand.class, name = "config")
})
public sealed interface Command 
    permits PutCommand, DeleteCommand, NoOpCommand, ConfigChangeCommand {
    
    /**
     * @return Unique identifier for deduplication
     */
    String clientId();
    
    /**
     * @return Request sequence number for deduplication
     */
    long requestId();
    
    /**
     * @return The type of command for logging/debugging
     */
    String type();
}


package com.kv.raft.command;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Objects;

/**
 * Command to delete a key from the store.
 */
public record DeleteCommand(
    @JsonProperty("clientId") String clientId,
    @JsonProperty("requestId") long requestId,
    @JsonProperty("key") String key
) implements Command {
    
    @JsonCreator
    public DeleteCommand {
        Objects.requireNonNull(clientId, "clientId cannot be null");
        Objects.requireNonNull(key, "key cannot be null");
    }
    
    @Override
    public String type() {
        return "DELETE";
    }
}


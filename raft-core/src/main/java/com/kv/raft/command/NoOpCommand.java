package com.kv.raft.command;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * No-operation command used when a leader is first elected.
 * Ensures the leader can commit entries from previous terms.
 */
public record NoOpCommand(
    @JsonProperty("clientId") String clientId,
    @JsonProperty("requestId") long requestId
) implements Command {
    
    @JsonCreator
    public NoOpCommand {
        if (clientId == null) {
            clientId = "system";
        }
    }
    
    public static NoOpCommand create() {
        return new NoOpCommand("system", System.nanoTime());
    }
    
    @Override
    public String type() {
        return "NOOP";
    }
}


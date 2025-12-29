package com.kv.raft.command;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.Objects;

/**
 * Command to change cluster configuration (add/remove nodes).
 */
public record ConfigChangeCommand(
    @JsonProperty("clientId") String clientId,
    @JsonProperty("requestId") long requestId,
    @JsonProperty("changeType") ConfigChangeType changeType,
    @JsonProperty("nodeId") String nodeId,
    @JsonProperty("nodeAddress") String nodeAddress,
    @JsonProperty("newConfiguration") List<String> newConfiguration
) implements Command {
    
    public enum ConfigChangeType {
        ADD_NODE,
        REMOVE_NODE
    }
    
    @JsonCreator
    public ConfigChangeCommand {
        Objects.requireNonNull(clientId, "clientId cannot be null");
        Objects.requireNonNull(changeType, "changeType cannot be null");
        Objects.requireNonNull(nodeId, "nodeId cannot be null");
        newConfiguration = newConfiguration != null ? List.copyOf(newConfiguration) : List.of();
    }
    
    @Override
    public String type() {
        return "CONFIG_CHANGE";
    }
    
    public static ConfigChangeCommand addNode(String clientId, long requestId,
            String nodeId, String nodeAddress, List<String> newConfig) {
        return new ConfigChangeCommand(clientId, requestId, ConfigChangeType.ADD_NODE,
                nodeId, nodeAddress, newConfig);
    }
    
    public static ConfigChangeCommand removeNode(String clientId, long requestId,
            String nodeId, List<String> newConfig) {
        return new ConfigChangeCommand(clientId, requestId, ConfigChangeType.REMOVE_NODE,
                nodeId, null, newConfig);
    }
}


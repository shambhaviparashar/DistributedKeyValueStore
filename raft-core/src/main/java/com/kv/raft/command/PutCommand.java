package com.kv.raft.command;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Arrays;
import java.util.Objects;

/**
 * Command to put a key-value pair into the store.
 */
public record PutCommand(
    @JsonProperty("clientId") String clientId,
    @JsonProperty("requestId") long requestId,
    @JsonProperty("key") String key,
    @JsonProperty("value") byte[] value
) implements Command {
    
    @JsonCreator
    public PutCommand {
        Objects.requireNonNull(clientId, "clientId cannot be null");
        Objects.requireNonNull(key, "key cannot be null");
        Objects.requireNonNull(value, "value cannot be null");
        value = Arrays.copyOf(value, value.length); // Defensive copy
    }
    
    @Override
    public String type() {
        return "PUT";
    }
    
    @Override
    public byte[] value() {
        return Arrays.copyOf(value, value.length); // Defensive copy
    }
    
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        PutCommand that = (PutCommand) o;
        return requestId == that.requestId 
                && Objects.equals(clientId, that.clientId)
                && Objects.equals(key, that.key)
                && Arrays.equals(value, that.value);
    }
    
    @Override
    public int hashCode() {
        int result = Objects.hash(clientId, requestId, key);
        result = 31 * result + Arrays.hashCode(value);
        return result;
    }
    
    @Override
    public String toString() {
        return "PutCommand{" +
                "clientId='" + clientId + '\'' +
                ", requestId=" + requestId +
                ", key='" + key + '\'' +
                ", valueSize=" + value.length +
                '}';
    }
}


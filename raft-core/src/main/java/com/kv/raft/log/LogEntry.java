package com.kv.raft.log;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kv.common.rpc.LogEntryData;
import com.kv.raft.command.Command;

/**
 * A single entry in the RAFT log.
 * Each entry contains a command and the term when it was received.
 */
public record LogEntry(
    long index,      // Position in the log (1-indexed)
    long term,       // Term when entry was received by leader
    Command command  // The command to apply to the state machine
) {
    
    private static final ObjectMapper objectMapper = new ObjectMapper();
    
    public LogEntry {
        if (index < 1) {
            throw new IllegalArgumentException("Log index must be >= 1");
        }
        if (term < 0) {
            throw new IllegalArgumentException("Term must be >= 0");
        }
    }
    
    /**
     * Create a log entry for a command.
     */
    public static LogEntry of(long index, long term, Command command) {
        return new LogEntry(index, term, command);
    }
    
    /**
     * Convert to network-transmittable data.
     */
    public LogEntryData toData() {
        try {
            byte[] commandBytes = objectMapper.writeValueAsBytes(command);
            return LogEntryData.of(index, term, commandBytes);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize command", e);
        }
    }
    
    /**
     * Create from network-transmitted data.
     */
    public static LogEntry fromData(LogEntryData data) {
        try {
            Command command = objectMapper.readValue(data.command(), Command.class);
            return new LogEntry(data.index(), data.term(), command);
        } catch (Exception e) {
            throw new RuntimeException("Failed to deserialize command", e);
        }
    }
}

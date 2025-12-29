package com.kv.common.rpc;

/**
 * Serializable log entry data for network transmission.
 * Contains the raw bytes of the command rather than the command object.
 */
public record LogEntryData(
    long index,      // Position in the log (1-indexed)
    long term,       // Term when entry was received by leader
    byte[] command   // Serialized command bytes
) {
    
    public LogEntryData {
        if (index < 1) {
            throw new IllegalArgumentException("Log index must be >= 1");
        }
        if (term < 0) {
            throw new IllegalArgumentException("Term must be >= 0");
        }
    }
    
    public static LogEntryData of(long index, long term, byte[] command) {
        return new LogEntryData(index, term, command);
    }
}


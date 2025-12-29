package com.kv.common.rpc;

/**
 * AppendEntries RPC response.
 */
public record AppendEntriesResponse(
    long term,        // Current term, for leader to update itself
    boolean success,  // True if follower contained entry matching prevLogIndex and prevLogTerm
    long matchIndex   // Optimization: highest index known to be replicated (on success)
) {
    
    public static AppendEntriesResponse success(long term, long matchIndex) {
        return new AppendEntriesResponse(term, true, matchIndex);
    }
    
    public static AppendEntriesResponse failure(long term) {
        return new AppendEntriesResponse(term, false, 0);
    }
}


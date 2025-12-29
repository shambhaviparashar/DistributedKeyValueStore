package com.kv.common.rpc;

/**
 * RequestVote RPC response.
 */
public record RequestVoteResponse(
    long term,         // Current term, for candidate to update itself
    boolean voteGranted // True if candidate received vote
) {
    
    public static RequestVoteResponse grant(long term) {
        return new RequestVoteResponse(term, true);
    }
    
    public static RequestVoteResponse reject(long term) {
        return new RequestVoteResponse(term, false);
    }
}


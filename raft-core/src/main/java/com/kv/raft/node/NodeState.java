package com.kv.raft.node;

import com.kv.common.rpc.AppendEntriesRequest;
import com.kv.common.rpc.AppendEntriesResponse;
import com.kv.common.rpc.RequestVoteRequest;
import com.kv.common.rpc.RequestVoteResponse;

/**
 * State Pattern: Sealed interface for RAFT node states.
 * 
 * Each state (Follower, Candidate, Leader) implements different behavior
 * for handling RPCs and timers. This eliminates complex if-else chains
 * and makes state transitions explicit.
 * 
 * <p>Thread-safety: Implementations must be thread-safe as they may be
 * accessed from multiple threads (RPC handlers, timers).
 */
public sealed interface NodeState 
    permits FollowerState, CandidateState, LeaderState {
    
    /**
     * @return The name of this state for logging/debugging
     */
    String name();
    
    /**
     * Called when entering this state.
     * Implementations should start relevant timers and initialize state.
     */
    void onEnter();
    
    /**
     * Called when leaving this state.
     * Implementations should stop timers and cleanup resources.
     */
    void onExit();
    
    /**
     * Handle a RequestVote RPC.
     * 
     * @param request The vote request from a candidate
     * @return The vote response
     */
    RequestVoteResponse handleRequestVote(RequestVoteRequest request);
    
    /**
     * Handle an AppendEntries RPC (also used for heartbeats).
     * 
     * @param request The append entries request from the leader
     * @return The response indicating success/failure
     */
    AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request);
    
    /**
     * Called when election timer expires.
     * Only relevant for Follower and Candidate states.
     */
    void onElectionTimeout();
    
    /**
     * Called when heartbeat timer expires.
     * Only relevant for Leader state.
     */
    void onHeartbeatTimeout();
    
    /**
     * Check if this state allows accepting client commands.
     * 
     * @return true if client commands can be accepted
     */
    default boolean canAcceptClientCommands() {
        return false;
    }
    
    /**
     * @return true if this node is currently the leader
     */
    default boolean isLeader() {
        return false;
    }
}

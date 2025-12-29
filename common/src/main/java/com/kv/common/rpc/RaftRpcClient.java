package com.kv.common.rpc;

import com.kv.common.config.NodeConfig;

import java.util.concurrent.CompletableFuture;

/**
 * Interface for sending RAFT RPCs to other nodes.
 */
public interface RaftRpcClient {
    
    /**
     * Send a RequestVote RPC to a peer.
     */
    CompletableFuture<RequestVoteResponse> requestVote(NodeConfig peer, RequestVoteRequest request);
    
    /**
     * Send an AppendEntries RPC to a peer.
     */
    CompletableFuture<AppendEntriesResponse> appendEntries(NodeConfig peer, AppendEntriesRequest request);
    
    /**
     * Shutdown the client and release resources.
     */
    void shutdown();
}


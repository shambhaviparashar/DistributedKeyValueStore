package com.kv.raft.node;

import com.kv.common.config.NodeConfig;
import com.kv.common.config.RaftConfig;
import com.kv.common.event.EventBus;
import com.kv.common.rpc.RaftRpcClient;
import com.kv.raft.log.RaftLog;
import com.kv.raft.timer.ElectionTimer;
import com.kv.raft.timer.HeartbeatTimer;

import java.util.List;

/**
 * Shared context between RAFT node states.
 * Contains the persistent state, volatile state, and services needed by all states.
 * 
 * <p>Thread-safety: Access to mutable state must be synchronized through RaftNode.
 */
public interface RaftContext {
    
    // Configuration
    NodeConfig nodeConfig();
    RaftConfig raftConfig();
    List<NodeConfig> peers();
    
    // Persistent state (survives restarts)
    long currentTerm();
    void setCurrentTerm(long term);
    String votedFor();
    void setVotedFor(String candidateId);
    RaftLog log();
    
    // Volatile state (all servers)
    long commitIndex();
    void setCommitIndex(long index);
    long lastApplied();
    void setLastApplied(long index);
    
    // Current leader info
    String leaderId();
    void setLeaderId(String leaderId);
    
    // Timers
    ElectionTimer electionTimer();
    HeartbeatTimer heartbeatTimer();
    
    // Event bus
    EventBus eventBus();
    
    // State transitions
    void transitionTo(NodeState newState);
    NodeState currentState();
    
    // RPC sending
    RaftRpcClient rpcClient();
    
    // Persistence
    void persistState();
}

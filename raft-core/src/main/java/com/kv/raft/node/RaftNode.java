package com.kv.raft.node;

import com.kv.common.config.NodeConfig;
import com.kv.common.config.RaftConfig;
import com.kv.common.event.EventBus;
import com.kv.common.exception.NotLeaderException;
import com.kv.common.rpc.*;
import com.kv.raft.command.Command;
import com.kv.raft.log.RaftLog;
import com.kv.raft.statemachine.StateMachine;
import com.kv.raft.timer.ElectionTimer;
import com.kv.raft.timer.HeartbeatTimer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Main RAFT node implementation.
 * 
 * Manages state transitions, handles RPCs, and coordinates with the state machine.
 * 
 * <p>Thread-safety: This class is thread-safe. All state mutations are protected
 * by the state lock.
 */
public class RaftNode implements RaftContext {
    
    private static final Logger log = LoggerFactory.getLogger(RaftNode.class);
    
    private final NodeConfig nodeConfig;
    private final RaftConfig raftConfig;
    private final List<NodeConfig> peers;
    private final RaftLog raftLog;
    private final StateMachine stateMachine;
    private final EventBus eventBus;
    private final RaftRpcClient rpcClient;
    
    // Persistent state
    private volatile long currentTerm = 0;
    private volatile String votedFor = null;
    
    // Volatile state
    private volatile long commitIndex = 0;
    private volatile long lastApplied = 0;
    private volatile String leaderId = null;
    
    // Current state
    private final AtomicReference<NodeState> state = new AtomicReference<>();
    private final ReentrantLock stateLock = new ReentrantLock();
    
    // Timers
    private final ElectionTimer electionTimer;
    private final HeartbeatTimer heartbeatTimer;
    
    private volatile boolean running = false;
    
    public RaftNode(NodeConfig nodeConfig, RaftConfig raftConfig, 
                    List<NodeConfig> peers, StateMachine stateMachine,
                    RaftRpcClient rpcClient, EventBus eventBus) {
        this.nodeConfig = nodeConfig;
        this.raftConfig = raftConfig;
        this.peers = List.copyOf(peers);
        this.raftLog = new RaftLog(nodeConfig.nodeId());
        this.stateMachine = stateMachine;
        this.rpcClient = rpcClient;
        this.eventBus = eventBus;
        
        // Create timers
        this.electionTimer = new ElectionTimer(
            nodeConfig.nodeId(),
            raftConfig.electionTimeoutMin(),
            raftConfig.electionTimeoutMax(),
            this::handleElectionTimeout
        );
        
        this.heartbeatTimer = new HeartbeatTimer(
            nodeConfig.nodeId(),
            raftConfig.heartbeatInterval(),
            this::handleHeartbeatTimeout
        );
    }
    
    /**
     * Start the RAFT node as a follower.
     */
    public void start() {
        stateLock.lock();
        try {
            if (running) {
                return;
            }
            running = true;
            
            log.info("[{}] Starting RAFT node on {}:{}", 
                    nodeConfig.nodeId(), nodeConfig.host(), nodeConfig.raftPort());
            
            // Start as follower
            transitionTo(new FollowerState(this));
            
            // Start apply thread
            startApplyThread();
            
        } finally {
            stateLock.unlock();
        }
    }
    
    /**
     * Stop the RAFT node.
     */
    public void stop() {
        stateLock.lock();
        try {
            if (!running) {
                return;
            }
            running = false;
            
            log.info("[{}] Stopping RAFT node", nodeConfig.nodeId());
            
            NodeState currentState = state.get();
            if (currentState != null) {
                currentState.onExit();
            }
            
            electionTimer.shutdown();
            heartbeatTimer.shutdown();
            
        } finally {
            stateLock.unlock();
        }
    }
    
    private void startApplyThread() {
        Thread applyThread = new Thread(() -> {
            while (running) {
                try {
                    applyCommittedEntries();
                    Thread.sleep(10); // Small delay to avoid busy-waiting
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    log.error("[{}] Error applying entries", nodeConfig.nodeId(), e);
                }
            }
        }, "apply-thread-" + nodeConfig.nodeId());
        applyThread.setDaemon(true);
        applyThread.start();
    }
    
    private void applyCommittedEntries() {
        while (lastApplied < commitIndex) {
            long indexToApply = lastApplied + 1;
            raftLog.getEntry(indexToApply).ifPresent(entry -> {
                log.debug("[{}] Applying entry {} to state machine", 
                        nodeConfig.nodeId(), indexToApply);
                stateMachine.apply(entry.command());
                lastApplied = indexToApply;
            });
        }
    }
    
    private void handleElectionTimeout() {
        stateLock.lock();
        try {
            NodeState currentState = state.get();
            if (currentState != null && running) {
                currentState.onElectionTimeout();
            }
        } finally {
            stateLock.unlock();
        }
    }
    
    private void handleHeartbeatTimeout() {
        stateLock.lock();
        try {
            NodeState currentState = state.get();
            if (currentState != null && running) {
                currentState.onHeartbeatTimeout();
            }
        } finally {
            stateLock.unlock();
        }
    }
    
    // RPC Handlers
    
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        stateLock.lock();
        try {
            NodeState currentState = state.get();
            if (currentState == null || !running) {
                return RequestVoteResponse.reject(currentTerm);
            }
            return currentState.handleRequestVote(request);
        } finally {
            stateLock.unlock();
        }
    }
    
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        stateLock.lock();
        try {
            NodeState currentState = state.get();
            if (currentState == null || !running) {
                return AppendEntriesResponse.failure(currentTerm);
            }
            return currentState.handleAppendEntries(request);
        } finally {
            stateLock.unlock();
        }
    }
    
    /**
     * Submit a command to be replicated.
     * Only succeeds if this node is the leader.
     */
    public CompletableFuture<Long> submitCommand(Command command) {
        stateLock.lock();
        try {
            NodeState currentState = state.get();
            if (currentState == null || !currentState.isLeader()) {
                return CompletableFuture.failedFuture(
                    new NotLeaderException("Not the leader", leaderId, 
                        leaderId != null ? getLeaderAddress() : null));
            }
            
            return ((LeaderState) currentState).appendCommand(command);
        } finally {
            stateLock.unlock();
        }
    }
    
    private String getLeaderAddress() {
        if (leaderId == null) {
            return null;
        }
        return peers.stream()
                .filter(p -> p.nodeId().equals(leaderId))
                .findFirst()
                .map(NodeConfig::clientAddress)
                .orElse(null);
    }
    
    // RaftContext implementation
    
    @Override
    public NodeConfig nodeConfig() {
        return nodeConfig;
    }
    
    @Override
    public RaftConfig raftConfig() {
        return raftConfig;
    }
    
    @Override
    public List<NodeConfig> peers() {
        return peers;
    }
    
    @Override
    public long currentTerm() {
        return currentTerm;
    }
    
    @Override
    public void setCurrentTerm(long term) {
        this.currentTerm = term;
    }
    
    @Override
    public String votedFor() {
        return votedFor;
    }
    
    @Override
    public void setVotedFor(String candidateId) {
        this.votedFor = candidateId;
    }
    
    @Override
    public RaftLog log() {
        return raftLog;
    }
    
    @Override
    public long commitIndex() {
        return commitIndex;
    }
    
    @Override
    public void setCommitIndex(long index) {
        this.commitIndex = index;
    }
    
    @Override
    public long lastApplied() {
        return lastApplied;
    }
    
    @Override
    public void setLastApplied(long index) {
        this.lastApplied = index;
    }
    
    @Override
    public String leaderId() {
        return leaderId;
    }
    
    @Override
    public void setLeaderId(String leaderId) {
        this.leaderId = leaderId;
    }
    
    @Override
    public ElectionTimer electionTimer() {
        return electionTimer;
    }
    
    @Override
    public HeartbeatTimer heartbeatTimer() {
        return heartbeatTimer;
    }
    
    @Override
    public EventBus eventBus() {
        return eventBus;
    }
    
    @Override
    public void transitionTo(NodeState newState) {
        NodeState oldState = state.get();
        
        if (oldState != null) {
            oldState.onExit();
        }
        
        state.set(newState);
        newState.onEnter();
        
        log.info("[{}] State: {} → {}", 
                nodeConfig.nodeId(),
                oldState != null ? oldState.name() : "NONE",
                newState.name());
    }
    
    @Override
    public NodeState currentState() {
        return state.get();
    }
    
    @Override
    public RaftRpcClient rpcClient() {
        return rpcClient;
    }
    
    @Override
    public void persistState() {
        // TODO: Implement persistence
        // For now, state is only in memory
        log.trace("[{}] Persisting state: term={}, votedFor={}", 
                nodeConfig.nodeId(), currentTerm, votedFor);
    }
    
    // Status methods
    
    public boolean isLeader() {
        NodeState currentState = state.get();
        return currentState != null && currentState.isLeader();
    }
    
    public boolean isRunning() {
        return running;
    }
    
    public String getStateName() {
        NodeState currentState = state.get();
        return currentState != null ? currentState.name() : "STOPPED";
    }
    
    public StateMachine stateMachine() {
        return stateMachine;
    }
}

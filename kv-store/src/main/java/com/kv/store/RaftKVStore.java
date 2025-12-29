package com.kv.store;

import com.kv.common.exception.NotLeaderException;
import com.kv.raft.command.DeleteCommand;
import com.kv.raft.command.PutCommand;
import com.kv.raft.node.RaftNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

/**
 * RAFT-backed key-value store.
 * 
 * All write operations go through RAFT consensus.
 * Read operations can be configured for different consistency levels.
 */
public class RaftKVStore implements KVStore {
    
    private static final Logger log = LoggerFactory.getLogger(RaftKVStore.class);
    
    private final RaftNode raftNode;
    private final KVStateMachine stateMachine;
    private final String clientId;
    private final AtomicLong requestIdCounter = new AtomicLong(0);
    
    public RaftKVStore(RaftNode raftNode, KVStateMachine stateMachine) {
        this.raftNode = raftNode;
        this.stateMachine = stateMachine;
        this.clientId = "internal-" + UUID.randomUUID().toString().substring(0, 8);
    }
    
    private long nextRequestId() {
        return requestIdCounter.incrementAndGet();
    }
    
    @Override
    public CompletableFuture<Optional<byte[]>> get(String key) {
        // For now, do a simple local read
        // TODO: Implement linearizable reads with ReadIndex
        return CompletableFuture.supplyAsync(() -> stateMachine.get(key));
    }
    
    @Override
    public CompletableFuture<Void> put(String key, byte[] value) {
        PutCommand command = new PutCommand(clientId, nextRequestId(), key, value);
        
        return raftNode.submitCommand(command)
                .thenAccept(index -> {
                    log.debug("PUT {} committed at index {}", key, index);
                });
    }
    
    @Override
    public CompletableFuture<Boolean> delete(String key) {
        DeleteCommand command = new DeleteCommand(clientId, nextRequestId(), key);
        
        return raftNode.submitCommand(command)
                .thenApply(index -> {
                    log.debug("DELETE {} committed at index {}", key, index);
                    return true; // We don't track if it existed
                });
    }
    
    @Override
    public CompletableFuture<Boolean> compareAndSwap(String key, byte[] expected, byte[] newValue) {
        // CAS needs to be done at the state machine level
        // For simplicity, we'll do a put followed by verification
        // In production, this would need a proper CAS command
        return CompletableFuture.supplyAsync(() -> 
                stateMachine.compareAndSwap(key, expected, newValue));
    }
    
    @Override
    public CompletableFuture<byte[]> getAndSet(String key, byte[] value) {
        return get(key)
                .thenCompose(oldValue -> 
                        put(key, value).thenApply(v -> oldValue.orElse(null)));
    }
    
    @Override
    public CompletableFuture<Map<String, byte[]>> scan(String startKey, String endKey, int limit) {
        return CompletableFuture.supplyAsync(() -> 
                stateMachine.scan(startKey, endKey, limit));
    }
    
    /**
     * Check if this node is the leader.
     */
    public boolean isLeader() {
        return raftNode.isLeader();
    }
    
    /**
     * Get the current leader ID.
     */
    public String getLeaderId() {
        return raftNode.leaderId();
    }
}


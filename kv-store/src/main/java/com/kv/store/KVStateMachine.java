package com.kv.store;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kv.raft.command.*;
import com.kv.raft.statemachine.StateMachine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Key-value state machine implementation.
 * 
 * Applies commands from the RAFT log to the storage engine.
 * Handles deduplication of client requests.
 * 
 * <p>Thread-safety: This class is thread-safe.
 */
public class KVStateMachine implements StateMachine {
    
    private static final Logger log = LoggerFactory.getLogger(KVStateMachine.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    
    private final StorageEngine storage;
    private final String nodeId;
    
    // Deduplication: track last requestId for each client
    private final Map<String, Long> clientLastRequest = new ConcurrentHashMap<>();
    
    public KVStateMachine(String nodeId, StorageEngine storage) {
        this.nodeId = nodeId;
        this.storage = storage;
    }
    
    @Override
    public Optional<byte[]> apply(Command command) {
        // Check for duplicate
        if (isDuplicate(command)) {
            log.debug("[{}] Skipping duplicate command from client {} request {}", 
                    nodeId, command.clientId(), command.requestId());
            return Optional.empty();
        }
        
        // Update deduplication tracking
        clientLastRequest.put(command.clientId(), command.requestId());
        
        // Apply command based on type
        if (command instanceof PutCommand put) {
            storage.put(put.key(), put.value());
            log.debug("[{}] Applied PUT {} (size={})", nodeId, put.key(), put.value().length);
            return Optional.empty();
        } else if (command instanceof DeleteCommand delete) {
            boolean existed = storage.delete(delete.key());
            log.debug("[{}] Applied DELETE {} (existed={})", nodeId, delete.key(), existed);
            return Optional.empty();
        } else if (command instanceof NoOpCommand) {
            log.trace("[{}] Applied NOOP", nodeId);
            return Optional.empty();
        } else if (command instanceof ConfigChangeCommand config) {
            log.info("[{}] Applied CONFIG_CHANGE: {} node {}", 
                    nodeId, config.changeType(), config.nodeId());
            return Optional.empty();
        }
        
        return Optional.empty();
    }
    
    private boolean isDuplicate(Command command) {
        Long lastRequest = clientLastRequest.get(command.clientId());
        return lastRequest != null && lastRequest >= command.requestId();
    }
    
    @Override
    public Optional<byte[]> get(String key) {
        return storage.get(key);
    }
    
    /**
     * Perform a compare-and-swap operation.
     */
    public boolean compareAndSwap(String key, byte[] expected, byte[] newValue) {
        return storage.compareAndSwap(key, expected, newValue);
    }
    
    /**
     * Scan a range of keys.
     */
    public Map<String, byte[]> scan(String startKey, String endKey, int limit) {
        return storage.scan(startKey, endKey, limit);
    }
    
    @Override
    public byte[] takeSnapshot() {
        try {
            Map<String, byte[]> allData = storage.getAll();
            SnapshotData snapshot = new SnapshotData(allData, clientLastRequest);
            return objectMapper.writeValueAsBytes(snapshot);
        } catch (Exception e) {
            throw new RuntimeException("Failed to take snapshot", e);
        }
    }
    
    @Override
    public void restoreFromSnapshot(byte[] snapshotData) {
        try {
            SnapshotData snapshot = objectMapper.readValue(snapshotData, SnapshotData.class);
            storage.restore(snapshot.data());
            clientLastRequest.clear();
            clientLastRequest.putAll(snapshot.clientState());
            log.info("[{}] Restored from snapshot with {} keys", nodeId, storage.size());
        } catch (Exception e) {
            throw new RuntimeException("Failed to restore from snapshot", e);
        }
    }
    
    public StorageEngine storage() {
        return storage;
    }
    
    public Set<String> keys() {
        return storage.getAll().keySet();
    }
    
    /**
     * Snapshot data container.
     */
    private record SnapshotData(
        Map<String, byte[]> data,
        Map<String, Long> clientState
    ) {}
}

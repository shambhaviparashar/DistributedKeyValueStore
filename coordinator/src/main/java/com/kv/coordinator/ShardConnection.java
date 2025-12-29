package com.kv.coordinator;

import com.kv.common.config.NodeConfig;
import com.kv.common.config.RaftConfig;
import com.kv.network.proto.*;
import com.kv.sharding.partition.ShardInfo;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;

/**
 * Connection to a shard (RAFT group).
 * 
 * Maintains connections to all nodes in the shard.
 * Routes requests to the leader, handles redirects.
 */
public class ShardConnection {
    
    private static final Logger log = LoggerFactory.getLogger(ShardConnection.class);
    private static final int MAX_RETRIES = 3;
    
    private final ShardInfo shardInfo;
    private final RaftConfig raftConfig;
    private final Map<String, ManagedChannel> channels = new ConcurrentHashMap<>();
    private final Map<String, KVServiceGrpc.KVServiceBlockingStub> stubs = new ConcurrentHashMap<>();
    private volatile String currentLeader;
    
    public ShardConnection(ShardInfo shardInfo, RaftConfig raftConfig) {
        this.shardInfo = shardInfo;
        this.raftConfig = raftConfig;
        this.currentLeader = shardInfo.leaderId();
        initializeConnections();
    }
    
    private void initializeConnections() {
        for (NodeConfig node : shardInfo.nodes()) {
            getStub(node);
        }
    }
    
    private KVServiceGrpc.KVServiceBlockingStub getStub(NodeConfig node) {
        return stubs.computeIfAbsent(node.nodeId(), id -> {
            ManagedChannel channel = channels.computeIfAbsent(id, nodeId ->
                    ManagedChannelBuilder.forAddress(node.host(), node.clientPort())
                            .usePlaintext()
                            .build());
            return KVServiceGrpc.newBlockingStub(channel);
        });
    }
    
    private KVServiceGrpc.KVServiceBlockingStub getLeaderStub() {
        if (currentLeader != null) {
            KVServiceGrpc.KVServiceBlockingStub stub = stubs.get(currentLeader);
            if (stub != null) {
                return stub;
            }
        }
        
        // Try any node
        for (NodeConfig node : shardInfo.nodes()) {
            return getStub(node);
        }
        
        throw new IllegalStateException("No nodes available in shard " + shardInfo.shardId());
    }
    
    public CompletableFuture<Optional<byte[]>> get(String key) {
        return CompletableFuture.supplyAsync(() -> {
            GetRequest request = GetRequest.newBuilder()
                    .setKey(key)
                    .setClientId(UUID.randomUUID().toString())
                    .setRequestId(System.nanoTime())
                    .build();
            
            for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
                try {
                    GetResponse response = getLeaderStub().get(request);
                    
                    if (!response.getError().isEmpty()) {
                        handleError(response.getError(), response.getLeaderHint());
                        continue;
                    }
                    
                    if (response.getFound()) {
                        return Optional.of(response.getValue().toByteArray());
                    }
                    return Optional.empty();
                    
                } catch (StatusRuntimeException e) {
                    log.warn("Get failed on attempt {}: {}", attempt + 1, e.getMessage());
                    rotateLeader();
                }
            }
            
            throw new RuntimeException("Get failed after " + MAX_RETRIES + " attempts");
        });
    }
    
    public CompletableFuture<Void> put(String key, byte[] value) {
        return CompletableFuture.supplyAsync(() -> {
            PutRequest request = PutRequest.newBuilder()
                    .setKey(key)
                    .setValue(com.google.protobuf.ByteString.copyFrom(value))
                    .setClientId(UUID.randomUUID().toString())
                    .setRequestId(System.nanoTime())
                    .build();
            
            for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
                try {
                    PutResponse response = getLeaderStub().put(request);
                    
                    if (!response.getError().isEmpty()) {
                        handleError(response.getError(), response.getLeaderHint());
                        continue;
                    }
                    
                    if (response.getSuccess()) {
                        return null;
                    }
                    
                } catch (StatusRuntimeException e) {
                    log.warn("Put failed on attempt {}: {}", attempt + 1, e.getMessage());
                    rotateLeader();
                }
            }
            
            throw new RuntimeException("Put failed after " + MAX_RETRIES + " attempts");
        });
    }
    
    public CompletableFuture<Boolean> delete(String key) {
        return CompletableFuture.supplyAsync(() -> {
            DeleteRequest request = DeleteRequest.newBuilder()
                    .setKey(key)
                    .setClientId(UUID.randomUUID().toString())
                    .setRequestId(System.nanoTime())
                    .build();
            
            for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
                try {
                    DeleteResponse response = getLeaderStub().delete(request);
                    
                    if (!response.getError().isEmpty()) {
                        handleError(response.getError(), response.getLeaderHint());
                        continue;
                    }
                    
                    return response.getExisted();
                    
                } catch (StatusRuntimeException e) {
                    log.warn("Delete failed on attempt {}: {}", attempt + 1, e.getMessage());
                    rotateLeader();
                }
            }
            
            throw new RuntimeException("Delete failed after " + MAX_RETRIES + " attempts");
        });
    }
    
    public CompletableFuture<Boolean> compareAndSwap(String key, byte[] expected, byte[] newValue) {
        return CompletableFuture.supplyAsync(() -> {
            CompareAndSwapRequest.Builder builder = CompareAndSwapRequest.newBuilder()
                    .setKey(key)
                    .setNewValue(com.google.protobuf.ByteString.copyFrom(newValue))
                    .setClientId(UUID.randomUUID().toString())
                    .setRequestId(System.nanoTime());
            
            if (expected != null) {
                builder.setExpected(com.google.protobuf.ByteString.copyFrom(expected));
            }
            
            for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
                try {
                    CompareAndSwapResponse response = getLeaderStub().compareAndSwap(builder.build());
                    
                    if (!response.getError().isEmpty()) {
                        handleError(response.getError(), response.getLeaderHint());
                        continue;
                    }
                    
                    return response.getSwapped();
                    
                } catch (StatusRuntimeException e) {
                    log.warn("CAS failed on attempt {}: {}", attempt + 1, e.getMessage());
                    rotateLeader();
                }
            }
            
            throw new RuntimeException("CAS failed after " + MAX_RETRIES + " attempts");
        });
    }
    
    private void handleError(String error, String leaderHint) {
        log.debug("Request error: {}, leader hint: {}", error, leaderHint);
        if (leaderHint != null && !leaderHint.isEmpty()) {
            currentLeader = leaderHint;
        } else {
            rotateLeader();
        }
    }
    
    private void rotateLeader() {
        List<NodeConfig> nodes = shardInfo.nodes();
        if (nodes.isEmpty()) {
            return;
        }
        
        int currentIndex = -1;
        for (int i = 0; i < nodes.size(); i++) {
            if (nodes.get(i).nodeId().equals(currentLeader)) {
                currentIndex = i;
                break;
            }
        }
        
        int nextIndex = (currentIndex + 1) % nodes.size();
        currentLeader = nodes.get(nextIndex).nodeId();
        log.debug("Rotated leader to {}", currentLeader);
    }
    
    public void close() {
        for (ManagedChannel channel : channels.values()) {
            channel.shutdown();
        }
        channels.clear();
        stubs.clear();
    }
}


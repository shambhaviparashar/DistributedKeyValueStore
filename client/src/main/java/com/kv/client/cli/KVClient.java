package com.kv.client.cli;

import com.kv.network.proto.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Simple client for connecting to the KV store.
 */
public class KVClient {
    
    private final ManagedChannel channel;
    private final KVServiceGrpc.KVServiceBlockingStub kvStub;
    private final ClusterServiceGrpc.ClusterServiceBlockingStub clusterStub;
    private final String clientId;
    private long requestIdCounter = 0;
    
    public KVClient(String host, int port) {
        this.channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        this.kvStub = KVServiceGrpc.newBlockingStub(channel);
        this.clusterStub = ClusterServiceGrpc.newBlockingStub(channel);
        this.clientId = UUID.randomUUID().toString();
    }
    
    private long nextRequestId() {
        return ++requestIdCounter;
    }
    
    public Optional<byte[]> get(String key) {
        GetRequest request = GetRequest.newBuilder()
                .setKey(key)
                .setClientId(clientId)
                .setRequestId(nextRequestId())
                .build();
        
        GetResponse response = kvStub.get(request);
        
        if (!response.getError().isEmpty()) {
            throw new RuntimeException(response.getError());
        }
        
        if (response.getFound()) {
            return Optional.of(response.getValue().toByteArray());
        }
        return Optional.empty();
    }
    
    public void put(String key, byte[] value) {
        PutRequest request = PutRequest.newBuilder()
                .setKey(key)
                .setValue(com.google.protobuf.ByteString.copyFrom(value))
                .setClientId(clientId)
                .setRequestId(nextRequestId())
                .build();
        
        PutResponse response = kvStub.put(request);
        
        if (!response.getError().isEmpty()) {
            throw new RuntimeException(response.getError());
        }
    }
    
    public boolean delete(String key) {
        DeleteRequest request = DeleteRequest.newBuilder()
                .setKey(key)
                .setClientId(clientId)
                .setRequestId(nextRequestId())
                .build();
        
        DeleteResponse response = kvStub.delete(request);
        
        if (!response.getError().isEmpty()) {
            throw new RuntimeException(response.getError());
        }
        
        return response.getExisted();
    }
    
    public boolean compareAndSwap(String key, byte[] expected, byte[] newValue) {
        CompareAndSwapRequest.Builder builder = CompareAndSwapRequest.newBuilder()
                .setKey(key)
                .setNewValue(com.google.protobuf.ByteString.copyFrom(newValue))
                .setClientId(clientId)
                .setRequestId(nextRequestId());
        
        if (expected != null) {
            builder.setExpected(com.google.protobuf.ByteString.copyFrom(expected));
        }
        
        CompareAndSwapResponse response = kvStub.compareAndSwap(builder.build());
        
        if (!response.getError().isEmpty()) {
            throw new RuntimeException(response.getError());
        }
        
        return response.getSwapped();
    }
    
    public Map<String, byte[]> scan(String startKey, String endKey, int limit) {
        ScanRequest request = ScanRequest.newBuilder()
                .setStartKey(startKey)
                .setEndKey(endKey)
                .setLimit(limit)
                .setClientId(clientId)
                .setRequestId(nextRequestId())
                .build();
        
        ScanResponse response = kvStub.scan(request);
        
        if (!response.getError().isEmpty()) {
            throw new RuntimeException(response.getError());
        }
        
        Map<String, byte[]> result = new LinkedHashMap<>();
        for (KeyValue kv : response.getPairsList()) {
            result.put(kv.getKey(), kv.getValue().toByteArray());
        }
        return result;
    }
    
    public String getClusterStatus() {
        ClusterStateResponse response = clusterStub.getClusterState(
                GetClusterStateRequest.newBuilder().build());
        
        StringBuilder sb = new StringBuilder();
        sb.append("╔════════════════════════════════════════════════════╗\n");
        sb.append("║              Cluster Status                        ║\n");
        sb.append("╠════════════════════════════════════════════════════╣\n");
        sb.append(String.format("║ Cluster: %-42s ║\n", response.getClusterName()));
        sb.append("╠═══════╪═════════╪══════════════╪══════╪═══════════╣\n");
        sb.append("║ Shard │ Leader  │ Followers    │ Term │ Status    ║\n");
        sb.append("╠═══════╪═════════╪══════════════╪══════╪═══════════╣\n");
        
        for (ShardInfo shard : response.getShardsList()) {
            String followers = shard.getNodesList().stream()
                    .filter(n -> !n.getNodeId().equals(shard.getLeaderId()))
                    .map(NodeInfo::getNodeId)
                    .reduce((a, b) -> a + "," + b)
                    .orElse("-");
            
            sb.append(String.format("║ %-5s │ %-7s │ %-12s │ %-4d │ %-9s ║\n",
                    shard.getShardId(),
                    shard.getLeaderId().isEmpty() ? "-" : shard.getLeaderId(),
                    followers.length() > 12 ? followers.substring(0, 12) : followers,
                    shard.getTerm(),
                    shard.getNodesList().isEmpty() ? "OFFLINE" : "ONLINE"
            ));
        }
        
        sb.append("╚════════════════════════════════════════════════════╝");
        return sb.toString();
    }
    
    public String getShardInfo(String shardId) {
        ShardInfoResponse response = clusterStub.getShardInfo(
                GetShardInfoRequest.newBuilder().setShardId(shardId).build());
        
        if (!response.getError().isEmpty()) {
            throw new RuntimeException(response.getError());
        }
        
        ShardInfo shard = response.getShard();
        StringBuilder sb = new StringBuilder();
        sb.append("Shard: ").append(shard.getShardId()).append("\n");
        sb.append("Leader: ").append(shard.getLeaderId()).append("\n");
        sb.append("Term: ").append(shard.getTerm()).append("\n");
        sb.append("Commit Index: ").append(shard.getCommitIndex()).append("\n");
        sb.append("Nodes:\n");
        
        for (NodeInfo node : shard.getNodesList()) {
            sb.append("  - ").append(node.getNodeId())
                    .append(" (").append(node.getHost()).append(":")
                    .append(node.getRaftPort()).append("/")
                    .append(node.getClientPort()).append(") ")
                    .append(node.getStatus()).append("\n");
        }
        
        return sb.toString();
    }
    
    public String getMetrics() {
        return """
                Metrics:
                  Requests: TODO
                  Latency (p50): TODO
                  Latency (p99): TODO
                  Throughput: TODO
                """;
    }
    
    public void close() {
        try {
            channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            channel.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}


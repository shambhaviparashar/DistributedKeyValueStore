package com.kv.network.grpc;

import com.google.protobuf.ByteString;
import com.kv.common.config.NodeConfig;
import com.kv.common.rpc.*;
import com.kv.network.proto.RaftServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.*;

/**
 * gRPC client for RAFT RPCs.
 */
public class RaftGrpcClient implements RaftRpcClient {
    
    private static final Logger log = LoggerFactory.getLogger(RaftGrpcClient.class);
    
    private final Map<String, ManagedChannel> channels = new ConcurrentHashMap<>();
    private final Map<String, RaftServiceGrpc.RaftServiceFutureStub> stubs = new ConcurrentHashMap<>();
    private final ExecutorService executor;
    private final long timeoutMs;
    
    public RaftGrpcClient(long timeoutMs) {
        this.timeoutMs = timeoutMs;
        this.executor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "raft-rpc-client");
            t.setDaemon(true);
            return t;
        });
    }
    
    private RaftServiceGrpc.RaftServiceFutureStub getStub(NodeConfig peer) {
        return stubs.computeIfAbsent(peer.nodeId(), id -> {
            ManagedChannel channel = channels.computeIfAbsent(id, nodeId -> 
                    ManagedChannelBuilder.forAddress(peer.host(), peer.raftPort())
                            .usePlaintext()
                            .build());
            return RaftServiceGrpc.newFutureStub(channel);
        });
    }
    
    @Override
    public CompletableFuture<RequestVoteResponse> requestVote(
            NodeConfig peer, RequestVoteRequest request) {
        
        CompletableFuture<RequestVoteResponse> future = new CompletableFuture<>();
        
        executor.submit(() -> {
            try {
                RaftServiceGrpc.RaftServiceFutureStub stub = getStub(peer);
                
                com.kv.network.proto.RequestVoteRequest protoRequest = 
                        com.kv.network.proto.RequestVoteRequest.newBuilder()
                                .setTerm(request.term())
                                .setCandidateId(request.candidateId())
                                .setLastLogIndex(request.lastLogIndex())
                                .setLastLogTerm(request.lastLogTerm())
                                .build();
                
                com.kv.network.proto.RequestVoteResponse protoResponse = 
                        stub.requestVote(protoRequest).get(timeoutMs, TimeUnit.MILLISECONDS);
                
                future.complete(new RequestVoteResponse(
                        protoResponse.getTerm(),
                        protoResponse.getVoteGranted()
                ));
                
            } catch (StatusRuntimeException e) {
                future.completeExceptionally(e);
            } catch (Exception e) {
                future.completeExceptionally(e);
            }
        });
        
        return future;
    }
    
    @Override
    public CompletableFuture<AppendEntriesResponse> appendEntries(
            NodeConfig peer, AppendEntriesRequest request) {
        
        CompletableFuture<AppendEntriesResponse> future = new CompletableFuture<>();
        
        executor.submit(() -> {
            try {
                RaftServiceGrpc.RaftServiceFutureStub stub = getStub(peer);
                
                com.kv.network.proto.AppendEntriesRequest.Builder builder = 
                        com.kv.network.proto.AppendEntriesRequest.newBuilder()
                                .setTerm(request.term())
                                .setLeaderId(request.leaderId())
                                .setPrevLogIndex(request.prevLogIndex())
                                .setPrevLogTerm(request.prevLogTerm())
                                .setLeaderCommit(request.leaderCommit());
                
                // Add entries
                for (LogEntryData entry : request.entries()) {
                    builder.addEntries(com.kv.network.proto.LogEntry.newBuilder()
                            .setIndex(entry.index())
                            .setTerm(entry.term())
                            .setCommand(ByteString.copyFrom(entry.command()))
                            .build());
                }
                
                com.kv.network.proto.AppendEntriesResponse protoResponse = 
                        stub.appendEntries(builder.build()).get(timeoutMs, TimeUnit.MILLISECONDS);
                
                future.complete(new AppendEntriesResponse(
                        protoResponse.getTerm(),
                        protoResponse.getSuccess(),
                        protoResponse.getMatchIndex()
                ));
                
            } catch (StatusRuntimeException e) {
                future.completeExceptionally(e);
            } catch (Exception e) {
                future.completeExceptionally(e);
            }
        });
        
        return future;
    }
    
    @Override
    public void shutdown() {
        executor.shutdown();
        for (ManagedChannel channel : channels.values()) {
            channel.shutdown();
            try {
                channel.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                channel.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        channels.clear();
        stubs.clear();
    }
}

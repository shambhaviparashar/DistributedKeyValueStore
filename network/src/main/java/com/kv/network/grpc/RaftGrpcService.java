package com.kv.network.grpc;

import com.kv.common.rpc.AppendEntriesRequest;
import com.kv.common.rpc.AppendEntriesResponse;
import com.kv.common.rpc.LogEntryData;
import com.kv.common.rpc.RequestVoteRequest;
import com.kv.common.rpc.RequestVoteResponse;
import com.kv.network.proto.InstallSnapshotRequest;
import com.kv.network.proto.InstallSnapshotResponse;
import com.kv.network.proto.RaftServiceGrpc;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * gRPC service implementation for RAFT RPCs.
 */
public class RaftGrpcService extends RaftServiceGrpc.RaftServiceImplBase {
    
    private static final Logger log = LoggerFactory.getLogger(RaftGrpcService.class);
    
    private final Function<RequestVoteRequest, RequestVoteResponse> requestVoteHandler;
    private final Function<AppendEntriesRequest, AppendEntriesResponse> appendEntriesHandler;
    private final java.util.function.Supplier<Long> currentTermSupplier;
    
    public RaftGrpcService(
            Function<RequestVoteRequest, RequestVoteResponse> requestVoteHandler,
            Function<AppendEntriesRequest, AppendEntriesResponse> appendEntriesHandler,
            java.util.function.Supplier<Long> currentTermSupplier) {
        this.requestVoteHandler = requestVoteHandler;
        this.appendEntriesHandler = appendEntriesHandler;
        this.currentTermSupplier = currentTermSupplier;
    }
    
    @Override
    public void requestVote(
            com.kv.network.proto.RequestVoteRequest request,
            StreamObserver<com.kv.network.proto.RequestVoteResponse> responseObserver) {
        
        try {
            // Convert protobuf to domain object
            RequestVoteRequest domainRequest = RequestVoteRequest.builder()
                    .term(request.getTerm())
                    .candidateId(request.getCandidateId())
                    .lastLogIndex(request.getLastLogIndex())
                    .lastLogTerm(request.getLastLogTerm())
                    .build();
            
            // Handle the request
            RequestVoteResponse domainResponse = requestVoteHandler.apply(domainRequest);
            
            // Convert response to protobuf
            com.kv.network.proto.RequestVoteResponse protoResponse = 
                    com.kv.network.proto.RequestVoteResponse.newBuilder()
                            .setTerm(domainResponse.term())
                            .setVoteGranted(domainResponse.voteGranted())
                            .build();
            
            responseObserver.onNext(protoResponse);
            responseObserver.onCompleted();
            
        } catch (Exception e) {
            log.error("Error handling RequestVote", e);
            responseObserver.onError(e);
        }
    }
    
    @Override
    public void appendEntries(
            com.kv.network.proto.AppendEntriesRequest request,
            StreamObserver<com.kv.network.proto.AppendEntriesResponse> responseObserver) {
        
        try {
            // Convert log entries
            List<LogEntryData> entries = new ArrayList<>();
            for (com.kv.network.proto.LogEntry protoEntry : request.getEntriesList()) {
                entries.add(LogEntryData.of(
                        protoEntry.getIndex(),
                        protoEntry.getTerm(),
                        protoEntry.getCommand().toByteArray()
                ));
            }
            
            // Convert protobuf to domain object
            AppendEntriesRequest domainRequest = AppendEntriesRequest.builder()
                    .term(request.getTerm())
                    .leaderId(request.getLeaderId())
                    .prevLogIndex(request.getPrevLogIndex())
                    .prevLogTerm(request.getPrevLogTerm())
                    .entries(entries)
                    .leaderCommit(request.getLeaderCommit())
                    .build();
            
            // Handle the request
            AppendEntriesResponse domainResponse = appendEntriesHandler.apply(domainRequest);
            
            // Convert response to protobuf
            com.kv.network.proto.AppendEntriesResponse protoResponse = 
                    com.kv.network.proto.AppendEntriesResponse.newBuilder()
                            .setTerm(domainResponse.term())
                            .setSuccess(domainResponse.success())
                            .setMatchIndex(domainResponse.matchIndex())
                            .build();
            
            responseObserver.onNext(protoResponse);
            responseObserver.onCompleted();
            
        } catch (Exception e) {
            log.error("Error handling AppendEntries", e);
            responseObserver.onError(e);
        }
    }
    
    @Override
    public StreamObserver<InstallSnapshotRequest> installSnapshot(
            StreamObserver<InstallSnapshotResponse> responseObserver) {
        
        return new StreamObserver<>() {
            @Override
            public void onNext(InstallSnapshotRequest request) {
                // TODO: Implement snapshot installation
            }
            
            @Override
            public void onError(Throwable t) {
                log.error("Error in InstallSnapshot stream", t);
            }
            
            @Override
            public void onCompleted() {
                responseObserver.onNext(InstallSnapshotResponse.newBuilder()
                        .setTerm(currentTermSupplier.get())
                        .build());
                responseObserver.onCompleted();
            }
        };
    }
}

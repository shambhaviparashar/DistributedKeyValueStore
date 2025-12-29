package com.kv.network.grpc;

import com.kv.common.rpc.*;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * gRPC server for RAFT service.
 */
public class RaftServer {
    
    private static final Logger log = LoggerFactory.getLogger(RaftServer.class);
    
    private final int port;
    private final Server server;
    
    public RaftServer(int port, 
            Function<RequestVoteRequest, RequestVoteResponse> requestVoteHandler,
            Function<AppendEntriesRequest, AppendEntriesResponse> appendEntriesHandler,
            java.util.function.Supplier<Long> currentTermSupplier) {
        this.port = port;
        this.server = ServerBuilder.forPort(port)
                .addService(new RaftGrpcService(requestVoteHandler, appendEntriesHandler, currentTermSupplier))
                .build();
    }
    
    public void start() throws IOException {
        server.start();
        log.info("RAFT server started on port {}", port);
        
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down RAFT server");
            try {
                RaftServer.this.stop();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
    }
    
    public void stop() throws InterruptedException {
        if (server != null) {
            server.shutdown().awaitTermination(30, TimeUnit.SECONDS);
        }
    }
    
    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }
    
    public int getPort() {
        return port;
    }
}

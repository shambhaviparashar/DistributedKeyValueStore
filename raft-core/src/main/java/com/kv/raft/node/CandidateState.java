package com.kv.raft.node;

import com.kv.common.config.NodeConfig;
import com.kv.common.event.LeadershipChangeEvent;
import com.kv.common.event.StateTransitionEvent;
import com.kv.common.rpc.*;
import com.kv.raft.log.LogEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Candidate state in RAFT.
 * 
 * Candidates:
 * - Increment currentTerm and vote for self
 * - Send RequestVote RPCs to all other servers
 * - If votes received from majority, become leader
 * - If AppendEntries RPC received from new leader, convert to follower
 * - If election timeout elapses, start new election
 */
public final class CandidateState implements NodeState {
    
    private static final Logger log = LoggerFactory.getLogger(CandidateState.class);
    
    private final RaftContext context;
    private final Set<String> votesReceived = new HashSet<>();
    private volatile boolean electionComplete = false;
    
    public CandidateState(RaftContext context) {
        this.context = context;
    }
    
    @Override
    public String name() {
        return "CANDIDATE";
    }
    
    @Override
    public void onEnter() {
        String nodeId = context.nodeConfig().nodeId();
        
        // Increment term and vote for self
        long newTerm = context.currentTerm() + 1;
        context.setCurrentTerm(newTerm);
        context.setVotedFor(nodeId);
        context.setLeaderId(null);
        context.persistState();
        
        // Vote for self
        votesReceived.add(nodeId);
        
        log.info("[{}] Starting election for term {}", nodeId, newTerm);
        
        // Publish state transition event
        context.eventBus().publish(StateTransitionEvent.of(
            nodeId,
            context.nodeConfig().shardId(),
            "FOLLOWER",
            "CANDIDATE",
            newTerm
        ));
        
        // Start election timer for timeout
        context.electionTimer().start();
        
        // Send RequestVote to all peers
        requestVotesFromPeers();
    }
    
    private void requestVotesFromPeers() {
        String nodeId = context.nodeConfig().nodeId();
        long term = context.currentTerm();
        long lastLogIndex = context.log().lastIndex();
        long lastLogTerm = context.log().lastTerm();
        
        RequestVoteRequest request = RequestVoteRequest.builder()
                .term(term)
                .candidateId(nodeId)
                .lastLogIndex(lastLogIndex)
                .lastLogTerm(lastLogTerm)
                .build();
        
        for (NodeConfig peer : context.peers()) {
            log.debug("[{}] Requesting vote from {}", nodeId, peer.nodeId());
            
            CompletableFuture<RequestVoteResponse> future = 
                    context.rpcClient().requestVote(peer, request);
            
            future.whenComplete((response, error) -> {
                if (electionComplete) {
                    return;
                }
                
                if (error != null) {
                    log.debug("[{}] Vote request to {} failed: {}", 
                            nodeId, peer.nodeId(), error.getMessage());
                    return;
                }
                
                handleVoteResponse(peer.nodeId(), response);
            });
        }
        
        // Check if we already have majority (single node cluster)
        checkMajority();
    }
    
    private synchronized void handleVoteResponse(String peerId, RequestVoteResponse response) {
        if (electionComplete) {
            return;
        }
        
        String nodeId = context.nodeConfig().nodeId();
        
        // If response term > currentTerm, step down
        if (response.term() > context.currentTerm()) {
            log.info("[{}] Received higher term {} from {} - stepping down", 
                    nodeId, response.term(), peerId);
            context.setCurrentTerm(response.term());
            context.setVotedFor(null);
            context.persistState();
            electionComplete = true;
            context.transitionTo(new FollowerState(context));
            return;
        }
        
        if (response.voteGranted()) {
            log.info("[{}] Received vote from {} for term {}", 
                    nodeId, peerId, context.currentTerm());
            votesReceived.add(peerId);
            checkMajority();
        } else {
            log.debug("[{}] Vote denied by {} for term {}", 
                    nodeId, peerId, context.currentTerm());
        }
    }
    
    private void checkMajority() {
        if (electionComplete) {
            return;
        }
        
        int totalNodes = context.peers().size() + 1; // +1 for self
        int majority = (totalNodes / 2) + 1;
        
        if (votesReceived.size() >= majority) {
            electionComplete = true;
            String nodeId = context.nodeConfig().nodeId();
            log.info("[{}] ✓ Elected leader for term {} with {}/{} votes", 
                    nodeId, context.currentTerm(), votesReceived.size(), totalNodes);
            
            // Publish leadership change event
            context.eventBus().publish(LeadershipChangeEvent.newLeader(
                nodeId,
                context.nodeConfig().shardId(),
                context.currentTerm(),
                null,
                nodeId
            ));
            
            context.transitionTo(new LeaderState(context));
        }
    }
    
    @Override
    public void onExit() {
        electionComplete = true;
        context.electionTimer().stop();
        log.debug("[{}] Exiting CANDIDATE state", context.nodeConfig().nodeId());
    }
    
    @Override
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        String nodeId = context.nodeConfig().nodeId();
        long currentTerm = context.currentTerm();
        
        // Reply false if term < currentTerm
        if (request.term() < currentTerm) {
            return RequestVoteResponse.reject(currentTerm);
        }
        
        // If RPC term > currentTerm, step down to follower
        if (request.term() > currentTerm) {
            log.info("[{}] Received RequestVote with higher term {} - stepping down", 
                    nodeId, request.term());
            context.setCurrentTerm(request.term());
            context.setVotedFor(null);
            context.persistState();
            electionComplete = true;
            context.transitionTo(new FollowerState(context));
            // Let the follower state handle the vote
            return context.currentState().handleRequestVote(request);
        }
        
        // Already voted for self in this term
        return RequestVoteResponse.reject(currentTerm);
    }
    
    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        String nodeId = context.nodeConfig().nodeId();
        long currentTerm = context.currentTerm();
        
        // Reply false if term < currentTerm
        if (request.term() < currentTerm) {
            return AppendEntriesResponse.failure(currentTerm);
        }
        
        // If RPC term >= currentTerm, recognize leader and step down
        log.info("[{}] Received AppendEntries from leader {} - stepping down", 
                nodeId, request.leaderId());
        
        if (request.term() > currentTerm) {
            context.setCurrentTerm(request.term());
            context.setVotedFor(null);
            context.persistState();
        }
        
        context.setLeaderId(request.leaderId());
        electionComplete = true;
        context.transitionTo(new FollowerState(context));
        
        // Let the follower state handle the request
        return context.currentState().handleAppendEntries(request);
    }
    
    @Override
    public void onElectionTimeout() {
        if (electionComplete) {
            return;
        }
        
        String nodeId = context.nodeConfig().nodeId();
        log.info("[{}] Election timeout - starting new election", nodeId);
        
        // Start new election (re-enter candidate state)
        votesReceived.clear();
        electionComplete = false;
        onEnter();
    }
    
    @Override
    public void onHeartbeatTimeout() {
        // Candidates don't send heartbeats
    }
}

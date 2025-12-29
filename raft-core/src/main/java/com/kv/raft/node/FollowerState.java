package com.kv.raft.node;

import com.kv.common.event.StateTransitionEvent;
import com.kv.common.rpc.*;
import com.kv.raft.log.LogEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * Follower state in RAFT.
 * 
 * Followers:
 * - Respond to RPCs from leaders and candidates
 * - If election timeout elapses without receiving AppendEntries from leader
 *   or granting vote to candidate, convert to candidate
 */
public final class FollowerState implements NodeState {
    
    private static final Logger log = LoggerFactory.getLogger(FollowerState.class);
    
    private final RaftContext context;
    
    public FollowerState(RaftContext context) {
        this.context = context;
    }
    
    @Override
    public String name() {
        return "FOLLOWER";
    }
    
    @Override
    public void onEnter() {
        String nodeId = context.nodeConfig().nodeId();
        log.info("[{}] Entered FOLLOWER state for term {}", nodeId, context.currentTerm());
        
        // Start election timer
        context.electionTimer().start();
        
        // Publish state transition event
        context.eventBus().publish(StateTransitionEvent.of(
            nodeId,
            context.nodeConfig().shardId(),
            "UNKNOWN",
            "FOLLOWER",
            context.currentTerm()
        ));
    }
    
    @Override
    public void onExit() {
        // Stop election timer
        context.electionTimer().stop();
        log.debug("[{}] Exiting FOLLOWER state", context.nodeConfig().nodeId());
    }
    
    @Override
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        String nodeId = context.nodeConfig().nodeId();
        long currentTerm = context.currentTerm();
        
        // Reply false if term < currentTerm
        if (request.term() < currentTerm) {
            log.debug("[{}] Rejecting vote for {} - term {} < current term {}", 
                    nodeId, request.candidateId(), request.term(), currentTerm);
            return RequestVoteResponse.reject(currentTerm);
        }
        
        // If RPC term > currentTerm, update term
        if (request.term() > currentTerm) {
            context.setCurrentTerm(request.term());
            context.setVotedFor(null);
            context.persistState();
        }
        
        // Check if we can vote for this candidate
        String votedFor = context.votedFor();
        boolean canVote = (votedFor == null || votedFor.equals(request.candidateId()));
        
        // Check if candidate's log is at least as up-to-date as ours
        boolean logOk = context.log().isAtLeastAsUpToDateAs(
            request.lastLogIndex(), request.lastLogTerm());
        
        if (canVote && logOk) {
            // Grant vote
            context.setVotedFor(request.candidateId());
            context.persistState();
            context.electionTimer().reset(); // Reset timer when granting vote
            
            log.info("[{}] Granted vote to {} for term {}", 
                    nodeId, request.candidateId(), request.term());
            return RequestVoteResponse.grant(context.currentTerm());
        }
        
        log.debug("[{}] Rejecting vote for {} - canVote={}, logOk={}", 
                nodeId, request.candidateId(), canVote, logOk);
        return RequestVoteResponse.reject(context.currentTerm());
    }
    
    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        String nodeId = context.nodeConfig().nodeId();
        long currentTerm = context.currentTerm();
        
        // Reply false if term < currentTerm
        if (request.term() < currentTerm) {
            log.debug("[{}] Rejecting AppendEntries from {} - term {} < current term {}",
                    nodeId, request.leaderId(), request.term(), currentTerm);
            return AppendEntriesResponse.failure(currentTerm);
        }
        
        // If RPC term > currentTerm, update term
        if (request.term() > currentTerm) {
            context.setCurrentTerm(request.term());
            context.setVotedFor(null);
            context.persistState();
        }
        
        // Update leader and reset election timer
        context.setLeaderId(request.leaderId());
        context.electionTimer().reset();
        
        // Check if we have the entry at prevLogIndex with prevLogTerm
        if (!context.log().containsEntry(request.prevLogIndex(), request.prevLogTerm())) {
            log.debug("[{}] Rejecting AppendEntries - missing entry at index {} with term {}",
                    nodeId, request.prevLogIndex(), request.prevLogTerm());
            return AppendEntriesResponse.failure(context.currentTerm());
        }
        
        // Append new entries (overwriting conflicting ones)
        if (!request.entries().isEmpty()) {
            long startIndex = request.prevLogIndex() + 1;
            List<LogEntry> logEntries = new ArrayList<>();
            for (LogEntryData data : request.entries()) {
                logEntries.add(LogEntry.fromData(data));
            }
            context.log().appendAll(startIndex, logEntries);
            log.debug("[{}] Appended {} entries starting at index {}",
                    nodeId, request.entries().size(), startIndex);
        }
        
        // Update commitIndex
        if (request.leaderCommit() > context.commitIndex()) {
            long lastNewEntry = request.prevLogIndex() + request.entries().size();
            long newCommitIndex = Math.min(request.leaderCommit(), lastNewEntry);
            context.setCommitIndex(newCommitIndex);
            log.debug("[{}] Updated commitIndex to {}", nodeId, newCommitIndex);
        }
        
        long matchIndex = request.prevLogIndex() + request.entries().size();
        return AppendEntriesResponse.success(context.currentTerm(), matchIndex);
    }
    
    @Override
    public void onElectionTimeout() {
        String nodeId = context.nodeConfig().nodeId();
        log.info("[{}] Election timeout - transitioning to CANDIDATE", nodeId);
        
        // Transition to candidate state
        context.transitionTo(new CandidateState(context));
    }
    
    @Override
    public void onHeartbeatTimeout() {
        // Followers don't send heartbeats
    }
}

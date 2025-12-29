package com.kv.raft.node;

import com.kv.common.config.NodeConfig;
import com.kv.common.event.CommitEvent;
import com.kv.common.event.LeadershipChangeEvent;
import com.kv.common.event.StateTransitionEvent;
import com.kv.common.rpc.*;
import com.kv.raft.command.Command;
import com.kv.raft.command.NoOpCommand;
import com.kv.raft.log.LogEntry;
import com.kv.raft.replication.FollowerProgress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;

/**
 * Leader state in RAFT.
 * 
 * Leaders:
 * - Upon election: send initial empty AppendEntries (heartbeat) to each server
 * - Accept commands from clients, append to local log
 * - Send AppendEntries RPC to followers, retry if failures
 * - When entry replicated to majority, commit and apply to state machine
 * - Send periodic heartbeats
 */
public final class LeaderState implements NodeState {
    
    private static final Logger log = LoggerFactory.getLogger(LeaderState.class);
    
    private final RaftContext context;
    private final Map<String, FollowerProgress> followerProgress = new ConcurrentHashMap<>();
    private final Map<Long, CompletableFuture<Void>> pendingCommits = new ConcurrentHashMap<>();
    
    public LeaderState(RaftContext context) {
        this.context = context;
    }
    
    @Override
    public String name() {
        return "LEADER";
    }
    
    @Override
    public void onEnter() {
        String nodeId = context.nodeConfig().nodeId();
        context.setLeaderId(nodeId);
        
        log.info("[{}] Became LEADER for term {}", nodeId, context.currentTerm());
        
        // Initialize follower progress
        long lastLogIndex = context.log().lastIndex();
        for (NodeConfig peer : context.peers()) {
            followerProgress.put(peer.nodeId(), new FollowerProgress(
                peer.nodeId(),
                lastLogIndex + 1,  // nextIndex: initialized to leader's last log index + 1
                0                   // matchIndex: initialized to 0
            ));
        }
        
        // Publish state transition event
        context.eventBus().publish(StateTransitionEvent.of(
            nodeId,
            context.nodeConfig().shardId(),
            "CANDIDATE",
            "LEADER",
            context.currentTerm()
        ));
        
        // Append and replicate no-op entry for this term
        // This ensures we can commit entries from previous terms
        appendCommand(NoOpCommand.create());
        
        // Start heartbeat timer
        context.heartbeatTimer().start();
    }
    
    @Override
    public void onExit() {
        context.heartbeatTimer().stop();
        
        // Fail all pending commits
        for (CompletableFuture<Void> future : pendingCommits.values()) {
            future.completeExceptionally(new RuntimeException("Leadership lost"));
        }
        pendingCommits.clear();
        
        log.debug("[{}] Exiting LEADER state", context.nodeConfig().nodeId());
    }
    
    /**
     * Append a command to the log and replicate to followers.
     * 
     * @return A future that completes when the command is committed
     */
    public CompletableFuture<Long> appendCommand(Command command) {
        String nodeId = context.nodeConfig().nodeId();
        long term = context.currentTerm();
        
        // Append to local log
        long index = context.log().append(term, command);
        log.debug("[{}] Appended entry {} at index {}", nodeId, command.type(), index);
        
        // Create future for commit notification
        CompletableFuture<Void> commitFuture = new CompletableFuture<>();
        pendingCommits.put(index, commitFuture);
        
        // Trigger immediate replication
        sendAppendEntriesToAll();
        
        // Return future that provides the index when committed
        return commitFuture.thenApply(v -> index);
    }
    
    @Override
    public void onHeartbeatTimeout() {
        sendAppendEntriesToAll();
    }
    
    private void sendAppendEntriesToAll() {
        for (NodeConfig peer : context.peers()) {
            sendAppendEntries(peer);
        }
    }
    
    private void sendAppendEntries(NodeConfig peer) {
        String nodeId = context.nodeConfig().nodeId();
        FollowerProgress progress = followerProgress.get(peer.nodeId());
        
        if (progress == null) {
            return;
        }
        
        long nextIndex = progress.nextIndex();
        long prevLogIndex = nextIndex - 1;
        long prevLogTerm = context.log().termAt(prevLogIndex);
        
        // Get entries to send
        List<LogEntry> entries = context.log().getEntries(
            nextIndex, 
            nextIndex + context.raftConfig().maxLogEntriesPerAppend() - 1
        );
        
        // Convert LogEntry to LogEntryData for network transmission
        List<LogEntryData> entryDataList = new ArrayList<>();
        for (LogEntry entry : entries) {
            entryDataList.add(entry.toData());
        }
        
        AppendEntriesRequest request = AppendEntriesRequest.builder()
                .term(context.currentTerm())
                .leaderId(nodeId)
                .prevLogIndex(prevLogIndex)
                .prevLogTerm(prevLogTerm)
                .entries(entryDataList)
                .leaderCommit(context.commitIndex())
                .build();
        
        if (!entries.isEmpty()) {
            log.debug("[{}] Sending {} entries to {} starting at index {}", 
                    nodeId, entries.size(), peer.nodeId(), nextIndex);
        }
        
        CompletableFuture<AppendEntriesResponse> future = 
                context.rpcClient().appendEntries(peer, request);
        
        future.whenComplete((response, error) -> {
            if (error != null) {
                log.debug("[{}] AppendEntries to {} failed: {}", 
                        nodeId, peer.nodeId(), error.getMessage());
                return;
            }
            
            handleAppendEntriesResponse(peer.nodeId(), request, response);
        });
    }
    
    private synchronized void handleAppendEntriesResponse(String peerId, 
            AppendEntriesRequest request, AppendEntriesResponse response) {
        
        String nodeId = context.nodeConfig().nodeId();
        
        // If response term > currentTerm, step down
        if (response.term() > context.currentTerm()) {
            log.info("[{}] Received higher term {} from {} - stepping down", 
                    nodeId, response.term(), peerId);
            context.setCurrentTerm(response.term());
            context.setVotedFor(null);
            context.persistState();
            
            context.eventBus().publish(LeadershipChangeEvent.leaderLost(
                nodeId,
                context.nodeConfig().shardId(),
                context.currentTerm(),
                nodeId
            ));
            
            context.transitionTo(new FollowerState(context));
            return;
        }
        
        FollowerProgress progress = followerProgress.get(peerId);
        if (progress == null) {
            return;
        }
        
        if (response.success()) {
            // Update matchIndex and nextIndex
            long newMatchIndex = response.matchIndex();
            progress.setMatchIndex(newMatchIndex);
            progress.setNextIndex(newMatchIndex + 1);
            
            log.debug("[{}] Replication to {} succeeded, matchIndex={}", 
                    nodeId, peerId, newMatchIndex);
            
            // Check if we can commit new entries
            updateCommitIndex();
        } else {
            // Decrement nextIndex and retry
            long newNextIndex = Math.max(1, progress.nextIndex() - 1);
            progress.setNextIndex(newNextIndex);
            
            log.debug("[{}] Replication to {} failed, retrying with nextIndex={}", 
                    nodeId, peerId, newNextIndex);
            
            // Retry immediately with lower index
            NodeConfig peer = context.peers().stream()
                    .filter(p -> p.nodeId().equals(peerId))
                    .findFirst()
                    .orElse(null);
            if (peer != null) {
                sendAppendEntries(peer);
            }
        }
    }
    
    private void updateCommitIndex() {
        String nodeId = context.nodeConfig().nodeId();
        long currentCommitIndex = context.commitIndex();
        long lastLogIndex = context.log().lastIndex();
        
        // Find the highest index that is replicated on majority
        for (long n = lastLogIndex; n > currentCommitIndex; n--) {
            // Only commit entries from current term
            if (context.log().termAt(n) != context.currentTerm()) {
                continue;
            }
            
            // Count replicas (including self)
            int replicas = 1; // self
            for (FollowerProgress progress : followerProgress.values()) {
                if (progress.matchIndex() >= n) {
                    replicas++;
                }
            }
            
            int totalNodes = context.peers().size() + 1;
            int majority = (totalNodes / 2) + 1;
            
            if (replicas >= majority) {
                context.setCommitIndex(n);
                log.info("[{}] ✓ Committed entry {} (replicated on {}/{} nodes)", 
                        nodeId, n, replicas, totalNodes);
                
                // Complete pending commits
                for (long i = currentCommitIndex + 1; i <= n; i++) {
                    CompletableFuture<Void> future = pendingCommits.remove(i);
                    if (future != null) {
                        future.complete(null);
                    }
                }
                
                // Publish commit event
                context.eventBus().publish(CommitEvent.of(
                    nodeId,
                    context.nodeConfig().shardId(),
                    n,
                    context.currentTerm()
                ));
                
                break;
            }
        }
    }
    
    @Override
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        long currentTerm = context.currentTerm();
        
        // Reply false if term < currentTerm
        if (request.term() <= currentTerm) {
            return RequestVoteResponse.reject(currentTerm);
        }
        
        // If RPC term > currentTerm, step down and let follower handle
        String nodeId = context.nodeConfig().nodeId();
        log.info("[{}] Received RequestVote with higher term {} - stepping down", 
                nodeId, request.term());
        
        context.setCurrentTerm(request.term());
        context.setVotedFor(null);
        context.persistState();
        
        context.eventBus().publish(LeadershipChangeEvent.leaderLost(
            nodeId,
            context.nodeConfig().shardId(),
            request.term(),
            nodeId
        ));
        
        context.transitionTo(new FollowerState(context));
        return context.currentState().handleRequestVote(request);
    }
    
    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        long currentTerm = context.currentTerm();
        
        // Reply false if term < currentTerm
        if (request.term() < currentTerm) {
            return AppendEntriesResponse.failure(currentTerm);
        }
        
        // If RPC term > currentTerm, step down
        if (request.term() > currentTerm) {
            String nodeId = context.nodeConfig().nodeId();
            log.info("[{}] Received AppendEntries with higher term {} - stepping down", 
                    nodeId, request.term());
            
            context.setCurrentTerm(request.term());
            context.setVotedFor(null);
            context.setLeaderId(request.leaderId());
            context.persistState();
            
            context.eventBus().publish(LeadershipChangeEvent.leaderLost(
                nodeId,
                context.nodeConfig().shardId(),
                request.term(),
                nodeId
            ));
            
            context.transitionTo(new FollowerState(context));
            return context.currentState().handleAppendEntries(request);
        }
        
        // Same term - shouldn't happen (two leaders in same term)
        log.error("[{}] Received AppendEntries from {} in same term {} - ignoring",
                context.nodeConfig().nodeId(), request.leaderId(), currentTerm);
        return AppendEntriesResponse.failure(currentTerm);
    }
    
    @Override
    public void onElectionTimeout() {
        // Leaders don't have election timeouts
    }
    
    @Override
    public boolean canAcceptClientCommands() {
        return true;
    }
    
    @Override
    public boolean isLeader() {
        return true;
    }
    
    /**
     * @return Progress information for all followers
     */
    public Map<String, FollowerProgress> getFollowerProgress() {
        return Collections.unmodifiableMap(followerProgress);
    }
}

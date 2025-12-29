package com.kv.common.rpc;

/**
 * RequestVote RPC request.
 * Sent by candidates during elections to gather votes.
 */
public record RequestVoteRequest(
    long term,           // Candidate's term
    String candidateId,  // Candidate requesting vote
    long lastLogIndex,   // Index of candidate's last log entry
    long lastLogTerm     // Term of candidate's last log entry
) {
    
    public static Builder builder() {
        return new Builder();
    }
    
    public static final class Builder {
        private long term;
        private String candidateId;
        private long lastLogIndex;
        private long lastLogTerm;
        
        public Builder term(long term) {
            this.term = term;
            return this;
        }
        
        public Builder candidateId(String candidateId) {
            this.candidateId = candidateId;
            return this;
        }
        
        public Builder lastLogIndex(long lastLogIndex) {
            this.lastLogIndex = lastLogIndex;
            return this;
        }
        
        public Builder lastLogTerm(long lastLogTerm) {
            this.lastLogTerm = lastLogTerm;
            return this;
        }
        
        public RequestVoteRequest build() {
            return new RequestVoteRequest(term, candidateId, lastLogIndex, lastLogTerm);
        }
    }
}


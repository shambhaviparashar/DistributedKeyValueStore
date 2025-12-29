package com.kv.raft.log;

import com.kv.raft.command.Command;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * In-memory RAFT log implementation.
 * 
 * The log is 1-indexed (first entry is at index 1).
 * Index 0 is a sentinel with term 0.
 * 
 * <p>Thread-safety: All operations are thread-safe via read-write lock.
 */
public class RaftLog {
    
    private static final Logger log = LoggerFactory.getLogger(RaftLog.class);
    
    private final List<LogEntry> entries;
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    private final String nodeId;
    
    public RaftLog(String nodeId) {
        this.nodeId = nodeId;
        this.entries = new ArrayList<>();
    }
    
    /**
     * Append a new entry to the log.
     * 
     * @param term The term for the entry
     * @param command The command to append
     * @return The index of the new entry
     */
    public long append(long term, Command command) {
        lock.writeLock().lock();
        try {
            long nextIndex = entries.size() + 1;
            LogEntry entry = LogEntry.of(nextIndex, term, command);
            entries.add(entry);
            log.debug("[{}] Appended entry {} at index {}", nodeId, command.type(), nextIndex);
            return nextIndex;
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Append multiple entries starting at the given index.
     * Overwrites any existing entries at or after the index.
     */
    public void appendAll(long startIndex, List<LogEntry> newEntries) {
        if (newEntries.isEmpty()) {
            return;
        }
        
        lock.writeLock().lock();
        try {
            // Remove conflicting entries
            int removeFrom = (int) (startIndex - 1);
            while (entries.size() > removeFrom) {
                entries.remove(entries.size() - 1);
            }
            
            // Append new entries
            for (LogEntry entry : newEntries) {
                entries.add(entry);
            }
            
            log.debug("[{}] Appended {} entries starting at index {}", 
                    nodeId, newEntries.size(), startIndex);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Get an entry at the specified index.
     * 
     * @param index The 1-based index
     * @return The entry, or empty if index is out of bounds
     */
    public Optional<LogEntry> getEntry(long index) {
        lock.readLock().lock();
        try {
            if (index < 1 || index > entries.size()) {
                return Optional.empty();
            }
            return Optional.of(entries.get((int) (index - 1)));
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Get entries in the range [startIndex, endIndex].
     */
    public List<LogEntry> getEntries(long startIndex, long endIndex) {
        lock.readLock().lock();
        try {
            if (startIndex > entries.size() || startIndex < 1) {
                return Collections.emptyList();
            }
            
            int start = (int) (startIndex - 1);
            int end = (int) Math.min(endIndex, entries.size());
            return new ArrayList<>(entries.subList(start, end));
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Get all entries from startIndex to the end of the log.
     */
    public List<LogEntry> getEntriesFrom(long startIndex) {
        return getEntries(startIndex, Long.MAX_VALUE);
    }
    
    /**
     * @return The index of the last entry, or 0 if empty
     */
    public long lastIndex() {
        lock.readLock().lock();
        try {
            return entries.size();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * @return The term of the last entry, or 0 if empty
     */
    public long lastTerm() {
        lock.readLock().lock();
        try {
            if (entries.isEmpty()) {
                return 0;
            }
            return entries.get(entries.size() - 1).term();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Get the term at the specified index.
     * 
     * @return The term, or 0 if index is 0 or out of bounds
     */
    public long termAt(long index) {
        if (index == 0) {
            return 0;
        }
        return getEntry(index).map(LogEntry::term).orElse(0L);
    }
    
    /**
     * Check if our log contains an entry at the given index with the given term.
     */
    public boolean containsEntry(long index, long term) {
        if (index == 0) {
            return term == 0;
        }
        return getEntry(index).map(e -> e.term() == term).orElse(false);
    }
    
    /**
     * Truncate log to only contain entries up to and including the given index.
     */
    public void truncateTo(long index) {
        lock.writeLock().lock();
        try {
            while (entries.size() > index) {
                entries.remove(entries.size() - 1);
            }
            log.debug("[{}] Truncated log to index {}", nodeId, index);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * @return The number of entries in the log
     */
    public int size() {
        lock.readLock().lock();
        try {
            return entries.size();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Check if our log is at least as up-to-date as the given log.
     * Used in leader election.
     */
    public boolean isAtLeastAsUpToDateAs(long lastLogIndex, long lastLogTerm) {
        lock.readLock().lock();
        try {
            long myLastTerm = lastTerm();
            long myLastIndex = lastIndex();
            
            // Compare terms first
            if (myLastTerm != lastLogTerm) {
                return myLastTerm > lastLogTerm;
            }
            // Same term, compare indices
            return myLastIndex >= lastLogIndex;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    @Override
    public String toString() {
        lock.readLock().lock();
        try {
            return "RaftLog{size=" + entries.size() + 
                    ", lastIndex=" + lastIndex() + 
                    ", lastTerm=" + lastTerm() + "}";
        } finally {
            lock.readLock().unlock();
        }
    }
}


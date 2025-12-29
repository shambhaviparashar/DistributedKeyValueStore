package com.kv.raft.log;

import com.kv.raft.command.NoOpCommand;
import com.kv.raft.command.PutCommand;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.*;

class RaftLogTest {
    
    private RaftLog log;
    
    @BeforeEach
    void setUp() {
        log = new RaftLog("test-node");
    }
    
    @Test
    void shouldStartEmpty() {
        assertThat(log.size()).isZero();
        assertThat(log.lastIndex()).isZero();
        assertThat(log.lastTerm()).isZero();
    }
    
    @Test
    void shouldAppendEntry() {
        PutCommand cmd = new PutCommand("client1", 1, "key1", "value1".getBytes());
        
        long index = log.append(1, cmd);
        
        assertThat(index).isEqualTo(1);
        assertThat(log.size()).isEqualTo(1);
        assertThat(log.lastIndex()).isEqualTo(1);
        assertThat(log.lastTerm()).isEqualTo(1);
    }
    
    @Test
    void shouldRetrieveEntry() {
        PutCommand cmd = new PutCommand("client1", 1, "key1", "value1".getBytes());
        log.append(1, cmd);
        
        var entry = log.getEntry(1);
        
        assertThat(entry).isPresent();
        assertThat(entry.get().term()).isEqualTo(1);
        assertThat(entry.get().index()).isEqualTo(1);
        assertThat(entry.get().command()).isEqualTo(cmd);
    }
    
    @Test
    void shouldReturnEmptyForInvalidIndex() {
        assertThat(log.getEntry(0)).isEmpty();
        assertThat(log.getEntry(1)).isEmpty();
        assertThat(log.getEntry(-1)).isEmpty();
    }
    
    @Test
    void shouldAppendMultipleEntries() {
        for (int i = 1; i <= 5; i++) {
            PutCommand cmd = new PutCommand("client1", i, "key" + i, ("value" + i).getBytes());
            log.append(i, cmd);
        }
        
        assertThat(log.size()).isEqualTo(5);
        assertThat(log.lastIndex()).isEqualTo(5);
        assertThat(log.lastTerm()).isEqualTo(5);
    }
    
    @Test
    void shouldGetEntriesInRange() {
        for (int i = 1; i <= 5; i++) {
            log.append(1, NoOpCommand.create());
        }
        
        List<LogEntry> entries = log.getEntries(2, 4);
        
        assertThat(entries).hasSize(2);
        assertThat(entries.get(0).index()).isEqualTo(2);
        assertThat(entries.get(1).index()).isEqualTo(3);
    }
    
    @Test
    void shouldGetEntriesFromIndex() {
        for (int i = 1; i <= 5; i++) {
            log.append(1, NoOpCommand.create());
        }
        
        List<LogEntry> entries = log.getEntriesFrom(3);
        
        assertThat(entries).hasSize(3);
        assertThat(entries.get(0).index()).isEqualTo(3);
    }
    
    @Test
    void shouldContainEntryWithMatchingTerm() {
        log.append(1, NoOpCommand.create());
        log.append(2, NoOpCommand.create());
        
        assertThat(log.containsEntry(1, 1)).isTrue();
        assertThat(log.containsEntry(2, 2)).isTrue();
        assertThat(log.containsEntry(1, 2)).isFalse(); // Wrong term
        assertThat(log.containsEntry(3, 1)).isFalse(); // Index doesn't exist
    }
    
    @Test
    void shouldContainSentinelEntry() {
        assertThat(log.containsEntry(0, 0)).isTrue();
    }
    
    @Test
    void shouldTruncateLog() {
        for (int i = 1; i <= 5; i++) {
            log.append(1, NoOpCommand.create());
        }
        
        log.truncateTo(3);
        
        assertThat(log.size()).isEqualTo(3);
        assertThat(log.lastIndex()).isEqualTo(3);
    }
    
    @Test
    void shouldOverwriteConflictingEntries() {
        log.append(1, NoOpCommand.create());
        log.append(1, NoOpCommand.create());
        log.append(1, NoOpCommand.create());
        
        // Append new entries starting at index 2
        List<LogEntry> newEntries = List.of(
            LogEntry.of(2, 2, NoOpCommand.create()),
            LogEntry.of(3, 2, NoOpCommand.create())
        );
        
        log.appendAll(2, newEntries);
        
        assertThat(log.size()).isEqualTo(3);
        assertThat(log.termAt(1)).isEqualTo(1);
        assertThat(log.termAt(2)).isEqualTo(2);
        assertThat(log.termAt(3)).isEqualTo(2);
    }
    
    @Test
    void shouldCompareLogUpToDate() {
        log.append(1, NoOpCommand.create());
        log.append(2, NoOpCommand.create());
        
        // Same term, same index - up to date
        assertThat(log.isAtLeastAsUpToDateAs(2, 2)).isTrue();
        
        // Same term, lower index - our log is more up to date
        assertThat(log.isAtLeastAsUpToDateAs(1, 2)).isTrue();
        
        // Lower term - our log is more up to date regardless of index
        assertThat(log.isAtLeastAsUpToDateAs(10, 1)).isTrue();
        
        // Higher term - their log is more up to date
        assertThat(log.isAtLeastAsUpToDateAs(1, 3)).isFalse();
        
        // Same term, higher index - their log is more up to date
        assertThat(log.isAtLeastAsUpToDateAs(3, 2)).isFalse();
    }
}


package com.kv.store;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.*;

class InMemoryStorageEngineTest {
    
    private InMemoryStorageEngine storage;
    
    @BeforeEach
    void setUp() {
        storage = new InMemoryStorageEngine();
    }
    
    @Test
    void shouldStartEmpty() {
        assertThat(storage.size()).isZero();
        assertThat(storage.get("key")).isEmpty();
    }
    
    @Test
    void shouldPutAndGet() {
        storage.put("key1", "value1".getBytes());
        
        Optional<byte[]> result = storage.get("key1");
        
        assertThat(result).isPresent();
        assertThat(new String(result.get())).isEqualTo("value1");
    }
    
    @Test
    void shouldReturnDefensiveCopy() {
        byte[] original = "value".getBytes();
        storage.put("key", original);
        
        // Modify original
        original[0] = 'X';
        
        // Stored value should be unchanged
        Optional<byte[]> retrieved = storage.get("key");
        assertThat(new String(retrieved.get())).isEqualTo("value");
        
        // Modify retrieved value
        retrieved.get()[0] = 'Y';
        
        // Get again should return original
        Optional<byte[]> retrieved2 = storage.get("key");
        assertThat(new String(retrieved2.get())).isEqualTo("value");
    }
    
    @Test
    void shouldOverwriteExistingKey() {
        storage.put("key", "value1".getBytes());
        storage.put("key", "value2".getBytes());
        
        assertThat(storage.size()).isEqualTo(1);
        assertThat(new String(storage.get("key").get())).isEqualTo("value2");
    }
    
    @Test
    void shouldDelete() {
        storage.put("key", "value".getBytes());
        
        boolean existed = storage.delete("key");
        
        assertThat(existed).isTrue();
        assertThat(storage.get("key")).isEmpty();
    }
    
    @Test
    void shouldReturnFalseWhenDeletingNonExistent() {
        boolean existed = storage.delete("nonexistent");
        
        assertThat(existed).isFalse();
    }
    
    @Test
    void shouldCheckContainsKey() {
        storage.put("key", "value".getBytes());
        
        assertThat(storage.containsKey("key")).isTrue();
        assertThat(storage.containsKey("other")).isFalse();
    }
    
    @Test
    void shouldCompareAndSwap() {
        storage.put("key", "old".getBytes());
        
        boolean swapped = storage.compareAndSwap("key", "old".getBytes(), "new".getBytes());
        
        assertThat(swapped).isTrue();
        assertThat(new String(storage.get("key").get())).isEqualTo("new");
    }
    
    @Test
    void shouldFailCompareAndSwapOnMismatch() {
        storage.put("key", "current".getBytes());
        
        boolean swapped = storage.compareAndSwap("key", "expected".getBytes(), "new".getBytes());
        
        assertThat(swapped).isFalse();
        assertThat(new String(storage.get("key").get())).isEqualTo("current");
    }
    
    @Test
    void shouldScanRange() {
        storage.put("a", "1".getBytes());
        storage.put("b", "2".getBytes());
        storage.put("c", "3".getBytes());
        storage.put("d", "4".getBytes());
        storage.put("e", "5".getBytes());
        
        Map<String, byte[]> result = storage.scan("b", "e", 10);
        
        assertThat(result).hasSize(3); // b, c, d (e is exclusive)
        assertThat(result.keySet()).containsExactly("b", "c", "d");
    }
    
    @Test
    void shouldRespectScanLimit() {
        storage.put("a", "1".getBytes());
        storage.put("b", "2".getBytes());
        storage.put("c", "3".getBytes());
        
        Map<String, byte[]> result = storage.scan("a", "z", 2);
        
        assertThat(result).hasSize(2);
    }
    
    @Test
    void shouldGetAllAndRestore() {
        storage.put("key1", "value1".getBytes());
        storage.put("key2", "value2".getBytes());
        
        Map<String, byte[]> snapshot = storage.getAll();
        
        assertThat(snapshot).hasSize(2);
        
        // Clear and restore
        storage.close();
        storage = new InMemoryStorageEngine();
        storage.restore(snapshot);
        
        assertThat(storage.size()).isEqualTo(2);
        assertThat(new String(storage.get("key1").get())).isEqualTo("value1");
        assertThat(new String(storage.get("key2").get())).isEqualTo("value2");
    }
}


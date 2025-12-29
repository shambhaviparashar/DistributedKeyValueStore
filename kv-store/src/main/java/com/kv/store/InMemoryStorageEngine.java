package com.kv.store;

import java.util.*;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * In-memory storage engine using ConcurrentSkipListMap.
 * Provides sorted key ordering for efficient range scans.
 * 
 * <p>Thread-safety: This class is thread-safe.
 */
public class InMemoryStorageEngine implements StorageEngine {
    
    private final ConcurrentNavigableMap<String, byte[]> data = new ConcurrentSkipListMap<>();
    
    @Override
    public Optional<byte[]> get(String key) {
        byte[] value = data.get(key);
        return Optional.ofNullable(value).map(v -> Arrays.copyOf(v, v.length));
    }
    
    @Override
    public void put(String key, byte[] value) {
        data.put(key, Arrays.copyOf(value, value.length));
    }
    
    @Override
    public boolean delete(String key) {
        return data.remove(key) != null;
    }
    
    @Override
    public boolean containsKey(String key) {
        return data.containsKey(key);
    }
    
    @Override
    public boolean compareAndSwap(String key, byte[] expected, byte[] newValue) {
        return data.compute(key, (k, current) -> {
            if (Arrays.equals(current, expected)) {
                return newValue != null ? Arrays.copyOf(newValue, newValue.length) : null;
            }
            return current;
        }) != null || expected == null;
    }
    
    @Override
    public Map<String, byte[]> scan(String startKey, String endKey, int limit) {
        NavigableMap<String, byte[]> range = data.subMap(startKey, true, endKey, false);
        Map<String, byte[]> result = new LinkedHashMap<>();
        
        int count = 0;
        for (Map.Entry<String, byte[]> entry : range.entrySet()) {
            if (count >= limit) {
                break;
            }
            result.put(entry.getKey(), Arrays.copyOf(entry.getValue(), entry.getValue().length));
            count++;
        }
        
        return result;
    }
    
    @Override
    public Map<String, byte[]> getAll() {
        Map<String, byte[]> result = new LinkedHashMap<>();
        for (Map.Entry<String, byte[]> entry : data.entrySet()) {
            result.put(entry.getKey(), Arrays.copyOf(entry.getValue(), entry.getValue().length));
        }
        return result;
    }
    
    @Override
    public void restore(Map<String, byte[]> newData) {
        data.clear();
        for (Map.Entry<String, byte[]> entry : newData.entrySet()) {
            data.put(entry.getKey(), Arrays.copyOf(entry.getValue(), entry.getValue().length));
        }
    }
    
    @Override
    public int size() {
        return data.size();
    }
    
    @Override
    public void close() {
        data.clear();
    }
}


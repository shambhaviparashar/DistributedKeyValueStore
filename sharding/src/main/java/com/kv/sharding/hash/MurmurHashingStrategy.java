package com.kv.sharding.hash;

import com.google.common.hash.Hashing;

import java.nio.charset.StandardCharsets;

/**
 * Murmur3 hashing strategy.
 * Fast, well-distributed hash function.
 */
public class MurmurHashingStrategy implements HashingStrategy {
    
    private static final MurmurHashingStrategy INSTANCE = new MurmurHashingStrategy();
    
    public static MurmurHashingStrategy getInstance() {
        return INSTANCE;
    }
    
    @Override
    @SuppressWarnings("deprecation")
    public long hash(String key) {
        // Use Guava's Murmur3 implementation
        int hash = Hashing.murmur3_32_fixed()
                .hashString(key, StandardCharsets.UTF_8)
                .asInt();
        // Convert to unsigned long in range [0, 2^32)
        return hash & 0xFFFFFFFFL;
    }
    
    @Override
    public String name() {
        return "murmur3";
    }
}


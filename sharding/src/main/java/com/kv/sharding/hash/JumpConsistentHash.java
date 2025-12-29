package com.kv.sharding.hash;

/**
 * Jump Consistent Hash implementation.
 * 
 * O(ln n) complexity with perfect distribution.
 * No need to store a ring - pure computation.
 * 
 * Reference: "A Fast, Minimal Memory, Consistent Hash Algorithm"
 * by John Lamping and Eric Veach (Google)
 */
public class JumpConsistentHash {
    
    /**
     * Compute the bucket for a key given the number of buckets.
     * 
     * @param key The key to hash (already hashed to long)
     * @param numBuckets Number of buckets (shards)
     * @return Bucket index in range [0, numBuckets)
     */
    public static int jumpHash(long key, int numBuckets) {
        if (numBuckets <= 0) {
            throw new IllegalArgumentException("numBuckets must be positive");
        }
        
        long b = -1;
        long j = 0;
        
        while (j < numBuckets) {
            b = j;
            key = key * 2862933555777941757L + 1;
            j = (long) ((b + 1) * (1L << 31) / ((key >>> 33) + 1));
        }
        
        return (int) b;
    }
    
    /**
     * Compute the shard index for a string key.
     */
    public static int shardForKey(String key, int numShards, HashingStrategy hasher) {
        long hash = hasher.hash(key);
        return jumpHash(hash, numShards);
    }
}


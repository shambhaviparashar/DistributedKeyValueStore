package com.kv.sharding.hash;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.*;

class JumpConsistentHashTest {
    
    @Test
    void shouldReturnValidBucket() {
        for (int i = 0; i < 1000; i++) {
            int bucket = JumpConsistentHash.jumpHash(i, 10);
            assertThat(bucket).isBetween(0, 9);
        }
    }
    
    @Test
    void shouldBeConsistentForSameKey() {
        long key = 12345L;
        int bucket1 = JumpConsistentHash.jumpHash(key, 10);
        int bucket2 = JumpConsistentHash.jumpHash(key, 10);
        
        assertThat(bucket1).isEqualTo(bucket2);
    }
    
    @Test
    void shouldDistributeEvenly() {
        Map<Integer, Integer> distribution = new HashMap<>();
        int numBuckets = 5;
        int numKeys = 10000;
        
        for (int i = 0; i < numKeys; i++) {
            int bucket = JumpConsistentHash.jumpHash(i, numBuckets);
            distribution.merge(bucket, 1, Integer::sum);
        }
        
        // Each bucket should get roughly 20% of keys
        int expectedPerBucket = numKeys / numBuckets;
        
        for (int count : distribution.values()) {
            // Allow 20% deviation
            assertThat(count).isBetween(
                    (int)(expectedPerBucket * 0.8),
                    (int)(expectedPerBucket * 1.2)
            );
        }
    }
    
    @Test
    void shouldMinimizeKeyMovementWhenAddingBucket() {
        int numKeys = 10000;
        int movedKeys = 0;
        
        for (int i = 0; i < numKeys; i++) {
            int bucketBefore = JumpConsistentHash.jumpHash(i, 10);
            int bucketAfter = JumpConsistentHash.jumpHash(i, 11);
            
            if (bucketBefore != bucketAfter) {
                movedKeys++;
                // If key moved, it should have moved to the new bucket
                assertThat(bucketAfter).isEqualTo(10);
            }
        }
        
        // Only about 1/11 of keys should move (to the new bucket)
        double movedPercentage = (double) movedKeys / numKeys;
        assertThat(movedPercentage).isLessThan(0.15); // Allow some margin
    }
    
    @Test
    void shouldThrowForInvalidBuckets() {
        assertThatThrownBy(() -> JumpConsistentHash.jumpHash(0, 0))
                .isInstanceOf(IllegalArgumentException.class);
        
        assertThatThrownBy(() -> JumpConsistentHash.jumpHash(0, -1))
                .isInstanceOf(IllegalArgumentException.class);
    }
    
    @Test
    void shouldWorkWithHashingStrategy() {
        HashingStrategy hasher = MurmurHashingStrategy.getInstance();
        
        int bucket1 = JumpConsistentHash.shardForKey("user:123", 5, hasher);
        int bucket2 = JumpConsistentHash.shardForKey("user:123", 5, hasher);
        
        assertThat(bucket1).isEqualTo(bucket2);
        assertThat(bucket1).isBetween(0, 4);
    }
}


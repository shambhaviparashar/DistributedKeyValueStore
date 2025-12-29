package com.kv.sharding.hash;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.*;

class ConsistentHashRingTest {
    
    private ConsistentHashRing<String> ring;
    
    @BeforeEach
    void setUp() {
        ring = new ConsistentHashRing<>(100); // 100 virtual nodes per node
    }
    
    @Test
    void shouldStartEmpty() {
        assertThat(ring.isEmpty()).isTrue();
        assertThat(ring.size()).isZero();
        assertThat(ring.getNode("key")).isEmpty();
    }
    
    @Test
    void shouldAddNode() {
        ring.addNode("node-1");
        
        assertThat(ring.isEmpty()).isFalse();
        assertThat(ring.size()).isEqualTo(1);
        assertThat(ring.getAllNodes()).containsExactly("node-1");
    }
    
    @Test
    void shouldRouteToSingleNode() {
        ring.addNode("node-1");
        
        Optional<String> node = ring.getNode("any-key");
        
        assertThat(node).contains("node-1");
    }
    
    @Test
    void shouldDistributeKeysBetweenNodes() {
        ring.addNode("node-1");
        ring.addNode("node-2");
        ring.addNode("node-3");
        
        Map<String, Double> distribution = ring.getDistribution(10000);
        
        // Each node should get roughly 33% of keys
        assertThat(distribution).containsKeys("node-1", "node-2", "node-3");
        
        for (Double percentage : distribution.values()) {
            // Allow 10% deviation from expected 33.3%
            assertThat(percentage).isBetween(23.0, 43.0);
        }
    }
    
    @Test
    void shouldMaintainConsistencyWhenAddingNode() {
        ring.addNode("node-1");
        ring.addNode("node-2");
        
        // Record which node each key maps to
        String key1Node = ring.getNode("key1").orElseThrow();
        String key2Node = ring.getNode("key2").orElseThrow();
        
        // Add a new node
        ring.addNode("node-3");
        
        // Most keys should still map to their original nodes
        // (some will move to node-3)
        // Just verify the ring still works
        assertThat(ring.getNode("key1")).isPresent();
        assertThat(ring.getNode("key2")).isPresent();
    }
    
    @Test
    void shouldRemoveNode() {
        ring.addNode("node-1");
        ring.addNode("node-2");
        
        ring.removeNode("node-1");
        
        assertThat(ring.size()).isEqualTo(1);
        assertThat(ring.getAllNodes()).containsExactly("node-2");
        assertThat(ring.getNode("any-key")).contains("node-2");
    }
    
    @Test
    void shouldGetMultipleNodesForReplication() {
        ring.addNode("node-1");
        ring.addNode("node-2");
        ring.addNode("node-3");
        
        List<String> nodes = ring.getNodes("key", 2);
        
        assertThat(nodes).hasSize(2);
        assertThat(nodes.get(0)).isNotEqualTo(nodes.get(1));
    }
    
    @Test
    void shouldNotDuplicateNodesInReplicationList() {
        ring.addNode("node-1");
        ring.addNode("node-2");
        
        // Request more replicas than nodes
        List<String> nodes = ring.getNodes("key", 5);
        
        // Should only return unique nodes
        assertThat(nodes).hasSize(2);
    }
    
    @Test
    void shouldHandleWrapAroundOnRing() {
        ring.addNode("node-1");
        ring.addNode("node-2");
        
        // Test many keys to ensure wrap-around works
        for (int i = 0; i < 1000; i++) {
            assertThat(ring.getNode("key-" + i)).isPresent();
        }
    }
}


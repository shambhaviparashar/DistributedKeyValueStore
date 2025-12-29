package com.kv.demo;

import com.kv.common.config.ClusterConfig;
import com.kv.common.config.NodeConfig;
import com.kv.common.config.RaftConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;

/**
 * Demo with multiple shards for testing sharding and consistent hashing.
 */
public class MultiShardDemo {
    
    private static final Logger log = LoggerFactory.getLogger(MultiShardDemo.class);
    
    public static void main(String[] args) throws Exception {
        RaftConfig raftConfig = RaftConfig.builder()
                .electionTimeoutMin(Duration.ofMillis(150))
                .electionTimeoutMax(Duration.ofMillis(300))
                .heartbeatInterval(Duration.ofMillis(50))
                .build();
        
        ClusterConfig config = ClusterConfig.builder()
                .clusterName("multi-shard-demo")
                .raftConfig(raftConfig)
                // Shard 0
                .addShard("shard-0", List.of(
                        NodeConfig.builder()
                                .nodeId("node-0-0")
                                .shardId("shard-0")
                                .host("localhost")
                                .raftPort(5000)
                                .clientPort(6000)
                                .build(),
                        NodeConfig.builder()
                                .nodeId("node-0-1")
                                .shardId("shard-0")
                                .host("localhost")
                                .raftPort(5001)
                                .clientPort(6001)
                                .build(),
                        NodeConfig.builder()
                                .nodeId("node-0-2")
                                .shardId("shard-0")
                                .host("localhost")
                                .raftPort(5002)
                                .clientPort(6002)
                                .build()
                ))
                // Shard 1
                .addShard("shard-1", List.of(
                        NodeConfig.builder()
                                .nodeId("node-1-0")
                                .shardId("shard-1")
                                .host("localhost")
                                .raftPort(5010)
                                .clientPort(6010)
                                .build(),
                        NodeConfig.builder()
                                .nodeId("node-1-1")
                                .shardId("shard-1")
                                .host("localhost")
                                .raftPort(5011)
                                .clientPort(6011)
                                .build(),
                        NodeConfig.builder()
                                .nodeId("node-1-2")
                                .shardId("shard-1")
                                .host("localhost")
                                .raftPort(5012)
                                .clientPort(6012)
                                .build()
                ))
                // Shard 2
                .addShard("shard-2", List.of(
                        NodeConfig.builder()
                                .nodeId("node-2-0")
                                .shardId("shard-2")
                                .host("localhost")
                                .raftPort(5020)
                                .clientPort(6020)
                                .build(),
                        NodeConfig.builder()
                                .nodeId("node-2-1")
                                .shardId("shard-2")
                                .host("localhost")
                                .raftPort(5021)
                                .clientPort(6021)
                                .build(),
                        NodeConfig.builder()
                                .nodeId("node-2-2")
                                .shardId("shard-2")
                                .host("localhost")
                                .raftPort(5022)
                                .clientPort(6022)
                                .build()
                ))
                .build();
        
        log.info("Starting 9-node 3-shard cluster...");
        
        ClusterDemo demo = new ClusterDemo(config);
        
        try {
            demo.start();
            Thread.sleep(2000); // Wait for all leaders to be elected
            demo.printStatus();
            demo.runDemo();
        } finally {
            demo.shutdown();
        }
    }
}


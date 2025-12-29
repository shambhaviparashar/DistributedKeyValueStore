package com.kv.client.cli;

import org.jline.reader.*;
import org.jline.reader.impl.DefaultParser;
import org.jline.reader.impl.completer.StringsCompleter;
import org.jline.terminal.Terminal;
import org.jline.terminal.TerminalBuilder;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;

/**
 * Interactive CLI client for the distributed key-value store.
 */
public class KVStoreCli {
    
    private static final String PROMPT = "kv> ";
    private static final String BANNER = """
            ╔════════════════════════════════════════════════════════════╗
            ║     Distributed Key-Value Store with RAFT Consensus        ║
            ║                      CLI Client v1.0                        ║
            ╚════════════════════════════════════════════════════════════╝
            
            Type 'help' for available commands.
            """;
    
    private final Terminal terminal;
    private final LineReader reader;
    private KVClient client;
    private boolean running = true;
    
    public KVStoreCli() throws IOException {
        this.terminal = TerminalBuilder.builder()
                .system(true)
                .build();
        
        Completer completer = new StringsCompleter(
                "connect", "put", "get", "delete", "cas", "scan",
                "cluster", "shard", "demo", "metrics", "help", "exit", "quit"
        );
        
        this.reader = LineReaderBuilder.builder()
                .terminal(terminal)
                .completer(completer)
                .parser(new DefaultParser())
                .build();
    }
    
    public void run() {
        println(BANNER);
        
        while (running) {
            try {
                String line = reader.readLine(PROMPT);
                if (line == null || line.trim().isEmpty()) {
                    continue;
                }
                
                processCommand(line.trim());
                
            } catch (UserInterruptException e) {
                // Ctrl+C
                println("Use 'exit' to quit");
            } catch (EndOfFileException e) {
                // Ctrl+D
                running = false;
            } catch (Exception e) {
                println("Error: " + e.getMessage());
            }
        }
        
        println("Goodbye!");
    }
    
    private void processCommand(String line) {
        String[] parts = line.split("\\s+", 2);
        String command = parts[0].toLowerCase();
        String args = parts.length > 1 ? parts[1] : "";
        
        switch (command) {
            case "connect" -> cmdConnect(args);
            case "put" -> cmdPut(args);
            case "get" -> cmdGet(args);
            case "delete" -> cmdDelete(args);
            case "cas" -> cmdCompareAndSwap(args);
            case "scan" -> cmdScan(args);
            case "cluster" -> cmdCluster(args);
            case "shard" -> cmdShard(args);
            case "demo" -> cmdDemo(args);
            case "metrics" -> cmdMetrics();
            case "help" -> cmdHelp();
            case "exit", "quit" -> running = false;
            default -> println("Unknown command: " + command + ". Type 'help' for commands.");
        }
    }
    
    private void cmdConnect(String args) {
        if (args.isEmpty()) {
            println("Usage: connect <host:port>");
            return;
        }
        
        try {
            String[] parts = args.split(":");
            String host = parts[0];
            int port = parts.length > 1 ? Integer.parseInt(parts[1]) : 6000;
            
            client = new KVClient(host, port);
            println("✓ Connected to " + host + ":" + port);
            
        } catch (Exception e) {
            println("✗ Failed to connect: " + e.getMessage());
        }
    }
    
    private void cmdPut(String args) {
        if (!checkConnected()) return;
        
        String[] parts = args.split("\\s+", 2);
        if (parts.length < 2) {
            println("Usage: put <key> <value>");
            return;
        }
        
        String key = parts[0];
        String value = parts[1];
        
        try {
            long start = System.currentTimeMillis();
            client.put(key, value.getBytes(StandardCharsets.UTF_8));
            long elapsed = System.currentTimeMillis() - start;
            println("OK (latency: " + elapsed + "ms)");
            
        } catch (Exception e) {
            println("✗ " + e.getMessage());
        }
    }
    
    private void cmdGet(String args) {
        if (!checkConnected()) return;
        
        if (args.isEmpty()) {
            println("Usage: get <key>");
            return;
        }
        
        try {
            long start = System.currentTimeMillis();
            Optional<byte[]> value = client.get(args);
            long elapsed = System.currentTimeMillis() - start;
            
            if (value.isPresent()) {
                println(new String(value.get(), StandardCharsets.UTF_8));
            } else {
                println("(nil)");
            }
            println("(latency: " + elapsed + "ms)");
            
        } catch (Exception e) {
            println("✗ " + e.getMessage());
        }
    }
    
    private void cmdDelete(String args) {
        if (!checkConnected()) return;
        
        if (args.isEmpty()) {
            println("Usage: delete <key>");
            return;
        }
        
        try {
            long start = System.currentTimeMillis();
            boolean existed = client.delete(args);
            long elapsed = System.currentTimeMillis() - start;
            println((existed ? "OK" : "(not found)") + " (latency: " + elapsed + "ms)");
            
        } catch (Exception e) {
            println("✗ " + e.getMessage());
        }
    }
    
    private void cmdCompareAndSwap(String args) {
        if (!checkConnected()) return;
        
        String[] parts = args.split("\\s+", 3);
        if (parts.length < 3) {
            println("Usage: cas <key> <expected> <new_value>");
            return;
        }
        
        try {
            long start = System.currentTimeMillis();
            boolean swapped = client.compareAndSwap(
                    parts[0],
                    parts[1].getBytes(StandardCharsets.UTF_8),
                    parts[2].getBytes(StandardCharsets.UTF_8)
            );
            long elapsed = System.currentTimeMillis() - start;
            println((swapped ? "OK" : "FAILED") + " (latency: " + elapsed + "ms)");
            
        } catch (Exception e) {
            println("✗ " + e.getMessage());
        }
    }
    
    private void cmdScan(String args) {
        if (!checkConnected()) return;
        
        String[] parts = args.split("\\s+");
        if (parts.length < 2) {
            println("Usage: scan <start> <end> [limit]");
            return;
        }
        
        try {
            String start = parts[0];
            String end = parts[1];
            int limit = parts.length > 2 ? Integer.parseInt(parts[2]) : 100;
            
            long startTime = System.currentTimeMillis();
            Map<String, byte[]> results = client.scan(start, end, limit);
            long elapsed = System.currentTimeMillis() - startTime;
            
            if (results.isEmpty()) {
                println("(empty)");
            } else {
                for (Map.Entry<String, byte[]> entry : results.entrySet()) {
                    println(entry.getKey() + " = " + 
                            new String(entry.getValue(), StandardCharsets.UTF_8));
                }
            }
            println("(" + results.size() + " results, latency: " + elapsed + "ms)");
            
        } catch (Exception e) {
            println("✗ " + e.getMessage());
        }
    }
    
    private void cmdCluster(String args) {
        if (!checkConnected()) return;
        
        String subCommand = args.isEmpty() ? "status" : args.split("\\s+")[0];
        
        switch (subCommand) {
            case "status" -> {
                try {
                    println(client.getClusterStatus());
                } catch (Exception e) {
                    println("✗ " + e.getMessage());
                }
            }
            case "add-node" -> println("TODO: Implement add-node");
            case "remove-node" -> println("TODO: Implement remove-node");
            default -> println("Usage: cluster [status|add-node|remove-node]");
        }
    }
    
    private void cmdShard(String args) {
        if (!checkConnected()) return;
        
        String[] parts = args.split("\\s+");
        if (parts.length < 2) {
            println("Usage: shard [info|leader|logs] <shard-id>");
            return;
        }
        
        String subCommand = parts[0];
        String shardId = parts[1];
        
        switch (subCommand) {
            case "info" -> {
                try {
                    println(client.getShardInfo(shardId));
                } catch (Exception e) {
                    println("✗ " + e.getMessage());
                }
            }
            case "leader" -> println("TODO: Implement shard leader");
            case "logs" -> println("TODO: Implement shard logs");
            default -> println("Usage: shard [info|leader|logs] <shard-id>");
        }
    }
    
    private void cmdDemo(String args) {
        String[] parts = args.split("\\s+");
        if (parts.length < 1 || parts[0].isEmpty()) {
            println("Usage: demo [failover|partition|heal] <args...>");
            return;
        }
        
        switch (parts[0]) {
            case "failover" -> {
                if (parts.length < 2) {
                    println("Usage: demo failover <node-id>");
                    return;
                }
                println("[DEMO] Simulating failover of node " + parts[1]);
                println("TODO: Implement demo failover");
            }
            case "partition" -> {
                println("[DEMO] Simulating network partition");
                println("TODO: Implement demo partition");
            }
            case "heal" -> {
                println("[DEMO] Healing network partition");
                println("TODO: Implement demo heal");
            }
            default -> println("Usage: demo [failover|partition|heal] <args...>");
        }
    }
    
    private void cmdMetrics() {
        if (!checkConnected()) return;
        
        try {
            println(client.getMetrics());
        } catch (Exception e) {
            println("✗ " + e.getMessage());
        }
    }
    
    private void cmdHelp() {
        println("""
                Available commands:
                
                Connection:
                  connect <host:port>           Connect to coordinator
                
                Key-Value Operations:
                  put <key> <value>            Store a key-value pair
                  get <key>                    Retrieve a value
                  delete <key>                 Delete a key
                  cas <key> <expected> <new>   Compare-and-swap
                  scan <start> <end> [limit]   Scan a range of keys
                
                Cluster Management:
                  cluster status               Show cluster status
                  cluster add-node <address>   Add a node (triggers rebalancing)
                  cluster remove-node <addr>   Remove a node
                
                Shard Information:
                  shard info <shard-id>        Show shard details
                  shard leader <shard-id>      Show current leader
                  shard logs <shard-id> [n]    Show recent log entries
                
                Demo/Testing:
                  demo failover <node-id>      Simulate node failure
                  demo partition <node-ids>    Simulate network partition
                  demo heal                    Restore network
                
                Other:
                  metrics                      Show performance metrics
                  help                         Show this help
                  exit                         Exit CLI
                """);
    }
    
    private boolean checkConnected() {
        if (client == null) {
            println("Not connected. Use 'connect <host:port>' first.");
            return false;
        }
        return true;
    }
    
    private void println(String message) {
        terminal.writer().println(message);
        terminal.flush();
    }
    
    public static void main(String[] args) {
        try {
            new KVStoreCli().run();
        } catch (IOException e) {
            System.err.println("Failed to initialize CLI: " + e.getMessage());
            System.exit(1);
        }
    }
}


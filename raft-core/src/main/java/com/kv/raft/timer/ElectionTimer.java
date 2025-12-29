package com.kv.raft.timer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Election timer for RAFT leader election.
 * 
 * The timer is reset on:
 * - Receiving AppendEntries from current leader
 * - Granting vote to candidate
 * - Starting an election
 * 
 * When the timer expires, it triggers election timeout callback.
 * 
 * <p>Thread-safety: This class is thread-safe.
 */
public class ElectionTimer {
    
    private static final Logger log = LoggerFactory.getLogger(ElectionTimer.class);
    
    private final Duration minTimeout;
    private final Duration maxTimeout;
    private final Runnable onTimeout;
    private final String nodeId;
    private final ScheduledExecutorService scheduler;
    private final AtomicReference<ScheduledFuture<?>> currentTimer = new AtomicReference<>();
    private final ThreadLocalRandom random = ThreadLocalRandom.current();
    
    private volatile boolean running = false;
    
    public ElectionTimer(String nodeId, Duration minTimeout, Duration maxTimeout, Runnable onTimeout) {
        this.nodeId = nodeId;
        this.minTimeout = minTimeout;
        this.maxTimeout = maxTimeout;
        this.onTimeout = onTimeout;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "election-timer-" + nodeId);
            t.setDaemon(true);
            return t;
        });
    }
    
    /**
     * Start the election timer.
     */
    public void start() {
        running = true;
        reset();
        log.debug("[{}] Election timer started", nodeId);
    }
    
    /**
     * Stop the election timer.
     */
    public void stop() {
        running = false;
        ScheduledFuture<?> timer = currentTimer.getAndSet(null);
        if (timer != null) {
            timer.cancel(false);
        }
        log.debug("[{}] Election timer stopped", nodeId);
    }
    
    /**
     * Reset the election timer with a new random timeout.
     */
    public void reset() {
        if (!running) {
            return;
        }
        
        // Cancel existing timer
        ScheduledFuture<?> existing = currentTimer.get();
        if (existing != null) {
            existing.cancel(false);
        }
        
        // Schedule new timer with random timeout
        long timeoutMs = randomTimeout();
        ScheduledFuture<?> newTimer = scheduler.schedule(() -> {
            if (running) {
                log.debug("[{}] Election timeout after {}ms", nodeId, timeoutMs);
                onTimeout.run();
            }
        }, timeoutMs, TimeUnit.MILLISECONDS);
        
        currentTimer.set(newTimer);
    }
    
    private long randomTimeout() {
        long minMs = minTimeout.toMillis();
        long maxMs = maxTimeout.toMillis();
        return minMs + random.nextLong(maxMs - minMs);
    }
    
    /**
     * Shutdown the timer and release resources.
     */
    public void shutdown() {
        stop();
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(1, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
    
    public boolean isRunning() {
        return running;
    }
}


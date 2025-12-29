package com.kv.raft.timer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Heartbeat timer for RAFT leaders.
 * 
 * Fires periodically to send heartbeats (empty AppendEntries) to all followers.
 * 
 * <p>Thread-safety: This class is thread-safe.
 */
public class HeartbeatTimer {
    
    private static final Logger log = LoggerFactory.getLogger(HeartbeatTimer.class);
    
    private final Duration interval;
    private final Runnable onTimeout;
    private final String nodeId;
    private final ScheduledExecutorService scheduler;
    private final AtomicReference<ScheduledFuture<?>> currentTimer = new AtomicReference<>();
    
    private volatile boolean running = false;
    
    public HeartbeatTimer(String nodeId, Duration interval, Runnable onTimeout) {
        this.nodeId = nodeId;
        this.interval = interval;
        this.onTimeout = onTimeout;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "heartbeat-timer-" + nodeId);
            t.setDaemon(true);
            return t;
        });
    }
    
    /**
     * Start the heartbeat timer.
     */
    public void start() {
        running = true;
        
        // Send immediate heartbeat, then schedule periodic
        ScheduledFuture<?> timer = scheduler.scheduleAtFixedRate(() -> {
            if (running) {
                try {
                    onTimeout.run();
                } catch (Exception e) {
                    log.error("[{}] Error in heartbeat callback", nodeId, e);
                }
            }
        }, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
        
        currentTimer.set(timer);
        log.debug("[{}] Heartbeat timer started with interval {}ms", nodeId, interval.toMillis());
    }
    
    /**
     * Stop the heartbeat timer.
     */
    public void stop() {
        running = false;
        ScheduledFuture<?> timer = currentTimer.getAndSet(null);
        if (timer != null) {
            timer.cancel(false);
        }
        log.debug("[{}] Heartbeat timer stopped", nodeId);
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


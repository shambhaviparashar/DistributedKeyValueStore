package com.kv.common.event;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Simple event bus for publishing events to subscribers (Observer Pattern).
 * Events are dispatched asynchronously to avoid blocking publishers.
 * 
 * <p>Thread-safety: This class is thread-safe.
 */
public final class EventBus {
    
    private static final Logger log = LoggerFactory.getLogger(EventBus.class);
    
    private final Map<Class<? extends Event>, List<EventListener<?>>> listeners = 
            new ConcurrentHashMap<>();
    private final ExecutorService executor;
    private volatile boolean shutdown = false;
    
    public EventBus() {
        this.executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "event-bus");
            t.setDaemon(true);
            return t;
        });
    }
    
    /**
     * Subscribe to events of a specific type.
     */
    @SuppressWarnings("unchecked")
    public <E extends Event> void subscribe(Class<E> eventType, EventListener<E> listener) {
        listeners.computeIfAbsent(eventType, k -> new CopyOnWriteArrayList<>())
                .add(listener);
    }
    
    /**
     * Unsubscribe from events.
     */
    public <E extends Event> void unsubscribe(Class<E> eventType, EventListener<E> listener) {
        List<EventListener<?>> eventListeners = listeners.get(eventType);
        if (eventListeners != null) {
            eventListeners.remove(listener);
        }
    }
    
    /**
     * Publish an event to all subscribers asynchronously.
     */
    @SuppressWarnings("unchecked")
    public <E extends Event> void publish(E event) {
        if (shutdown) {
            log.warn("Event bus is shutdown, dropping event: {}", event);
            return;
        }
        
        executor.submit(() -> {
            // Dispatch to specific type listeners
            dispatchToListeners(event, (List<EventListener<E>>) (List<?>) 
                    listeners.get(event.getClass()));
            
            // Also dispatch to Event.class listeners (catch-all)
            if (event.getClass() != Event.class) {
                dispatchToListeners(event, (List<EventListener<E>>) (List<?>) 
                        listeners.get(Event.class));
            }
        });
    }
    
    private <E extends Event> void dispatchToListeners(E event, List<EventListener<E>> eventListeners) {
        if (eventListeners == null) {
            return;
        }
        
        for (EventListener<E> listener : eventListeners) {
            try {
                listener.onEvent(event);
            } catch (Exception e) {
                log.error("Error dispatching event {} to listener {}", 
                        event.getClass().getSimpleName(), listener, e);
            }
        }
    }
    
    /**
     * Shutdown the event bus.
     */
    public void shutdown() {
        shutdown = true;
        executor.shutdown();
    }
}


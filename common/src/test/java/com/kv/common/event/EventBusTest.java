package com.kv.common.event;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.*;

class EventBusTest {
    
    private EventBus eventBus;
    
    @BeforeEach
    void setUp() {
        eventBus = new EventBus();
    }
    
    @AfterEach
    void tearDown() {
        eventBus.shutdown();
    }
    
    @Test
    void shouldPublishToSubscriber() throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<CommitEvent> received = new AtomicReference<>();
        
        eventBus.subscribe(CommitEvent.class, event -> {
            received.set(event);
            latch.countDown();
        });
        
        CommitEvent event = CommitEvent.of("node-1", "shard-0", 1, 1);
        eventBus.publish(event);
        
        assertThat(latch.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(received.get()).isEqualTo(event);
    }
    
    @Test
    void shouldPublishToMultipleSubscribers() throws Exception {
        CountDownLatch latch = new CountDownLatch(2);
        
        eventBus.subscribe(CommitEvent.class, event -> latch.countDown());
        eventBus.subscribe(CommitEvent.class, event -> latch.countDown());
        
        eventBus.publish(CommitEvent.of("node-1", "shard-0", 1, 1));
        
        assertThat(latch.await(1, TimeUnit.SECONDS)).isTrue();
    }
    
    @Test
    void shouldOnlyReceiveSubscribedEventType() throws Exception {
        CountDownLatch commitLatch = new CountDownLatch(1);
        CountDownLatch leaderLatch = new CountDownLatch(1);
        
        eventBus.subscribe(CommitEvent.class, event -> commitLatch.countDown());
        eventBus.subscribe(LeadershipChangeEvent.class, event -> leaderLatch.countDown());
        
        eventBus.publish(CommitEvent.of("node-1", "shard-0", 1, 1));
        
        assertThat(commitLatch.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(leaderLatch.await(100, TimeUnit.MILLISECONDS)).isFalse();
    }
    
    @Test
    void shouldUnsubscribe() throws Exception {
        CountDownLatch latch = new CountDownLatch(2);
        EventListener<CommitEvent> listener = event -> latch.countDown();
        
        eventBus.subscribe(CommitEvent.class, listener);
        eventBus.publish(CommitEvent.of("node-1", "shard-0", 1, 1));
        
        eventBus.unsubscribe(CommitEvent.class, listener);
        eventBus.publish(CommitEvent.of("node-1", "shard-0", 2, 1));
        
        // Only first event should be received
        assertThat(latch.await(200, TimeUnit.MILLISECONDS)).isFalse();
        assertThat(latch.getCount()).isEqualTo(1);
    }
    
    @Test
    void shouldHandleExceptionInListener() throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        
        // First listener throws
        eventBus.subscribe(CommitEvent.class, event -> {
            throw new RuntimeException("Test exception");
        });
        
        // Second listener should still receive event
        eventBus.subscribe(CommitEvent.class, event -> latch.countDown());
        
        eventBus.publish(CommitEvent.of("node-1", "shard-0", 1, 1));
        
        assertThat(latch.await(1, TimeUnit.SECONDS)).isTrue();
    }
}


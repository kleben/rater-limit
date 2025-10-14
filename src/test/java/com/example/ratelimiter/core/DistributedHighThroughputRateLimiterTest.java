package com.example.ratelimiter.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.example.ratelimiter.config.RateLimiterConfig;
import com.example.ratelimiter.store.DistributedKeyValueStore;
import com.example.ratelimiter.time.RateLimiterClock;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class DistributedHighThroughputRateLimiterTest {

    private FakeStore store;
    private MutableClock clock;
    private DistributedHighThroughputRateLimiter limiter;

    @BeforeEach
    void setUp() {
        store = new FakeStore();
        clock = new MutableClock();
        Executor direct = Runnable::run;
        limiter = new DistributedHighThroughputRateLimiter(store, direct, RateLimiterConfig.defaults(), clock);
    }

    @Test
    void allowsUpToConfiguredLimit() {
        int limit = 5;
        for (int i = 0; i < limit; i++) {
            assertTrue(limiter.isAllowed("client", limit).join());
        }
        assertFalse(limiter.isAllowed("client", limit).join());
    }

    @Test
    void resetsCountsWhenWindowChanges() {
        int limit = 3;
        for (int i = 0; i < limit; i++) {
            assertTrue(limiter.isAllowed("client", limit).join());
        }
        clock.advanceMillis(61_000L);
        for (int i = 0; i < limit; i++) {
            assertTrue(limiter.isAllowed("client", limit).join());
        }
    }

    @Test
    void batchesIncrementsToReduceStoreLoad() {
        int limit = 10_000;
        for (int i = 0; i < 500; i++) {
            assertTrue(limiter.isAllowed("batch-client", limit).join());
        }
        assertEquals(0, store.getCallCount());

        clock.advanceMillis(500);
        assertTrue(limiter.isAllowed("batch-client", limit).join());
        assertTrue(store.getCallCount() <= 2);
    }

    private static final class FakeStore implements DistributedKeyValueStore {
        private final Map<String, Integer> counts = new ConcurrentHashMap<>();
        private final AtomicInteger callCount = new AtomicInteger();

        @Override
        public CompletableFuture<Integer> incrementByAndExpire(String key, int delta, int expirationSeconds) {
            callCount.incrementAndGet();
            return CompletableFuture.completedFuture(counts.merge(key, delta, Integer::sum));
        }

        int getCallCount() {
            return callCount.get();
        }
    }

    private static final class MutableClock implements RateLimiterClock {
        private long currentMillis = 0L;
        private long currentNanos = 0L;

        @Override
        public long currentTimeMillis() {
            return currentMillis;
        }

        @Override
        public long nanoTime() {
            return currentNanos;
        }

        void advanceMillis(long delta) {
            currentMillis += delta;
            currentNanos += TimeUnit.MILLISECONDS.toNanos(delta);
        }
    }
}

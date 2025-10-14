package com.example.ratelimiter.core;

import com.example.ratelimiter.config.RateLimiterConfig;
import com.example.ratelimiter.store.DistributedKeyValueStore;
import com.example.ratelimiter.time.RateLimiterClock;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
final class KeyState {

    private final String baseKey;
    private final DistributedKeyValueStore store;
    private final RateLimiterConfig config;
    private final RateLimiterClock clock;
    private final Executor executor;

    private final Object lock = new Object();
    private long windowStart = Long.MIN_VALUE;
    private int pendingDelta;
    private int lastKnownTotal;
    private long lastFlushTimeNanos;
    private CompletableFuture<Void> flushChain = CompletableFuture.completedFuture(null);

    KeyState(
            String baseKey,
            DistributedKeyValueStore store,
            RateLimiterConfig config,
            RateLimiterClock clock,
            Executor executor) {
        this.baseKey = baseKey;
        this.store = store;
        this.config = config;
        this.clock = clock;
        this.executor = executor;
        this.lastFlushTimeNanos = clock.nanoTime();
    }

    AttemptResult tryAcquire(long requestedWindow, int limit) {
        CompletableFuture<Void> followUp = null;
        Boolean decision = null;
        synchronized (lock) {
            if (windowStart != requestedWindow) {
                if (pendingDelta > 0) {
                    followUp = combine(followUp, enqueueFlushLocked(pendingDelta, windowStart));
                }
                windowStart = requestedWindow;
                pendingDelta = 0;
                lastKnownTotal = 0;
                lastFlushTimeNanos = clock.nanoTime();
            }

            long projected = (long) lastKnownTotal + pendingDelta + 1L;
            if (projected <= limit) {
                pendingDelta += 1;
                if (shouldFlushLocked()) {
                    followUp = combine(followUp, enqueueFlushLocked(pendingDelta, windowStart));
                }
                decision = Boolean.TRUE;
            } else {
                if (pendingDelta == 0 && lastKnownTotal >= limit) {
                    decision = Boolean.FALSE;
                } else if (pendingDelta > 0) {
                    followUp = combine(followUp, enqueueFlushLocked(pendingDelta, windowStart));
                } else {
                    followUp = combine(followUp, enqueueReadLocked(windowStart));
                }
            }
        }
        return new AttemptResult(decision, followUp);
    }

    private boolean shouldFlushLocked() {
        if (pendingDelta >= config.getBatchSize()) {
            return true;
        }
        long elapsed = clock.nanoTime() - lastFlushTimeNanos;
        return pendingDelta > 0 && elapsed >= config.getMaxBatchAge().toNanos();
    }

    private CompletableFuture<Void> enqueueFlushLocked(int delta, long targetWindow) {
        if (delta <= 0) {
            return null;
        }
        pendingDelta -= delta;
        lastFlushTimeNanos = clock.nanoTime();
        flushChain = flushChain.thenComposeAsync(ignored -> performRemoteIncrement(targetWindow, delta), executor);
        return flushChain;
    }

    private CompletableFuture<Void> enqueueReadLocked(long targetWindow) {
        lastFlushTimeNanos = clock.nanoTime();
        flushChain = flushChain.thenComposeAsync(ignored -> performRemoteIncrement(targetWindow, 0), executor);
        return flushChain;
    }

    private CompletableFuture<Void> performRemoteIncrement(long targetWindow, int delta) {
        String windowKey = keyForWindow(targetWindow);
        CompletableFuture<Integer> remote;
        try {
            remote = store.incrementByAndExpire(windowKey, delta, config.getWindowSeconds());
        } catch (Exception e) {
            CompletableFuture<Integer> failed = new CompletableFuture<>();
            failed.completeExceptionally(e);
            remote = failed;
        }

        return remote.thenAccept(total -> {
            synchronized (lock) {
                if (windowStart == targetWindow) {
                    lastKnownTotal = total;
                }
            }
        }).exceptionally(error -> {
            log.warn("Failed to update rate limiter state", error);
            throw DistributedHighThroughputRateLimiter.wrap(error);
        });
    }

    private String keyForWindow(long targetWindow) {
        return baseKey + ":" + targetWindow;
    }

    private static CompletableFuture<Void> combine(CompletableFuture<Void> a, CompletableFuture<Void> b) {
        if (a == null) {
            return b;
        }
        if (b == null) {
            return a;
        }
        return a.thenCombine(b, (ignored1, ignored2) -> null);
    }
}

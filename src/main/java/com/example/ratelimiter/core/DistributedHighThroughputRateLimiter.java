package com.example.ratelimiter.core;

import com.example.ratelimiter.config.RateLimiterConfig;
import com.example.ratelimiter.store.DistributedKeyValueStore;
import com.example.ratelimiter.time.RateLimiterClock;
import com.example.ratelimiter.time.SystemRateLimiterClock;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

/**
 * A distributed fixed-window counter rate limiter that batches increments to reduce load on the
 * underlying {@link DistributedKeyValueStore} while still providing safety guarantees around the
 * number of requests allowed per minute. The implementation mirrors the "fixed window counter"
 * strategy outlined in ByteByteGo's "A Guide to Rate Limiting Strategies" (September 4, 2025).
 */
@Slf4j
@Service
public class DistributedHighThroughputRateLimiter {

    private final DistributedKeyValueStore store;
    private final ConcurrentHashMap<String, KeyState> states = new ConcurrentHashMap<>();
    private final RateLimiterConfig config;
    private final RateLimiterClock clock;
    private final Executor asyncExecutor;

    /**
     * Creates a new instance backed by the provided store using default configuration values.
     *
     * @param store the distributed key value store used to coordinate counts across the fleet.
     */
    public DistributedHighThroughputRateLimiter(DistributedKeyValueStore store) {
        this(store, Executors.newCachedThreadPool(), RateLimiterConfig.defaults(), new SystemRateLimiterClock());
    }

    @Autowired
    public DistributedHighThroughputRateLimiter(
            DistributedKeyValueStore store,
            @Qualifier("rateLimiterExecutor") Executor executor,
            RateLimiterConfig config,
            RateLimiterClock clock) {
        this.store = Objects.requireNonNull(store, "store");
        this.asyncExecutor = Objects.requireNonNull(executor, "executor");
        this.config = Objects.requireNonNull(config, "config");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Attempts to consume a single request for {@code key} within the global limit.
     *
     * <p>The limiter enforces a 60 second rolling window by partitioning counters into per-minute
     * buckets. Each bucket is identified by the window start minute, ensuring that the
     * {@link DistributedKeyValueStore} key expires naturally.</p>
     *
     * @param key the logical identifier whose limit should be checked.
     * @param limit the maximum number of requests allowed per minute.
     * @return a future that resolves to {@code true} if the request is allowed.
     */
    public CompletableFuture<Boolean> isAllowed(String key, int limit) {
        Objects.requireNonNull(key, "key");
        if (limit <= 0) {
            return CompletableFuture.completedFuture(false);
        }

        long currentWindow = currentWindow();
        KeyState state = states.computeIfAbsent(key, this::createKeyState);
        return attemptAcquire(state, currentWindow, limit);
    }

    private KeyState createKeyState(String key) {
        return new KeyState(key, store, config, clock, asyncExecutor);
    }

    private CompletableFuture<Boolean> attemptAcquire(KeyState state, long windowStart, int limit) {
        AttemptResult attempt = state.tryAcquire(windowStart, limit);
        if (attempt.getDecision() != null) {
            observeAsync(attempt.getFollowUp());
            return CompletableFuture.completedFuture(attempt.getDecision());
        }

        CompletableFuture<Boolean> chained = new CompletableFuture<>();
        CompletableFuture<Void> followUp = attempt.getFollowUp();
        if (followUp == null) {
            chained.completeExceptionally(new IllegalStateException("Missing follow-up stage for distributed rate limiter"));
            return chained;
        }
        followUp.whenCompleteAsync((ignored, error) -> {
            if (error != null) {
                chained.completeExceptionally(wrap(error));
            } else {
                attemptAcquire(state, windowStart, limit).whenComplete((value, err) -> {
                    if (err != null) {
                        chained.completeExceptionally(err);
                    } else {
                        chained.complete(value);
                    }
                });
            }
        }, asyncExecutor);
        return chained;
    }

    private long currentWindow() {
        return TimeUnit.MILLISECONDS.toMinutes(clock.currentTimeMillis());
    }

    private void observeAsync(CompletableFuture<Void> followUp) {
        if (followUp == null) {
            return;
        }
        followUp.whenCompleteAsync((ignored, error) -> {
            if (error != null) {
                log.warn("Asynchronous rate limiter update failed", error);
            }
        }, asyncExecutor);
    }

    static RuntimeException wrap(Throwable error) {
        if (error instanceof RuntimeException) {
            return (RuntimeException) error;
        }
        return new CompletionException(error);
    }
}

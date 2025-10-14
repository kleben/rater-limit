package com.example.ratelimiter.time;

/**
 * Provides access to wall-clock and monotonic time sources used by the rate limiter.
 */
public interface RateLimiterClock {

    long currentTimeMillis();

    long nanoTime();
}

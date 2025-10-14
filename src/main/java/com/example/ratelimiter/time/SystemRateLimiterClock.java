package com.example.ratelimiter.time;

import org.springframework.stereotype.Component;

/**
 * Default {@link RateLimiterClock} backed by the JVM time sources.
 */
@Component
public final class SystemRateLimiterClock implements RateLimiterClock {

    @Override
    public long currentTimeMillis() {
        return System.currentTimeMillis();
    }

    @Override
    public long nanoTime() {
        return System.nanoTime();
    }
}

package com.example.ratelimiter.config;

import java.time.Duration;
import lombok.Getter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * Configuration describing batching behavior for the distributed rate limiter.
 */
@Getter
@Component
@ConfigurationProperties(prefix = "rate-limiter")
public class RateLimiterConfig {

    public static final int DEFAULT_WINDOW_SECONDS = 60;
    public static final int DEFAULT_BATCH_SIZE = 1_000;
    public static final Duration DEFAULT_MAX_BATCH_AGE = Duration.ofMillis(250);

    private int windowSeconds = DEFAULT_WINDOW_SECONDS;
    private int batchSize = DEFAULT_BATCH_SIZE;
    private Duration maxBatchAge = DEFAULT_MAX_BATCH_AGE;

    public static RateLimiterConfig defaults() {
        return new RateLimiterConfig();
    }

    public void setWindowSeconds(int windowSeconds) {
        if (windowSeconds <= 0) {
            throw new IllegalArgumentException("windowSeconds must be positive");
        }
        this.windowSeconds = windowSeconds;
    }

    public void setBatchSize(int batchSize) {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        this.batchSize = batchSize;
    }

    public void setMaxBatchAge(Duration maxBatchAge) {
        if (maxBatchAge == null || maxBatchAge.isZero() || maxBatchAge.isNegative()) {
            throw new IllegalArgumentException("maxBatchAge must be positive");
        }
        this.maxBatchAge = maxBatchAge;
    }
}

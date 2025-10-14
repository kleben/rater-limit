package com.example.ratelimiter.config;

import com.example.ratelimiter.core.DistributedHighThroughputRateLimiter;
import com.example.ratelimiter.store.DistributedKeyValueStore;
import com.example.ratelimiter.time.RateLimiterClock;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RateLimiterSpringConfiguration {

    @Bean
    @ConditionalOnMissingBean(name = "rateLimiterExecutor")
    public Executor rateLimiterExecutor() {
        return Executors.newCachedThreadPool();
    }

    @Bean
    @ConditionalOnMissingBean
    public DistributedHighThroughputRateLimiter distributedHighThroughputRateLimiter(
            DistributedKeyValueStore store,
            @Qualifier("rateLimiterExecutor") Executor executor,
            RateLimiterConfig config,
            RateLimiterClock clock) {
        return new DistributedHighThroughputRateLimiter(store, executor, config, clock);
    }
}

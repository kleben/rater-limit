package com.example.ratelimiter.store;

import java.util.concurrent.CompletableFuture;

/**
 * Represents the provided distributed counter API.
 */
public interface DistributedKeyValueStore {

    CompletableFuture<Integer> incrementByAndExpire(String key, int delta, int expirationSeconds) throws Exception;
}

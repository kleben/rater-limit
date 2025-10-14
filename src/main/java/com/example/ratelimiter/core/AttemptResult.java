package com.example.ratelimiter.core;

import java.util.concurrent.CompletableFuture;
import lombok.AllArgsConstructor;
import lombok.Getter;

@Getter
@AllArgsConstructor
final class AttemptResult {

    private final Boolean decision;
    private final CompletableFuture<Void> followUp;
}

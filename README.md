# Distributed Rate Limiter

This project implements a high-throughput distributed rate limiter that coordinates request
counters across a fleet of servers by batching updates to a shared
`DistributedKeyValueStore`.

## Building and Testing

The project uses Maven for dependency management. Lombok is leveraged for boilerplate
reduction and Spring Boot annotations are used to wire the limiter as a bean. Ensure your IDE
has Lombok annotation processing enabled. To execute the test suite run:

```bash
mvn test
```

> **Note:** The provided execution environment may block access to Maven Central. If you
> encounter download errors, run Maven with a pre-populated repository or in an environment
> with network access.

## Key Components

- `DistributedHighThroughputRateLimiter` – The rate limiter implementation.
- `DistributedKeyValueStore` – Interface representing the provided distributed counter API.
- `DistributedHighThroughputRateLimiterTest` – Unit tests that exercise the limiter using an
  in-memory fake store and controllable clocks.

## Algorithm Classification

The limiter follows the **fixed window counter** strategy described in ByteByteGo's article
"A Guide to Rate Limiting Strategies" (September 4, 2025). Each minute is treated as a
discrete bucket keyed by the caller identifier and the window start timestamp. Requests are
counted within the active bucket and the aggregate resets automatically when the window
expires from the distributed store. This matches the article's definition: the implementation
provides coarse but predictable enforcement with bounded storage, while tolerating edge
effects where callers might briefly exceed their limit at window boundaries. That trade-off
aligns with the project requirements, which allow clients to make at least their configured
limit and occasionally a little more.

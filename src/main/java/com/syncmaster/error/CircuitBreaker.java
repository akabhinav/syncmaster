package com.syncmaster.error;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Circuit breaker pattern implementation to prevent cascading failures.
 *
 * States:
 * - CLOSED: Normal operation, requests pass through
 * - OPEN: Too many failures, requests are rejected immediately
 * - HALF_OPEN: Testing if service has recovered
 */
@Component
public class CircuitBreaker {
    private static final Logger log = LoggerFactory.getLogger(CircuitBreaker.class);

    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    private final AtomicReference<State> state = new AtomicReference<>(State.CLOSED);
    private final AtomicInteger failureCount = new AtomicInteger(0);
    private final AtomicInteger successCount = new AtomicInteger(0);
    private final AtomicReference<Instant> lastFailureTime = new AtomicReference<>();
    private final AtomicReference<Instant> stateChangeTime = new AtomicReference<>(Instant.now());

    private final int failureThreshold;
    private final int successThreshold;
    private final Duration timeout;

    private final Counter openCounter;
    private final Counter halfOpenCounter;
    private final Counter rejectedCounter;

    public CircuitBreaker(MeterRegistry meterRegistry) {
        this(5, 2, Duration.ofSeconds(60), meterRegistry);
    }

    public CircuitBreaker(
        int failureThreshold,
        int successThreshold,
        Duration timeout,
        MeterRegistry meterRegistry
    ) {
        this.failureThreshold = failureThreshold;
        this.successThreshold = successThreshold;
        this.timeout = timeout;

        this.openCounter = Counter.builder("syncmaster.circuit_breaker.open")
            .description("Number of times circuit breaker opened")
            .register(meterRegistry);
        this.halfOpenCounter = Counter.builder("syncmaster.circuit_breaker.half_open")
            .description("Number of times circuit breaker entered half-open state")
            .register(meterRegistry);
        this.rejectedCounter = Counter.builder("syncmaster.circuit_breaker.rejected")
            .description("Number of requests rejected by circuit breaker")
            .register(meterRegistry);

        Gauge.builder("syncmaster.circuit_breaker.state", this, cb -> cb.getState().ordinal())
            .description("Current state of circuit breaker (0=CLOSED, 1=OPEN, 2=HALF_OPEN)")
            .register(meterRegistry);
        Gauge.builder("syncmaster.circuit_breaker.failure_count", failureCount, AtomicInteger::get)
            .description("Current failure count")
            .register(meterRegistry);
    }

    /**
     * Execute an operation through the circuit breaker.
     *
     * @param operation The operation to execute
     * @param <T> The return type
     * @return The result of the operation
     * @throws Exception if the operation fails or circuit is open
     */
    public <T> T execute(Callable<T> operation) throws Exception {
        State currentState = state.get();

        if (currentState == State.OPEN) {
            if (shouldAttemptReset()) {
                transitionToHalfOpen();
            } else {
                rejectedCounter.increment();
                throw new CircuitBreakerOpenException(
                    "Circuit breaker is OPEN. Service temporarily unavailable."
                );
            }
        }

        try {
            T result = operation.call();
            onSuccess();
            return result;
        } catch (Exception e) {
            onFailure();
            throw e;
        }
    }

    private void onSuccess() {
        State currentState = state.get();

        if (currentState == State.HALF_OPEN) {
            int successes = successCount.incrementAndGet();
            log.debug("Circuit breaker success in HALF_OPEN state: {}/{}", successes, successThreshold);

            if (successes >= successThreshold) {
                transitionToClosed();
            }
        } else if (currentState == State.CLOSED) {
            // Reset failure count on success
            failureCount.set(0);
        }
    }

    private void onFailure() {
        lastFailureTime.set(Instant.now());
        State currentState = state.get();

        if (currentState == State.HALF_OPEN) {
            transitionToOpen();
        } else if (currentState == State.CLOSED) {
            int failures = failureCount.incrementAndGet();
            log.warn("Circuit breaker failure count: {}/{}", failures, failureThreshold);

            if (failures >= failureThreshold) {
                transitionToOpen();
            }
        }
    }

    private boolean shouldAttemptReset() {
        Instant lastChange = stateChangeTime.get();
        return lastChange != null &&
            Duration.between(lastChange, Instant.now()).compareTo(timeout) >= 0;
    }

    private void transitionToOpen() {
        if (state.compareAndSet(State.CLOSED, State.OPEN) ||
            state.compareAndSet(State.HALF_OPEN, State.OPEN)) {
            stateChangeTime.set(Instant.now());
            openCounter.increment();
            log.warn("Circuit breaker transitioned to OPEN state");
        }
    }

    private void transitionToHalfOpen() {
        if (state.compareAndSet(State.OPEN, State.HALF_OPEN)) {
            stateChangeTime.set(Instant.now());
            successCount.set(0);
            halfOpenCounter.increment();
            log.info("Circuit breaker transitioned to HALF_OPEN state");
        }
    }

    private void transitionToClosed() {
        if (state.compareAndSet(State.HALF_OPEN, State.CLOSED)) {
            stateChangeTime.set(Instant.now());
            failureCount.set(0);
            successCount.set(0);
            log.info("Circuit breaker transitioned to CLOSED state");
        }
    }

    public State getState() {
        return state.get();
    }

    public int getFailureCount() {
        return failureCount.get();
    }

    public void reset() {
        state.set(State.CLOSED);
        failureCount.set(0);
        successCount.set(0);
        stateChangeTime.set(Instant.now());
        log.info("Circuit breaker manually reset to CLOSED state");
    }

    public static class CircuitBreakerOpenException extends RuntimeException {
        public CircuitBreakerOpenException(String message) {
            super(message);
        }
    }
}

package com.syncmaster.error;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.function.Predicate;

/**
 * Manages retry logic with exponential backoff.
 *
 * Requirements met:
 * - Exponential backoff strategy ✓
 * - Configurable retry count (0-10) ✓
 * - Error classification (transient vs permanent) ✓
 * - Metrics integration ✓
 */
@Service
public class RetryManager {
    private static final Logger log = LoggerFactory.getLogger(RetryManager.class);

    private final ErrorClassifier errorClassifier;
    private final Counter retryCounter;
    private final Counter successAfterRetryCounter;
    private final Counter exhaustedRetriesCounter;
    private final Timer retryTimer;

    public RetryManager(ErrorClassifier errorClassifier, MeterRegistry meterRegistry) {
        this.errorClassifier = errorClassifier;
        this.retryCounter = Counter.builder("syncmaster.retry.attempts")
            .description("Number of retry attempts")
            .register(meterRegistry);
        this.successAfterRetryCounter = Counter.builder("syncmaster.retry.success")
            .description("Number of successful operations after retry")
            .register(meterRegistry);
        this.exhaustedRetriesCounter = Counter.builder("syncmaster.retry.exhausted")
            .description("Number of operations that exhausted all retries")
            .register(meterRegistry);
        this.retryTimer = Timer.builder("syncmaster.retry.duration")
            .description("Duration of retry operations")
            .register(meterRegistry);
    }

    /**
     * Execute an operation with retry logic.
     *
     * @param operation The operation to execute
     * @param policy The retry policy to use
     * @param <T> The return type
     * @return The result of the operation
     * @throws Exception if all retries are exhausted
     */
    public <T> T executeWithRetry(Callable<T> operation, RetryPolicy policy) throws Exception {
        return executeWithRetry(operation, policy, null);
    }

    /**
     * Execute an operation with retry logic and custom retry condition.
     *
     * @param operation The operation to execute
     * @param policy The retry policy to use
     * @param retryCondition Custom condition to determine if retry should occur
     * @param <T> The return type
     * @return The result of the operation
     * @throws Exception if all retries are exhausted
     */
    public <T> T executeWithRetry(
        Callable<T> operation,
        RetryPolicy policy,
        Predicate<Throwable> retryCondition
    ) throws Exception {
        return retryTimer.recordCallable(() -> {
            Exception lastException = null;
            int attempt = 0;

            while (attempt <= policy.maxRetries()) {
                try {
                    T result = operation.call();
                    if (attempt > 0) {
                        successAfterRetryCounter.increment();
                        log.info("Operation succeeded after {} retry attempts", attempt);
                    }
                    return result;
                } catch (Exception e) {
                    lastException = e;
                    ErrorType errorType = errorClassifier.classify(e);

                    boolean shouldRetry = shouldRetry(e, errorType, attempt, policy, retryCondition);

                    if (!shouldRetry || attempt >= policy.maxRetries()) {
                        exhaustedRetriesCounter.increment();
                        log.error("Operation failed after {} attempts. Error type: {}",
                            attempt + 1, errorType, e);
                        throw e;
                    }

                    attempt++;
                    retryCounter.increment();

                    Duration delay = calculateDelay(attempt, policy);
                    log.warn("Operation failed (attempt {}/{}). Error type: {}. Retrying in {}ms",
                        attempt, policy.maxRetries(), errorType, delay.toMillis(), e);

                    Thread.sleep(delay.toMillis());
                }
            }

            throw lastException;
        });
    }

    /**
     * Determine if an operation should be retried.
     */
    private boolean shouldRetry(
        Exception exception,
        ErrorType errorType,
        int attempt,
        RetryPolicy policy,
        Predicate<Throwable> customCondition
    ) {
        // If custom condition is provided, use it
        if (customCondition != null) {
            return customCondition.test(exception);
        }

        // Check if we've exhausted retries
        if (attempt >= policy.maxRetries()) {
            return false;
        }

        // If policy says only retry transient errors
        if (policy.retryOnTransientOnly()) {
            return errorType == ErrorType.TRANSIENT;
        }

        // Don't retry permanent errors
        return errorType != ErrorType.PERMANENT;
    }

    /**
     * Calculate delay for the next retry using exponential backoff.
     */
    private Duration calculateDelay(int attempt, RetryPolicy policy) {
        long delayMillis = (long) (policy.initialDelay().toMillis()
            * Math.pow(policy.backoffMultiplier(), attempt - 1));

        // Cap at max delay
        long maxDelayMillis = policy.maxDelay().toMillis();
        if (delayMillis > maxDelayMillis) {
            delayMillis = maxDelayMillis;
        }

        // Add jitter to avoid thundering herd (±10%)
        double jitter = 0.9 + (Math.random() * 0.2);
        delayMillis = (long) (delayMillis * jitter);

        return Duration.ofMillis(delayMillis);
    }

    /**
     * Execute operation with default retry policy.
     */
    public <T> T executeWithRetry(Callable<T> operation) throws Exception {
        return executeWithRetry(operation, RetryPolicy.defaults());
    }
}

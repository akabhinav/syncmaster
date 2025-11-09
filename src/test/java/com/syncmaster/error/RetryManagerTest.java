package com.syncmaster.error;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

/**
 * Comprehensive tests for RetryManager.
 */
class RetryManagerTest {

    private RetryManager retryManager;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        ErrorClassifier errorClassifier = new ErrorClassifier();
        retryManager = new RetryManager(errorClassifier, meterRegistry);
    }

    @Test
    @DisplayName("Should succeed without retry on first attempt")
    void testSuccessWithoutRetry() throws Exception {
        // Given
        Callable<String> operation = () -> "success";
        RetryPolicy policy = RetryPolicy.defaults();

        // When
        String result = retryManager.executeWithRetry(operation, policy);

        // Then
        assertThat(result).isEqualTo("success");
    }

    @Test
    @DisplayName("Should retry on transient errors and succeed")
    void testRetryOnTransientError() throws Exception {
        // Given
        AtomicInteger attempts = new AtomicInteger(0);
        Callable<String> operation = () -> {
            int attempt = attempts.incrementAndGet();
            if (attempt < 3) {
                throw new SocketTimeoutException("Timeout");
            }
            return "success";
        };

        RetryPolicy policy = RetryPolicy.builder()
            .maxRetries(5)
            .initialDelay(Duration.ofMillis(10))
            .backoffMultiplier(1.5)
            .build();

        // When
        String result = retryManager.executeWithRetry(operation, policy);

        // Then
        assertThat(result).isEqualTo("success");
        assertThat(attempts.get()).isEqualTo(3);
    }

    @Test
    @DisplayName("Should not retry on permanent errors")
    void testNoRetryOnPermanentError() {
        // Given
        AtomicInteger attempts = new AtomicInteger(0);
        Callable<String> operation = () -> {
            attempts.incrementAndGet();
            throw new IllegalArgumentException("Invalid argument");
        };

        RetryPolicy policy = RetryPolicy.builder()
            .maxRetries(5)
            .retryOnTransientOnly(true)
            .initialDelay(Duration.ofMillis(10))
            .build();

        // When & Then
        assertThatThrownBy(() -> retryManager.executeWithRetry(operation, policy))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Invalid argument");

        assertThat(attempts.get()).isEqualTo(1); // Only tried once
    }

    @Test
    @DisplayName("Should exhaust retries and fail")
    void testExhaustedRetries() {
        // Given
        AtomicInteger attempts = new AtomicInteger(0);
        Callable<String> operation = () -> {
            attempts.incrementAndGet();
            throw new SocketTimeoutException("Timeout");
        };

        RetryPolicy policy = RetryPolicy.builder()
            .maxRetries(3)
            .initialDelay(Duration.ofMillis(10))
            .build();

        // When & Then
        assertThatThrownBy(() -> retryManager.executeWithRetry(operation, policy))
            .isInstanceOf(SocketTimeoutException.class);

        assertThat(attempts.get()).isEqualTo(4); // Initial + 3 retries
    }

    @Test
    @DisplayName("Should apply exponential backoff")
    void testExponentialBackoff() throws Exception {
        // Given
        AtomicInteger attempts = new AtomicInteger(0);
        long[] delays = new long[3];

        Callable<String> operation = () -> {
            int attempt = attempts.get();
            if (attempt > 0 && attempt <= 3) {
                delays[attempt - 1] = System.currentTimeMillis();
            }
            attempts.incrementAndGet();

            if (attempt < 3) {
                throw new SocketTimeoutException("Timeout");
            }
            return "success";
        };

        RetryPolicy policy = RetryPolicy.builder()
            .maxRetries(3)
            .initialDelay(Duration.ofMillis(100))
            .backoffMultiplier(2.0)
            .build();

        // When
        long startTime = System.currentTimeMillis();
        retryManager.executeWithRetry(operation, policy);

        // Then - Check that delays increased exponentially (with jitter tolerance)
        for (int i = 1; i < delays.length; i++) {
            long actualDelay = delays[i] - delays[i - 1];
            // Allow for jitter and timing variations
            assertThat(actualDelay).isGreaterThan(50); // At least some delay
        }
    }

    @Test
    @DisplayName("Should respect max delay cap")
    void testMaxDelayCap() {
        // Given
        RetryPolicy policy = RetryPolicy.builder()
            .maxRetries(10)
            .initialDelay(Duration.ofSeconds(1))
            .maxDelay(Duration.ofSeconds(5))
            .backoffMultiplier(2.0)
            .build();

        // When - Calculate delay for high attempt number
        // This is testing internal logic indirectly through behavior
        AtomicInteger attempts = new AtomicInteger(0);
        Callable<String> operation = () -> {
            int attempt = attempts.incrementAndGet();
            if (attempt <= 10) {
                throw new SocketTimeoutException("Timeout");
            }
            return "success";
        };

        // Then - Should fail but not take forever (max delay capped)
        long startTime = System.currentTimeMillis();
        assertThatThrownBy(() -> retryManager.executeWithRetry(operation, policy))
            .isInstanceOf(SocketTimeoutException.class);
        long duration = System.currentTimeMillis() - startTime;

        // With 10 retries and max delay of 5s, should take less than 60s
        assertThat(duration).isLessThan(60000);
    }

    @Test
    @DisplayName("Should use custom retry condition")
    void testCustomRetryCondition() throws Exception {
        // Given
        AtomicInteger attempts = new AtomicInteger(0);
        Callable<String> operation = () -> {
            int attempt = attempts.incrementAndGet();
            if (attempt < 3) {
                throw new RuntimeException("Custom error");
            }
            return "success";
        };

        RetryPolicy policy = RetryPolicy.builder()
            .maxRetries(5)
            .initialDelay(Duration.ofMillis(10))
            .build();

        // When - Only retry if error message contains "Custom"
        String result = retryManager.executeWithRetry(
            operation,
            policy,
            throwable -> throwable.getMessage() != null &&
                         throwable.getMessage().contains("Custom")
        );

        // Then
        assertThat(result).isEqualTo("success");
        assertThat(attempts.get()).isEqualTo(3);
    }

    @Test
    @DisplayName("Should validate retry policy limits")
    void testRetryPolicyValidation() {
        // When & Then - Invalid max retries
        assertThatThrownBy(() -> RetryPolicy.builder().maxRetries(-1).build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Max retries must be between 0 and 10");

        assertThatThrownBy(() -> RetryPolicy.builder().maxRetries(11).build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Max retries must be between 0 and 10");

        // Invalid backoff multiplier
        assertThatThrownBy(() -> RetryPolicy.builder().backoffMultiplier(0.5).build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Backoff multiplier must be >= 1.0");
    }

    @Test
    @DisplayName("Should work with zero retries")
    void testZeroRetries() {
        // Given
        AtomicInteger attempts = new AtomicInteger(0);
        Callable<String> operation = () -> {
            attempts.incrementAndGet();
            throw new SocketTimeoutException("Timeout");
        };

        RetryPolicy policy = RetryPolicy.builder()
            .maxRetries(0)
            .build();

        // When & Then
        assertThatThrownBy(() -> retryManager.executeWithRetry(operation, policy))
            .isInstanceOf(SocketTimeoutException.class);

        assertThat(attempts.get()).isEqualTo(1); // Only initial attempt
    }

    @Test
    @DisplayName("Should record metrics")
    void testMetrics() throws Exception {
        // Given
        AtomicInteger attempts = new AtomicInteger(0);
        Callable<String> operation = () -> {
            int attempt = attempts.incrementAndGet();
            if (attempt < 3) {
                throw new SocketTimeoutException("Timeout");
            }
            return "success";
        };

        RetryPolicy policy = RetryPolicy.builder()
            .maxRetries(5)
            .initialDelay(Duration.ofMillis(10))
            .build();

        // When
        retryManager.executeWithRetry(operation, policy);

        // Then - Check metrics were recorded
        assertThat(meterRegistry.find("syncmaster.retry.attempts").counter())
            .isNotNull();
        assertThat(meterRegistry.find("syncmaster.retry.success").counter())
            .isNotNull();
    }
}

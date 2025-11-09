package com.syncmaster.error;

import com.syncmaster.error.CircuitBreaker.CircuitBreakerOpenException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Comprehensive tests for CircuitBreaker.
 */
class CircuitBreakerTest {

    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
    }

    @Test
    @DisplayName("Should start in CLOSED state")
    void testInitialState() {
        // Given
        CircuitBreaker circuitBreaker = new CircuitBreaker(meterRegistry);

        // Then
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(circuitBreaker.getFailureCount()).isZero();
    }

    @Test
    @DisplayName("Should allow operations in CLOSED state")
    void testOperationInClosedState() throws Exception {
        // Given
        CircuitBreaker circuitBreaker = new CircuitBreaker(meterRegistry);
        Callable<String> operation = () -> "success";

        // When
        String result = circuitBreaker.execute(operation);

        // Then
        assertThat(result).isEqualTo("success");
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    @DisplayName("Should transition to OPEN after threshold failures")
    void testTransitionToOpen() {
        // Given
        CircuitBreaker circuitBreaker = new CircuitBreaker(
            3, // failureThreshold
            2, // successThreshold
            Duration.ofSeconds(1),
            meterRegistry
        );

        Callable<String> failingOperation = () -> {
            throw new RuntimeException("Operation failed");
        };

        // When - Exceed failure threshold
        for (int i = 0; i < 3; i++) {
            try {
                circuitBreaker.execute(failingOperation);
            } catch (Exception e) {
                // Expected
            }
        }

        // Then
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    @Test
    @DisplayName("Should reject requests in OPEN state")
    void testRejectInOpenState() {
        // Given
        CircuitBreaker circuitBreaker = new CircuitBreaker(
            2, 2, Duration.ofSeconds(1), meterRegistry
        );

        // Trigger OPEN state
        Callable<String> failingOperation = () -> {
            throw new RuntimeException("Operation failed");
        };

        for (int i = 0; i < 2; i++) {
            try {
                circuitBreaker.execute(failingOperation);
            } catch (Exception e) {
                // Expected
            }
        }

        // When & Then
        Callable<String> operation = () -> "success";
        assertThatThrownBy(() -> circuitBreaker.execute(operation))
            .isInstanceOf(CircuitBreakerOpenException.class)
            .hasMessageContaining("Circuit breaker is OPEN");
    }

    @Test
    @DisplayName("Should transition to HALF_OPEN after timeout")
    void testTransitionToHalfOpen() throws Exception {
        // Given
        CircuitBreaker circuitBreaker = new CircuitBreaker(
            2, 2, Duration.ofMillis(500), meterRegistry
        );

        // Trigger OPEN state
        Callable<String> failingOperation = () -> {
            throw new RuntimeException("Operation failed");
        };

        for (int i = 0; i < 2; i++) {
            try {
                circuitBreaker.execute(failingOperation);
            } catch (Exception e) {
                // Expected
            }
        }

        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        // When - Wait for timeout
        Thread.sleep(600);

        // Then - Next operation should transition to HALF_OPEN
        Callable<String> successOperation = () -> "success";
        circuitBreaker.execute(successOperation);

        assertThat(circuitBreaker.getState()).isIn(
            CircuitBreaker.State.HALF_OPEN,
            CircuitBreaker.State.CLOSED // Might transition immediately
        );
    }

    @Test
    @DisplayName("Should transition to CLOSED after successful operations in HALF_OPEN")
    void testTransitionToClosed() throws Exception {
        // Given
        CircuitBreaker circuitBreaker = new CircuitBreaker(
            2, 2, Duration.ofMillis(500), meterRegistry
        );

        // Trigger OPEN state
        Callable<String> failingOperation = () -> {
            throw new RuntimeException("Operation failed");
        };

        for (int i = 0; i < 2; i++) {
            try {
                circuitBreaker.execute(failingOperation);
            } catch (Exception e) {
                // Expected
            }
        }

        // Wait for timeout
        Thread.sleep(600);

        // When - Execute successful operations
        Callable<String> successOperation = () -> "success";
        circuitBreaker.execute(successOperation);
        circuitBreaker.execute(successOperation);

        // Then
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(circuitBreaker.getFailureCount()).isZero();
    }

    @Test
    @DisplayName("Should reset failure count on success in CLOSED state")
    void testResetFailureCountOnSuccess() throws Exception {
        // Given
        CircuitBreaker circuitBreaker = new CircuitBreaker(
            5, 2, Duration.ofSeconds(1), meterRegistry
        );

        // When - Mix of failures and success
        Callable<String> failingOperation = () -> {
            throw new RuntimeException("Operation failed");
        };
        Callable<String> successOperation = () -> "success";

        try {
            circuitBreaker.execute(failingOperation);
        } catch (Exception e) {
            // Expected
        }
        try {
            circuitBreaker.execute(failingOperation);
        } catch (Exception e) {
            // Expected
        }

        assertThat(circuitBreaker.getFailureCount()).isEqualTo(2);

        circuitBreaker.execute(successOperation);

        // Then - Failure count should be reset
        assertThat(circuitBreaker.getFailureCount()).isZero();
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    @DisplayName("Should manually reset circuit breaker")
    void testManualReset() {
        // Given
        CircuitBreaker circuitBreaker = new CircuitBreaker(
            2, 2, Duration.ofSeconds(1), meterRegistry
        );

        // Trigger OPEN state
        Callable<String> failingOperation = () -> {
            throw new RuntimeException("Operation failed");
        };

        for (int i = 0; i < 2; i++) {
            try {
                circuitBreaker.execute(failingOperation);
            } catch (Exception e) {
                // Expected
            }
        }

        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        // When
        circuitBreaker.reset();

        // Then
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(circuitBreaker.getFailureCount()).isZero();
    }

    @Test
    @DisplayName("Should fail back to OPEN on failure in HALF_OPEN state")
    void testFailInHalfOpen() throws Exception {
        // Given
        CircuitBreaker circuitBreaker = new CircuitBreaker(
            2, 2, Duration.ofMillis(500), meterRegistry
        );

        // Trigger OPEN state
        Callable<String> failingOperation = () -> {
            throw new RuntimeException("Operation failed");
        };

        for (int i = 0; i < 2; i++) {
            try {
                circuitBreaker.execute(failingOperation);
            } catch (Exception e) {
                // Expected
            }
        }

        // Wait for timeout to allow HALF_OPEN
        Thread.sleep(600);

        // When - Fail in HALF_OPEN state
        try {
            circuitBreaker.execute(failingOperation);
        } catch (Exception e) {
            // Expected - This triggers HALF_OPEN first
        }

        try {
            circuitBreaker.execute(failingOperation);
        } catch (Exception e) {
            // Expected - This should fail in HALF_OPEN and go back to OPEN
        }

        // Then - Should be back to OPEN
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    @Test
    @DisplayName("Should record metrics")
    void testMetrics() {
        // Given
        CircuitBreaker circuitBreaker = new CircuitBreaker(
            2, 2, Duration.ofSeconds(1), meterRegistry
        );

        // When - Trigger OPEN state
        Callable<String> failingOperation = () -> {
            throw new RuntimeException("Operation failed");
        };

        for (int i = 0; i < 2; i++) {
            try {
                circuitBreaker.execute(failingOperation);
            } catch (Exception e) {
                // Expected
            }
        }

        // Then - Check metrics
        assertThat(meterRegistry.find("syncmaster.circuit_breaker.state").gauge())
            .isNotNull();
        assertThat(meterRegistry.find("syncmaster.circuit_breaker.open").counter())
            .isNotNull();
    }
}

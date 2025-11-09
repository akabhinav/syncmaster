package com.syncmaster.error;

import java.time.Duration;

/**
 * Configuration for retry behavior.
 */
public record RetryPolicy(
    int maxRetries,
    Duration initialDelay,
    Duration maxDelay,
    double backoffMultiplier,
    boolean retryOnTransientOnly
) {
    public RetryPolicy {
        if (maxRetries < 0 || maxRetries > 10) {
            throw new IllegalArgumentException("Max retries must be between 0 and 10");
        }
        if (backoffMultiplier < 1.0) {
            throw new IllegalArgumentException("Backoff multiplier must be >= 1.0");
        }
    }

    public static RetryPolicy defaults() {
        return new RetryPolicy(
            3,
            Duration.ofSeconds(1),
            Duration.ofMinutes(5),
            2.0,
            true
        );
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private int maxRetries = 3;
        private Duration initialDelay = Duration.ofSeconds(1);
        private Duration maxDelay = Duration.ofMinutes(5);
        private double backoffMultiplier = 2.0;
        private boolean retryOnTransientOnly = true;

        public Builder maxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
            return this;
        }

        public Builder initialDelay(Duration initialDelay) {
            this.initialDelay = initialDelay;
            return this;
        }

        public Builder maxDelay(Duration maxDelay) {
            this.maxDelay = maxDelay;
            return this;
        }

        public Builder backoffMultiplier(double backoffMultiplier) {
            this.backoffMultiplier = backoffMultiplier;
            return this;
        }

        public Builder retryOnTransientOnly(boolean retryOnTransientOnly) {
            this.retryOnTransientOnly = retryOnTransientOnly;
            return this;
        }

        public RetryPolicy build() {
            return new RetryPolicy(
                maxRetries, initialDelay, maxDelay,
                backoffMultiplier, retryOnTransientOnly
            );
        }
    }
}

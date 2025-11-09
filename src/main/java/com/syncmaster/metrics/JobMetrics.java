package com.syncmaster.metrics;

import java.time.Duration;
import java.time.Instant;

/**
 * Metrics snapshot for a job execution.
 */
public record JobMetrics(
    String jobId,
    Instant startTime,
    Instant endTime,
    long recordsProcessed,
    long recordsFailed,
    long bytesProcessed,
    int errorCount,
    Duration duration,
    double recordsPerSecond
) {
    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String jobId;
        private Instant startTime;
        private Instant endTime;
        private long recordsProcessed;
        private long recordsFailed;
        private long bytesProcessed;
        private int errorCount;

        public Builder jobId(String jobId) {
            this.jobId = jobId;
            return this;
        }

        public Builder startTime(Instant startTime) {
            this.startTime = startTime;
            return this;
        }

        public Builder endTime(Instant endTime) {
            this.endTime = endTime;
            return this;
        }

        public Builder recordsProcessed(long recordsProcessed) {
            this.recordsProcessed = recordsProcessed;
            return this;
        }

        public Builder recordsFailed(long recordsFailed) {
            this.recordsFailed = recordsFailed;
            return this;
        }

        public Builder bytesProcessed(long bytesProcessed) {
            this.bytesProcessed = bytesProcessed;
            return this;
        }

        public Builder errorCount(int errorCount) {
            this.errorCount = errorCount;
            return this;
        }

        public JobMetrics build() {
            Duration duration = Duration.between(startTime, endTime);
            double recordsPerSecond = duration.getSeconds() > 0 ?
                (double) recordsProcessed / duration.getSeconds() : 0;

            return new JobMetrics(
                jobId, startTime, endTime,
                recordsProcessed, recordsFailed, bytesProcessed,
                errorCount, duration, recordsPerSecond
            );
        }
    }
}

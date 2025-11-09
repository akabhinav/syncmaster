package com.syncmaster.engine;

import java.time.Duration;
import java.time.Instant;

/**
 * Result of a job execution
 */
public record JobResult<T>(
    String jobId,
    JobStatus status,
    T result,
    Throwable error,
    Instant startTime,
    Instant endTime,
    Duration duration
) {
    public boolean isSuccess() {
        return status == JobStatus.COMPLETED && error == null;
    }

    public boolean isFailed() {
        return status == JobStatus.FAILED || error != null;
    }

    public static <T> JobResult<T> success(String jobId, T result, Instant startTime, Instant endTime) {
        return new JobResult<>(
            jobId,
            JobStatus.COMPLETED,
            result,
            null,
            startTime,
            endTime,
            Duration.between(startTime, endTime)
        );
    }

    public static <T> JobResult<T> failure(String jobId, Throwable error, Instant startTime, Instant endTime) {
        return new JobResult<>(
            jobId,
            JobStatus.FAILED,
            null,
            error,
            startTime,
            endTime,
            Duration.between(startTime, endTime)
        );
    }
}

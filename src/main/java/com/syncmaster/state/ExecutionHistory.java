package com.syncmaster.state;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Represents a single execution history entry for a job.
 */
public record ExecutionHistory(
    @JsonProperty("executionId") String executionId,
    @JsonProperty("jobId") String jobId,
    @JsonProperty("startTime") Instant startTime,
    @JsonProperty("endTime") Instant endTime,
    @JsonProperty("state") JobState state,
    @JsonProperty("recordsProcessed") long recordsProcessed,
    @JsonProperty("errorMessage") String errorMessage,
    @JsonProperty("metadata") Map<String, Object> metadata
) implements Serializable {

    @JsonCreator
    public ExecutionHistory {
        Objects.requireNonNull(executionId, "Execution ID cannot be null");
        Objects.requireNonNull(jobId, "Job ID cannot be null");
        Objects.requireNonNull(startTime, "Start time cannot be null");
        Objects.requireNonNull(state, "State cannot be null");

        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }

    public Duration getDuration() {
        if (endTime == null) {
            return Duration.between(startTime, Instant.now());
        }
        return Duration.between(startTime, endTime);
    }

    public boolean isComplete() {
        return state == JobState.COMPLETED ||
               state == JobState.FAILED ||
               state == JobState.CANCELLED;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String executionId;
        private String jobId;
        private Instant startTime = Instant.now();
        private Instant endTime;
        private JobState state = JobState.PENDING;
        private long recordsProcessed = 0L;
        private String errorMessage;
        private Map<String, Object> metadata = Map.of();

        public Builder executionId(String executionId) {
            this.executionId = executionId;
            return this;
        }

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

        public Builder state(JobState state) {
            this.state = state;
            return this;
        }

        public Builder recordsProcessed(long recordsProcessed) {
            this.recordsProcessed = recordsProcessed;
            return this;
        }

        public Builder errorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
            return this;
        }

        public Builder metadata(Map<String, Object> metadata) {
            this.metadata = metadata;
            return this;
        }

        public ExecutionHistory build() {
            return new ExecutionHistory(
                executionId, jobId, startTime, endTime,
                state, recordsProcessed, errorMessage, metadata
            );
        }
    }
}

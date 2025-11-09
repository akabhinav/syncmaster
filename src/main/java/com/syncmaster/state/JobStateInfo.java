package com.syncmaster.state;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.time.Instant;
import java.util.*;

/**
 * Complete state information for a job including current state and execution history.
 */
public record JobStateInfo(
    @JsonProperty("jobId") String jobId,
    @JsonProperty("currentState") JobState currentState,
    @JsonProperty("lastStateChange") Instant lastStateChange,
    @JsonProperty("currentExecutionId") String currentExecutionId,
    @JsonProperty("executionHistory") List<ExecutionHistory> executionHistory,
    @JsonProperty("metadata") Map<String, Object> metadata
) implements Serializable {

    @JsonCreator
    public JobStateInfo {
        Objects.requireNonNull(jobId, "Job ID cannot be null");
        Objects.requireNonNull(currentState, "Current state cannot be null");
        Objects.requireNonNull(lastStateChange, "Last state change cannot be null");

        executionHistory = executionHistory == null ?
            List.of() : List.copyOf(executionHistory);
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }

    public JobStateInfo withState(JobState newState) {
        return new JobStateInfo(
            jobId, newState, Instant.now(),
            currentExecutionId, executionHistory, metadata
        );
    }

    public JobStateInfo withExecutionHistory(ExecutionHistory history) {
        List<ExecutionHistory> updatedHistory = new ArrayList<>(executionHistory);
        updatedHistory.add(history);

        // Keep only last 100 entries
        if (updatedHistory.size() > 100) {
            updatedHistory = updatedHistory.subList(
                updatedHistory.size() - 100,
                updatedHistory.size()
            );
        }

        return new JobStateInfo(
            jobId, currentState, lastStateChange,
            currentExecutionId, updatedHistory, metadata
        );
    }

    public Optional<ExecutionHistory> getLastExecution() {
        if (executionHistory.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(executionHistory.get(executionHistory.size() - 1));
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String jobId;
        private JobState currentState = JobState.PENDING;
        private Instant lastStateChange = Instant.now();
        private String currentExecutionId;
        private List<ExecutionHistory> executionHistory = new ArrayList<>();
        private Map<String, Object> metadata = new HashMap<>();

        public Builder jobId(String jobId) {
            this.jobId = jobId;
            return this;
        }

        public Builder currentState(JobState currentState) {
            this.currentState = currentState;
            return this;
        }

        public Builder lastStateChange(Instant lastStateChange) {
            this.lastStateChange = lastStateChange;
            return this;
        }

        public Builder currentExecutionId(String currentExecutionId) {
            this.currentExecutionId = currentExecutionId;
            return this;
        }

        public Builder executionHistory(List<ExecutionHistory> executionHistory) {
            this.executionHistory = new ArrayList<>(executionHistory);
            return this;
        }

        public Builder addExecutionHistory(ExecutionHistory history) {
            this.executionHistory.add(history);
            return this;
        }

        public Builder metadata(Map<String, Object> metadata) {
            this.metadata = new HashMap<>(metadata);
            return this;
        }

        public JobStateInfo build() {
            return new JobStateInfo(
                jobId, currentState, lastStateChange,
                currentExecutionId, executionHistory, metadata
            );
        }
    }
}

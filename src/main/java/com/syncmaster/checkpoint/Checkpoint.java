package com.syncmaster.checkpoint;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable checkpoint data structure for tracking job progress.
 *
 * Stores:
 * - Last processed timestamp
 * - Last processed ID
 * - Records processed count
 * - Arbitrary state data
 */
public record Checkpoint(
    @JsonProperty("jobId") String jobId,
    @JsonProperty("lastTimestamp") Instant lastTimestamp,
    @JsonProperty("lastId") String lastId,
    @JsonProperty("recordsProcessed") long recordsProcessed,
    @JsonProperty("state") Map<String, Object> state,
    @JsonProperty("checkpointTime") Instant checkpointTime,
    @JsonProperty("version") long version
) implements Serializable {

    @JsonCreator
    public Checkpoint {
        Objects.requireNonNull(jobId, "Job ID cannot be null");
        Objects.requireNonNull(checkpointTime, "Checkpoint time cannot be null");

        // Defensive copy for immutability
        state = state == null ? Map.of() : Map.copyOf(state);
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Create a new checkpoint with updated records count
     */
    public Checkpoint withRecordsProcessed(long count) {
        return new Checkpoint(
            jobId, lastTimestamp, lastId, count,
            state, Instant.now(), version + 1
        );
    }

    /**
     * Create a new checkpoint with updated position
     */
    public Checkpoint withPosition(Instant timestamp, String id) {
        return new Checkpoint(
            jobId, timestamp, id, recordsProcessed,
            state, Instant.now(), version + 1
        );
    }

    /**
     * Create a new checkpoint with updated state
     */
    public Checkpoint withState(Map<String, Object> newState) {
        return new Checkpoint(
            jobId, lastTimestamp, lastId, recordsProcessed,
            newState, Instant.now(), version + 1
        );
    }

    public static class Builder {
        private String jobId;
        private Instant lastTimestamp;
        private String lastId;
        private long recordsProcessed = 0L;
        private Map<String, Object> state = Map.of();
        private Instant checkpointTime = Instant.now();
        private long version = 1L;

        public Builder jobId(String jobId) {
            this.jobId = jobId;
            return this;
        }

        public Builder lastTimestamp(Instant lastTimestamp) {
            this.lastTimestamp = lastTimestamp;
            return this;
        }

        public Builder lastId(String lastId) {
            this.lastId = lastId;
            return this;
        }

        public Builder recordsProcessed(long recordsProcessed) {
            this.recordsProcessed = recordsProcessed;
            return this;
        }

        public Builder state(Map<String, Object> state) {
            this.state = state;
            return this;
        }

        public Builder checkpointTime(Instant checkpointTime) {
            this.checkpointTime = checkpointTime;
            return this;
        }

        public Builder version(long version) {
            this.version = version;
            return this;
        }

        public Checkpoint build() {
            return new Checkpoint(
                jobId, lastTimestamp, lastId, recordsProcessed,
                state, checkpointTime, version
            );
        }
    }
}

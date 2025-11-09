package com.syncmaster.engine;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.Callable;

/**
 * Represents a synchronization job to be executed
 */
public record SyncJob<T>(
    String id,
    String name,
    Callable<T> task,
    JobPriority priority,
    Instant submittedAt,
    String correlationId
) {
    public SyncJob {
        if (id == null) {
            id = UUID.randomUUID().toString();
        }
        if (submittedAt == null) {
            submittedAt = Instant.now();
        }
        if (priority == null) {
            priority = JobPriority.NORMAL;
        }
    }

    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    public static class Builder<T> {
        private String id;
        private String name;
        private Callable<T> task;
        private JobPriority priority = JobPriority.NORMAL;
        private Instant submittedAt = Instant.now();
        private String correlationId;

        public Builder<T> id(String id) {
            this.id = id;
            return this;
        }

        public Builder<T> name(String name) {
            this.name = name;
            return this;
        }

        public Builder<T> task(Callable<T> task) {
            this.task = task;
            return this;
        }

        public Builder<T> priority(JobPriority priority) {
            this.priority = priority;
            return this;
        }

        public Builder<T> submittedAt(Instant submittedAt) {
            this.submittedAt = submittedAt;
            return this;
        }

        public Builder<T> correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public SyncJob<T> build() {
            return new SyncJob<>(id, name, task, priority, submittedAt, correlationId);
        }
    }
}

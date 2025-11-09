package com.syncmaster.audit;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable audit event record.
 */
public record AuditEvent(
    @JsonProperty("id") String id,
    @JsonProperty("timestamp") Instant timestamp,
    @JsonProperty("correlationId") String correlationId,
    @JsonProperty("action") AuditAction action,
    @JsonProperty("level") AuditLevel level,
    @JsonProperty("actor") String actor,
    @JsonProperty("resource") String resource,
    @JsonProperty("description") String description,
    @JsonProperty("success") boolean success,
    @JsonProperty("metadata") Map<String, Object> metadata
) {
    @JsonCreator
    public AuditEvent {
        Objects.requireNonNull(id, "ID cannot be null");
        Objects.requireNonNull(timestamp, "Timestamp cannot be null");
        Objects.requireNonNull(action, "Action cannot be null");
        Objects.requireNonNull(level, "Level cannot be null");

        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String id = UUID.randomUUID().toString();
        private Instant timestamp = Instant.now();
        private String correlationId;
        private AuditAction action;
        private AuditLevel level = AuditLevel.INFO;
        private String actor;
        private String resource;
        private String description;
        private boolean success = true;
        private Map<String, Object> metadata = Map.of();

        public Builder id(String id) {
            this.id = id;
            return this;
        }

        public Builder timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder action(AuditAction action) {
            this.action = action;
            return this;
        }

        public Builder level(AuditLevel level) {
            this.level = level;
            return this;
        }

        public Builder actor(String actor) {
            this.actor = actor;
            return this;
        }

        public Builder resource(String resource) {
            this.resource = resource;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder success(boolean success) {
            this.success = success;
            return this;
        }

        public Builder metadata(Map<String, Object> metadata) {
            this.metadata = metadata;
            return this;
        }

        public AuditEvent build() {
            return new AuditEvent(
                id, timestamp, correlationId, action, level,
                actor, resource, description, success, metadata
            );
        }
    }
}

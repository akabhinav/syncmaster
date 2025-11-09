package com.syncmaster.connector.source.kafka;

import java.util.Map;
import java.util.Properties;

/**
 * Configuration for Kafka Source Connector
 */
public record KafkaSourceConfig(
    String bootstrapServers,
    String groupId,
    String[] topics,
    boolean autoCommit,
    int autoCommitIntervalMs,
    String autoOffsetReset,
    int maxPollRecords,
    long pollTimeoutMs,
    int fetchMinBytes,
    int fetchMaxWaitMs,
    int maxPartitionFetchBytes,
    int sessionTimeoutMs,
    int heartbeatIntervalMs,
    int maxPollIntervalMs,
    boolean commitSync,
    boolean pollContinuously,
    boolean ignoreErrors,
    Map<String, Object> additionalProperties
) {
    public KafkaSourceConfig {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            throw new IllegalArgumentException("Bootstrap servers cannot be null or empty");
        }
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("Group ID cannot be null or empty");
        }
        if (topics == null || topics.length == 0) {
            throw new IllegalArgumentException("Topics cannot be null or empty");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String bootstrapServers;
        private String groupId;
        private String[] topics;
        private boolean autoCommit = false;
        private int autoCommitIntervalMs = 5000;
        private String autoOffsetReset = "earliest";
        private int maxPollRecords = 500;
        private long pollTimeoutMs = 1000;
        private int fetchMinBytes = 1;
        private int fetchMaxWaitMs = 500;
        private int maxPartitionFetchBytes = 1048576; // 1MB
        private int sessionTimeoutMs = 30000;
        private int heartbeatIntervalMs = 3000;
        private int maxPollIntervalMs = 300000;
        private boolean commitSync = true;
        private boolean pollContinuously = true;
        private boolean ignoreErrors = false;
        private Map<String, Object> additionalProperties;

        public Builder bootstrapServers(String bootstrapServers) {
            this.bootstrapServers = bootstrapServers;
            return this;
        }

        public Builder groupId(String groupId) {
            this.groupId = groupId;
            return this;
        }

        public Builder topics(String... topics) {
            this.topics = topics;
            return this;
        }

        public Builder autoCommit(boolean autoCommit) {
            this.autoCommit = autoCommit;
            return this;
        }

        public Builder autoCommitIntervalMs(int autoCommitIntervalMs) {
            this.autoCommitIntervalMs = autoCommitIntervalMs;
            return this;
        }

        public Builder autoOffsetReset(String autoOffsetReset) {
            this.autoOffsetReset = autoOffsetReset;
            return this;
        }

        public Builder maxPollRecords(int maxPollRecords) {
            this.maxPollRecords = maxPollRecords;
            return this;
        }

        public Builder pollTimeoutMs(long pollTimeoutMs) {
            this.pollTimeoutMs = pollTimeoutMs;
            return this;
        }

        public Builder fetchMinBytes(int fetchMinBytes) {
            this.fetchMinBytes = fetchMinBytes;
            return this;
        }

        public Builder fetchMaxWaitMs(int fetchMaxWaitMs) {
            this.fetchMaxWaitMs = fetchMaxWaitMs;
            return this;
        }

        public Builder maxPartitionFetchBytes(int maxPartitionFetchBytes) {
            this.maxPartitionFetchBytes = maxPartitionFetchBytes;
            return this;
        }

        public Builder sessionTimeoutMs(int sessionTimeoutMs) {
            this.sessionTimeoutMs = sessionTimeoutMs;
            return this;
        }

        public Builder heartbeatIntervalMs(int heartbeatIntervalMs) {
            this.heartbeatIntervalMs = heartbeatIntervalMs;
            return this;
        }

        public Builder maxPollIntervalMs(int maxPollIntervalMs) {
            this.maxPollIntervalMs = maxPollIntervalMs;
            return this;
        }

        public Builder commitSync(boolean commitSync) {
            this.commitSync = commitSync;
            return this;
        }

        public Builder pollContinuously(boolean pollContinuously) {
            this.pollContinuously = pollContinuously;
            return this;
        }

        public Builder ignoreErrors(boolean ignoreErrors) {
            this.ignoreErrors = ignoreErrors;
            return this;
        }

        public Builder additionalProperties(Map<String, Object> additionalProperties) {
            this.additionalProperties = additionalProperties;
            return this;
        }

        public KafkaSourceConfig build() {
            return new KafkaSourceConfig(
                bootstrapServers, groupId, topics, autoCommit,
                autoCommitIntervalMs, autoOffsetReset, maxPollRecords,
                pollTimeoutMs, fetchMinBytes, fetchMaxWaitMs,
                maxPartitionFetchBytes, sessionTimeoutMs, heartbeatIntervalMs,
                maxPollIntervalMs, commitSync, pollContinuously, ignoreErrors,
                additionalProperties
            );
        }
    }
}

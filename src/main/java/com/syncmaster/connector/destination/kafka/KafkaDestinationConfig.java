package com.syncmaster.connector.destination.kafka;

import java.util.Map;

/**
 * Configuration for Kafka Destination Writer
 */
public record KafkaDestinationConfig(
    String bootstrapServers,
    String topic,
    String keyField,
    String partitionField,
    boolean exactlyOnce,
    String transactionalId,
    String acks,
    int retries,
    int batchSize,
    int lingerMs,
    long bufferMemory,
    long maxBlockMs,
    String compression,
    boolean syncSend,
    Map<String, Object> additionalProperties
) {
    public KafkaDestinationConfig {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            throw new IllegalArgumentException("Bootstrap servers cannot be null or empty");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("Topic cannot be null or empty");
        }
        if (exactlyOnce && (transactionalId == null || transactionalId.isBlank())) {
            throw new IllegalArgumentException("Transactional ID required for exactly-once semantics");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String bootstrapServers;
        private String topic;
        private String keyField;
        private String partitionField;
        private boolean exactlyOnce = false;
        private String transactionalId;
        private String acks = "1";
        private int retries = 3;
        private int batchSize = 16384;
        private int lingerMs = 10;
        private long bufferMemory = 33554432L; // 32MB
        private long maxBlockMs = 60000;
        private String compression = "snappy";
        private boolean syncSend = false;
        private Map<String, Object> additionalProperties;

        public Builder bootstrapServers(String bootstrapServers) {
            this.bootstrapServers = bootstrapServers;
            return this;
        }

        public Builder topic(String topic) {
            this.topic = topic;
            return this;
        }

        public Builder keyField(String keyField) {
            this.keyField = keyField;
            return this;
        }

        public Builder partitionField(String partitionField) {
            this.partitionField = partitionField;
            return this;
        }

        public Builder exactlyOnce(boolean exactlyOnce) {
            this.exactlyOnce = exactlyOnce;
            return this;
        }

        public Builder transactionalId(String transactionalId) {
            this.transactionalId = transactionalId;
            return this;
        }

        public Builder acks(String acks) {
            this.acks = acks;
            return this;
        }

        public Builder retries(int retries) {
            this.retries = retries;
            return this;
        }

        public Builder batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder lingerMs(int lingerMs) {
            this.lingerMs = lingerMs;
            return this;
        }

        public Builder bufferMemory(long bufferMemory) {
            this.bufferMemory = bufferMemory;
            return this;
        }

        public Builder maxBlockMs(long maxBlockMs) {
            this.maxBlockMs = maxBlockMs;
            return this;
        }

        public Builder compression(String compression) {
            this.compression = compression;
            return this;
        }

        public Builder syncSend(boolean syncSend) {
            this.syncSend = syncSend;
            return this;
        }

        public Builder additionalProperties(Map<String, Object> additionalProperties) {
            this.additionalProperties = additionalProperties;
            return this;
        }

        public KafkaDestinationConfig build() {
            return new KafkaDestinationConfig(
                bootstrapServers, topic, keyField, partitionField,
                exactlyOnce, transactionalId, acks, retries,
                batchSize, lingerMs, bufferMemory, maxBlockMs,
                compression, syncSend, additionalProperties
            );
        }
    }
}

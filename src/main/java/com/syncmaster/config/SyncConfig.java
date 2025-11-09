package com.syncmaster.config;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Map;
import java.util.Objects;

/**
 * Configuration container for SyncMaster jobs and settings.
 */
public record SyncConfig(
    @JsonProperty("id") String id,
    @JsonProperty("name") String name,
    @JsonProperty("enabled") boolean enabled,
    @JsonProperty("properties") Map<String, Object> properties,
    @JsonProperty("secrets") Map<String, String> secrets
) {
    @JsonCreator
    public SyncConfig {
        Objects.requireNonNull(id, "Config ID cannot be null");
        Objects.requireNonNull(name, "Config name cannot be null");

        properties = properties == null ? Map.of() : Map.copyOf(properties);
        secrets = secrets == null ? Map.of() : Map.copyOf(secrets);
    }

    public Object getProperty(String key) {
        return properties.get(key);
    }

    @SuppressWarnings("unchecked")
    public <T> T getProperty(String key, Class<T> type) {
        Object value = properties.get(key);
        if (value == null) {
            return null;
        }
        if (type.isInstance(value)) {
            return (T) value;
        }
        throw new ClassCastException(
            String.format("Property '%s' is not of type %s", key, type.getName())
        );
    }

    public String getSecret(String key) {
        return secrets.get(key);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String id;
        private String name;
        private boolean enabled = true;
        private Map<String, Object> properties = Map.of();
        private Map<String, String> secrets = Map.of();

        public Builder id(String id) {
            this.id = id;
            return this;
        }

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        public Builder properties(Map<String, Object> properties) {
            this.properties = properties;
            return this;
        }

        public Builder secrets(Map<String, String> secrets) {
            this.secrets = secrets;
            return this;
        }

        public SyncConfig build() {
            return new SyncConfig(id, name, enabled, properties, secrets);
        }
    }
}

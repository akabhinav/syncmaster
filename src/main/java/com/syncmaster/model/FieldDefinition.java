package com.syncmaster.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Immutable field definition in a schema
 */
public record FieldDefinition(
    @JsonProperty("name") String name,
    @JsonProperty("type") DataType type,
    @JsonProperty("nullable") boolean nullable,
    @JsonProperty("length") Integer length,
    @JsonProperty("precision") Integer precision,
    @JsonProperty("scale") Integer scale,
    @JsonProperty("defaultValue") Object defaultValue,
    @JsonProperty("description") String description
) {
    @JsonCreator
    public FieldDefinition {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Field name cannot be null or empty");
        }
        if (type == null) {
            throw new IllegalArgumentException("Field type cannot be null");
        }
    }

    /**
     * Builder for FieldDefinition
     */
    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String name;
        private DataType type = DataType.STRING;
        private boolean nullable = true;
        private Integer length;
        private Integer precision;
        private Integer scale;
        private Object defaultValue;
        private String description;

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder type(DataType type) {
            this.type = type;
            return this;
        }

        public Builder nullable(boolean nullable) {
            this.nullable = nullable;
            return this;
        }

        public Builder length(Integer length) {
            this.length = length;
            return this;
        }

        public Builder precision(Integer precision) {
            this.precision = precision;
            return this;
        }

        public Builder scale(Integer scale) {
            this.scale = scale;
            return this;
        }

        public Builder defaultValue(Object defaultValue) {
            this.defaultValue = defaultValue;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public FieldDefinition build() {
            return new FieldDefinition(
                name, type, nullable, length,
                precision, scale, defaultValue, description
            );
        }
    }
}

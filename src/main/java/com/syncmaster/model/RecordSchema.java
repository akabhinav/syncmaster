package com.syncmaster.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.*;

/**
 * Immutable schema definition for a DataRecord
 */
public record RecordSchema(
    @JsonProperty("name") String name,
    @JsonProperty("version") long version,
    @JsonProperty("fields") List<FieldDefinition> fields,
    @JsonProperty("primaryKeys") List<String> primaryKeys,
    @JsonProperty("metadata") Map<String, String> metadata
) {
    @JsonCreator
    public RecordSchema {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Schema name cannot be null or empty");
        }
        fields = fields == null ? List.of() : List.copyOf(fields);
        primaryKeys = primaryKeys == null ? List.of() : List.copyOf(primaryKeys);
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }

    /**
     * Get field definition by name
     */
    public Optional<FieldDefinition> getField(String fieldName) {
        return fields.stream()
            .filter(f -> f.name().equals(fieldName))
            .findFirst();
    }

    /**
     * Check if field exists
     */
    public boolean hasField(String fieldName) {
        return fields.stream().anyMatch(f -> f.name().equals(fieldName));
    }

    /**
     * Get all field names
     */
    public List<String> getFieldNames() {
        return fields.stream()
            .map(FieldDefinition::name)
            .toList();
    }

    /**
     * Check if this schema is compatible with another schema
     */
    public boolean isCompatibleWith(RecordSchema other) {
        if (other == null) {
            return false;
        }

        // Check if all fields in this schema exist in the other schema
        for (FieldDefinition field : this.fields) {
            Optional<FieldDefinition> otherField = other.getField(field.name());
            if (otherField.isEmpty()) {
                return false;
            }

            // Check type compatibility
            if (field.type() != otherField.get().type()) {
                return false;
            }
        }

        return true;
    }

    /**
     * Compare with another schema to find differences
     */
    public SchemaDiff diff(RecordSchema other) {
        List<String> addedFields = new ArrayList<>();
        List<String> removedFields = new ArrayList<>();
        List<String> modifiedFields = new ArrayList<>();

        // Find added and modified fields
        for (FieldDefinition field : this.fields) {
            Optional<FieldDefinition> otherField = other.getField(field.name());
            if (otherField.isEmpty()) {
                addedFields.add(field.name());
            } else if (!field.equals(otherField.get())) {
                modifiedFields.add(field.name());
            }
        }

        // Find removed fields
        for (FieldDefinition field : other.fields) {
            if (!this.hasField(field.name())) {
                removedFields.add(field.name());
            }
        }

        return new SchemaDiff(addedFields, removedFields, modifiedFields);
    }

    /**
     * Builder for RecordSchema
     */
    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String name;
        private long version = 1L;
        private List<FieldDefinition> fields = new ArrayList<>();
        private List<String> primaryKeys = new ArrayList<>();
        private Map<String, String> metadata = new HashMap<>();

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder version(long version) {
            this.version = version;
            return this;
        }

        public Builder fields(List<FieldDefinition> fields) {
            this.fields = new ArrayList<>(fields);
            return this;
        }

        public Builder field(FieldDefinition field) {
            this.fields.add(field);
            return this;
        }

        public Builder primaryKeys(List<String> primaryKeys) {
            this.primaryKeys = new ArrayList<>(primaryKeys);
            return this;
        }

        public Builder primaryKey(String primaryKey) {
            this.primaryKeys.add(primaryKey);
            return this;
        }

        public Builder metadata(Map<String, String> metadata) {
            this.metadata = new HashMap<>(metadata);
            return this;
        }

        public Builder metadata(String key, String value) {
            this.metadata.put(key, value);
            return this;
        }

        public RecordSchema build() {
            return new RecordSchema(name, version, fields, primaryKeys, metadata);
        }
    }

    /**
     * Record representing schema differences
     */
    public record SchemaDiff(
        List<String> addedFields,
        List<String> removedFields,
        List<String> modifiedFields
    ) {
        public boolean hasChanges() {
            return !addedFields.isEmpty() ||
                   !removedFields.isEmpty() ||
                   !modifiedFields.isEmpty();
        }

        public boolean isBreakingChange() {
            // Removing fields or modifying types is a breaking change
            return !removedFields.isEmpty() || !modifiedFields.isEmpty();
        }
    }
}

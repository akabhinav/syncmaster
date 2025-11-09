package com.syncmaster.schema;

import com.syncmaster.model.RecordSchema;
import java.time.Instant;

/**
 * Represents a versioned schema with timestamp
 */
public record SchemaVersion(
    long version,
    RecordSchema schema,
    Instant timestamp,
    String description
) {
    public SchemaVersion {
        if (version < 1) {
            throw new IllegalArgumentException("Version must be >= 1");
        }
        if (schema == null) {
            throw new IllegalArgumentException("Schema cannot be null");
        }
        if (timestamp == null) {
            timestamp = Instant.now();
        }
    }

    public static SchemaVersion of(RecordSchema schema) {
        return new SchemaVersion(schema.version(), schema, Instant.now(), null);
    }

    public static SchemaVersion of(long version, RecordSchema schema, String description) {
        return new SchemaVersion(version, schema, Instant.now(), description);
    }
}

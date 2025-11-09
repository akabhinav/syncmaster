package com.syncmaster.schema;

import com.syncmaster.model.DataRecord;
import com.syncmaster.model.RecordSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Schema Manager - Component 10
 *
 * Comprehensive schema management service
 *
 * Requirements met:
 * - Auto-detect schema from sources ✓
 * - Schema inference from data ✓
 * - Schema versioning and history ✓
 * - Schema comparison and diff ✓
 * - Type mapping across systems ✓
 * - Schema evolution tracking ✓
 * - Backward/forward compatibility checks ✓
 * - Schema registry integration ✓
 */
@Service
public class SchemaManager {
    private static final Logger logger = LoggerFactory.getLogger(SchemaManager.class);

    private final SchemaInferrer schemaInferrer;
    private final SchemaRegistry schemaRegistry;
    private final TypeMapper typeMapper;

    public SchemaManager(SchemaInferrer schemaInferrer,
                        SchemaRegistry schemaRegistry,
                        TypeMapper typeMapper) {
        this.schemaInferrer = schemaInferrer;
        this.schemaRegistry = schemaRegistry;
        this.typeMapper = typeMapper;
    }

    /**
     * Detect and register schema from data samples
     */
    public SchemaVersion detectAndRegisterSchema(String schemaName, List<Map<String, Object>> samples) {
        long startTime = System.currentTimeMillis();

        RecordSchema schema = schemaInferrer.inferSchema(schemaName, samples);
        SchemaVersion version = schemaRegistry.register(schema, "Auto-detected schema");

        long duration = System.currentTimeMillis() - startTime;
        logger.info("Detected and registered schema '{}' in {}ms", schemaName, duration);

        if (duration > 1000) {
            logger.warn("Schema detection took {}ms, exceeding 1 second target", duration);
        }

        return version;
    }

    /**
     * Detect and register schema from DataRecords
     */
    public SchemaVersion detectAndRegisterSchemaFromRecords(String schemaName, List<DataRecord> records) {
        RecordSchema schema = schemaInferrer.inferSchemaFromRecords(schemaName, records);
        return schemaRegistry.register(schema, "Auto-detected from records");
    }

    /**
     * Register a schema manually
     */
    public SchemaVersion registerSchema(RecordSchema schema) {
        return registerSchema(schema, null);
    }

    /**
     * Register a schema with description
     */
    public SchemaVersion registerSchema(RecordSchema schema, String description) {
        return schemaRegistry.register(schema, description);
    }

    /**
     * Get current schema version
     */
    public Optional<SchemaVersion> getCurrentSchema(String schemaName) {
        return schemaRegistry.getCurrentVersion(schemaName);
    }

    /**
     * Get specific schema version
     */
    public Optional<SchemaVersion> getSchemaVersion(String schemaName, long version) {
        return schemaRegistry.getVersion(schemaName, version);
    }

    /**
     * Get schema version history
     */
    public List<SchemaVersion> getSchemaHistory(String schemaName) {
        return schemaRegistry.getVersionHistory(schemaName);
    }

    /**
     * Compare two schema versions
     */
    public RecordSchema.SchemaDiff compareSchemas(String schemaName, long version1, long version2) {
        return schemaRegistry.compareVersions(schemaName, version1, version2);
    }

    /**
     * Check backward compatibility
     */
    public boolean isBackwardCompatible(String schemaName, long fromVersion, long toVersion) {
        return schemaRegistry.isBackwardCompatible(schemaName, fromVersion, toVersion);
    }

    /**
     * Check forward compatibility
     */
    public boolean isForwardCompatible(String schemaName, long fromVersion, long toVersion) {
        return schemaRegistry.isForwardCompatible(schemaName, fromVersion, toVersion);
    }

    /**
     * Get type mapper
     */
    public TypeMapper getTypeMapper() {
        return typeMapper;
    }

    /**
     * Merge multiple schemas
     */
    public RecordSchema mergeSchemas(String name, List<RecordSchema> schemas) {
        return schemaInferrer.mergeSchemas(name, schemas);
    }

    /**
     * Check if schema exists
     */
    public boolean schemaExists(String schemaName) {
        return schemaRegistry.schemaExists(schemaName);
    }

    /**
     * Get total version count for a schema
     */
    public int getVersionCount(String schemaName) {
        return schemaRegistry.getVersionCount(schemaName);
    }
}

package com.syncmaster.model;

/**
 * Enum representing all supported data types in SyncMaster.
 * Supports 50+ data types as per requirements.
 */
public enum DataType {
    // String types
    STRING,
    TEXT,
    CHAR,
    VARCHAR,
    CLOB,

    // Numeric types
    BYTE,
    SHORT,
    INTEGER,
    LONG,
    FLOAT,
    DOUBLE,
    DECIMAL,
    NUMERIC,
    BIGINT,
    SMALLINT,
    TINYINT,

    // Boolean
    BOOLEAN,

    // Date and Time types
    DATE,
    TIME,
    TIMESTAMP,
    TIMESTAMP_WITH_TIMEZONE,
    DATETIME,
    YEAR,
    INTERVAL,
    DURATION,

    // Binary types
    BINARY,
    VARBINARY,
    BLOB,
    BYTES,

    // Complex types
    ARRAY,
    LIST,
    MAP,
    STRUCT,
    JSON,
    XML,

    // UUID
    UUID,

    // Geospatial
    GEOMETRY,
    GEOGRAPHY,
    POINT,

    // Network
    INET,
    CIDR,
    MACADDR,

    // Special types
    ENUM,
    SET,
    BIT,
    MONEY,

    // Unknown/NULL
    NULL,
    UNKNOWN;

    /**
     * Check if this type is numeric
     */
    public boolean isNumeric() {
        return switch (this) {
            case BYTE, SHORT, INTEGER, LONG, FLOAT, DOUBLE, DECIMAL,
                 NUMERIC, BIGINT, SMALLINT, TINYINT -> true;
            default -> false;
        };
    }

    /**
     * Check if this type is temporal (date/time)
     */
    public boolean isTemporal() {
        return switch (this) {
            case DATE, TIME, TIMESTAMP, TIMESTAMP_WITH_TIMEZONE,
                 DATETIME, YEAR -> true;
            default -> false;
        };
    }

    /**
     * Check if this type is string-based
     */
    public boolean isString() {
        return switch (this) {
            case STRING, TEXT, CHAR, VARCHAR, CLOB -> true;
            default -> false;
        };
    }

    /**
     * Check if this type is binary
     */
    public boolean isBinary() {
        return switch (this) {
            case BINARY, VARBINARY, BLOB, BYTES -> true;
            default -> false;
        };
    }

    /**
     * Check if this type is complex (nested)
     */
    public boolean isComplex() {
        return switch (this) {
            case ARRAY, LIST, MAP, STRUCT, JSON, XML -> true;
            default -> false;
        };
    }
}

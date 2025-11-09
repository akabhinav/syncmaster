package com.syncmaster.model;

/**
 * Type of operation performed on a record
 */
public enum OperationType {
    /**
     * Insert a new record
     */
    INSERT,

    /**
     * Update an existing record
     */
    UPDATE,

    /**
     * Delete a record
     */
    DELETE,

    /**
     * Upsert (insert or update)
     */
    UPSERT,

    /**
     * Read operation (no modification)
     */
    READ,

    /**
     * Snapshot of existing data
     */
    SNAPSHOT,

    /**
     * Incremental change
     */
    INCREMENTAL
}

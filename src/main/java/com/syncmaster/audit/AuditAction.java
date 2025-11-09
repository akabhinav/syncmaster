package com.syncmaster.audit;

/**
 * Enumeration of auditable actions in the system.
 */
public enum AuditAction {
    // Job actions
    JOB_STARTED,
    JOB_COMPLETED,
    JOB_FAILED,
    JOB_PAUSED,
    JOB_RESUMED,
    JOB_CANCELLED,

    // Configuration actions
    CONFIG_CREATED,
    CONFIG_UPDATED,
    CONFIG_DELETED,
    CONFIG_LOADED,

    // Data actions
    DATA_READ,
    DATA_WRITTEN,
    DATA_DELETED,
    DATA_TRANSFORMED,

    // State actions
    STATE_CHANGED,
    CHECKPOINT_SAVED,
    CHECKPOINT_LOADED,

    // System actions
    SYSTEM_STARTED,
    SYSTEM_STOPPED,
    AUTHENTICATION_SUCCESS,
    AUTHENTICATION_FAILED,
    AUTHORIZATION_DENIED,

    // Error actions
    ERROR_OCCURRED,
    RETRY_ATTEMPTED,
    CIRCUIT_BREAKER_OPENED,
    DLQ_MESSAGE_ADDED
}

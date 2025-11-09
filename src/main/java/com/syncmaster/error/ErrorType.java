package com.syncmaster.error;

/**
 * Classification of errors for retry strategy.
 */
public enum ErrorType {
    /**
     * Transient errors that may succeed on retry
     * (network timeout, temporary unavailability, etc.)
     */
    TRANSIENT,

    /**
     * Permanent errors that won't succeed on retry
     * (validation error, not found, permission denied, etc.)
     */
    PERMANENT,

    /**
     * Unknown error type - should be classified
     */
    UNKNOWN
}

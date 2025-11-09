package com.syncmaster.engine;

/**
 * Job lifecycle status
 */
public enum JobStatus {
    SUBMITTED,
    QUEUED,
    RUNNING,
    PAUSED,
    COMPLETED,
    FAILED,
    CANCELLED
}

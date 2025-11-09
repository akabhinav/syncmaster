package com.syncmaster.state;

/**
 * Enumeration of job execution states.
 */
public enum JobState {
    /**
     * Job is created but not yet started
     */
    PENDING,

    /**
     * Job is currently running
     */
    RUNNING,

    /**
     * Job is temporarily paused
     */
    PAUSED,

    /**
     * Job completed successfully
     */
    COMPLETED,

    /**
     * Job failed with errors
     */
    FAILED,

    /**
     * Job was cancelled
     */
    CANCELLED
}

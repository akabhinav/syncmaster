package com.syncmaster.scheduler;

/**
 * Exception thrown when scheduler configuration or operations fail.
 */
public class SchedulerConfigException extends RuntimeException {
    public SchedulerConfigException(String message) {
        super(message);
    }

    public SchedulerConfigException(String message, Throwable cause) {
        super(message, cause);
    }
}

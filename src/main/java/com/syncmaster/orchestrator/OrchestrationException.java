package com.syncmaster.orchestrator;

/**
 * Exception thrown when orchestration operations fail.
 */
public class OrchestrationException extends RuntimeException {
    public OrchestrationException(String message) {
        super(message);
    }

    public OrchestrationException(String message, Throwable cause) {
        super(message, cause);
    }
}

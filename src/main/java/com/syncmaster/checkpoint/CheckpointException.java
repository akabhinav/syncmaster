package com.syncmaster.checkpoint;

/**
 * Exception thrown when checkpoint operations fail.
 */
public class CheckpointException extends RuntimeException {

    public CheckpointException(String message) {
        super(message);
    }

    public CheckpointException(String message, Throwable cause) {
        super(message, cause);
    }
}

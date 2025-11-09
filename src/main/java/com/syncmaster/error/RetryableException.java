package com.syncmaster.error;

/**
 * Exception that can be retried.
 */
public class RetryableException extends RuntimeException {
    private final ErrorType errorType;
    private final boolean retryable;

    public RetryableException(String message, ErrorType errorType) {
        super(message);
        this.errorType = errorType;
        this.retryable = (errorType == ErrorType.TRANSIENT);
    }

    public RetryableException(String message, Throwable cause, ErrorType errorType) {
        super(message, cause);
        this.errorType = errorType;
        this.retryable = (errorType == ErrorType.TRANSIENT);
    }

    public ErrorType getErrorType() {
        return errorType;
    }

    public boolean isRetryable() {
        return retryable;
    }
}

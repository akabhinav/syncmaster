package com.syncmaster.error;

import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.util.concurrent.TimeoutException;

/**
 * Classifies exceptions as transient or permanent errors.
 */
@Component
public class ErrorClassifier {

    /**
     * Classify an exception as transient or permanent.
     *
     * @param throwable The exception to classify
     * @return The error type
     */
    public ErrorType classify(Throwable throwable) {
        if (throwable == null) {
            return ErrorType.UNKNOWN;
        }

        // Check for known transient errors
        if (isTransient(throwable)) {
            return ErrorType.TRANSIENT;
        }

        // Check for known permanent errors
        if (isPermanent(throwable)) {
            return ErrorType.PERMANENT;
        }

        // Check if it's already classified
        if (throwable instanceof RetryableException retryableEx) {
            return retryableEx.getErrorType();
        }

        // Check cause recursively
        if (throwable.getCause() != null && throwable.getCause() != throwable) {
            return classify(throwable.getCause());
        }

        return ErrorType.UNKNOWN;
    }

    private boolean isTransient(Throwable throwable) {
        return throwable instanceof SocketTimeoutException
            || throwable instanceof TimeoutException
            || throwable instanceof SQLTransientException
            || (throwable instanceof IOException && isTransientIOException(throwable))
            || (throwable instanceof SQLException && isTransientSQLException((SQLException) throwable))
            || throwable.getMessage() != null && (
                throwable.getMessage().contains("timeout")
                || throwable.getMessage().contains("temporarily unavailable")
                || throwable.getMessage().contains("connection refused")
                || throwable.getMessage().contains("connection reset")
            );
    }

    private boolean isPermanent(Throwable throwable) {
        return throwable instanceof IllegalArgumentException
            || throwable instanceof IllegalStateException
            || throwable instanceof NullPointerException
            || throwable instanceof ClassCastException
            || (throwable instanceof SQLException && isPermanentSQLException((SQLException) throwable))
            || throwable.getMessage() != null && (
                throwable.getMessage().contains("not found")
                || throwable.getMessage().contains("permission denied")
                || throwable.getMessage().contains("unauthorized")
                || throwable.getMessage().contains("invalid")
            );
    }

    private boolean isTransientIOException(Throwable throwable) {
        String message = throwable.getMessage();
        return message != null && (
            message.contains("Connection reset")
            || message.contains("Broken pipe")
            || message.contains("Connection timed out")
        );
    }

    private boolean isTransientSQLException(SQLException ex) {
        // SQL state codes for transient errors
        String sqlState = ex.getSQLState();
        return sqlState != null && (
            sqlState.startsWith("08")  // Connection errors
            || sqlState.startsWith("40")  // Transaction rollback
            || sqlState.equals("53")      // Insufficient resources
        );
    }

    private boolean isPermanentSQLException(SQLException ex) {
        String sqlState = ex.getSQLState();
        return sqlState != null && (
            sqlState.startsWith("22")  // Data exception
            || sqlState.startsWith("23")  // Integrity constraint violation
            || sqlState.startsWith("42")  // Syntax error or access rule violation
        );
    }
}

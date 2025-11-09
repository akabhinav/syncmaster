package com.syncmaster.audit;

import java.util.UUID;

/**
 * Thread-local holder for correlation IDs to track related operations.
 */
public class CorrelationIdHolder {
    private static final ThreadLocal<String> correlationId = new ThreadLocal<>();

    /**
     * Set the correlation ID for the current thread.
     *
     * @param id The correlation ID
     */
    public static void set(String id) {
        correlationId.set(id);
    }

    /**
     * Get the correlation ID for the current thread.
     *
     * @return The correlation ID, or a new UUID if not set
     */
    public static String get() {
        String id = correlationId.get();
        if (id == null) {
            id = generateNew();
            set(id);
        }
        return id;
    }

    /**
     * Generate a new correlation ID.
     *
     * @return A new UUID string
     */
    public static String generateNew() {
        return UUID.randomUUID().toString();
    }

    /**
     * Clear the correlation ID for the current thread.
     */
    public static void clear() {
        correlationId.remove();
    }

    /**
     * Execute an action with a specific correlation ID.
     *
     * @param id The correlation ID to use
     * @param action The action to execute
     */
    public static void executeWith(String id, Runnable action) {
        String previousId = correlationId.get();
        try {
            set(id);
            action.run();
        } finally {
            if (previousId != null) {
                set(previousId);
            } else {
                clear();
            }
        }
    }
}

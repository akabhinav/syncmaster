package com.syncmaster.connector.destination.jdbc;

/**
 * Configuration for JDBC Destination Writer
 */
public record JdbcDestinationConfig(
    String jdbcUrl,
    String username,
    String password,
    String tableName,
    String[] primaryKeys,
    int batchSize,
    int maxPoolSize,
    int minIdle,
    long connectionTimeoutMs
) {
    public JdbcDestinationConfig {
        if (jdbcUrl == null || jdbcUrl.isBlank()) {
            throw new IllegalArgumentException("JDBC URL cannot be null or empty");
        }
        if (username == null) {
            throw new IllegalArgumentException("Username cannot be null");
        }
        if (password == null) {
            throw new IllegalArgumentException("Password cannot be null");
        }
        if (tableName == null || tableName.isBlank()) {
            throw new IllegalArgumentException("Table name cannot be null or empty");
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("Batch size must be at least 1");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String jdbcUrl;
        private String username;
        private String password;
        private String tableName;
        private String[] primaryKeys = new String[]{"id"};
        private int batchSize = 1000;
        private int maxPoolSize = 10;
        private int minIdle = 2;
        private long connectionTimeoutMs = 30000;

        public Builder jdbcUrl(String jdbcUrl) {
            this.jdbcUrl = jdbcUrl;
            return this;
        }

        public Builder username(String username) {
            this.username = username;
            return this;
        }

        public Builder password(String password) {
            this.password = password;
            return this;
        }

        public Builder tableName(String tableName) {
            this.tableName = tableName;
            return this;
        }

        public Builder primaryKeys(String... primaryKeys) {
            this.primaryKeys = primaryKeys;
            return this;
        }

        public Builder batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder maxPoolSize(int maxPoolSize) {
            this.maxPoolSize = maxPoolSize;
            return this;
        }

        public Builder minIdle(int minIdle) {
            this.minIdle = minIdle;
            return this;
        }

        public Builder connectionTimeoutMs(long connectionTimeoutMs) {
            this.connectionTimeoutMs = connectionTimeoutMs;
            return this;
        }

        public JdbcDestinationConfig build() {
            return new JdbcDestinationConfig(
                jdbcUrl, username, password, tableName,
                primaryKeys, batchSize, maxPoolSize, minIdle,
                connectionTimeoutMs
            );
        }
    }
}

package com.syncmaster.connector.source.jdbc;

/**
 * Configuration for JDBC Source Connector
 *
 * @param jdbcUrl           JDBC connection URL
 * @param username          Database username
 * @param password          Database password
 * @param schema            Database schema (optional)
 * @param batchSize         Number of records per batch (100-10,000)
 * @param maxPoolSize       Maximum connection pool size
 * @param minIdle           Minimum idle connections
 * @param connectionTimeoutMs Connection timeout in milliseconds
 * @param idleTimeoutMs     Idle timeout in milliseconds
 * @param maxLifetimeMs     Maximum connection lifetime in milliseconds
 */
public record JdbcSourceConfig(
    String jdbcUrl,
    String username,
    String password,
    String schema,
    int batchSize,
    int maxPoolSize,
    int minIdle,
    long connectionTimeoutMs,
    long idleTimeoutMs,
    long maxLifetimeMs
) {
    public JdbcSourceConfig {
        if (jdbcUrl == null || jdbcUrl.isBlank()) {
            throw new IllegalArgumentException("JDBC URL cannot be null or empty");
        }
        if (username == null) {
            throw new IllegalArgumentException("Username cannot be null");
        }
        if (password == null) {
            throw new IllegalArgumentException("Password cannot be null");
        }
        if (batchSize < 100 || batchSize > 10_000) {
            throw new IllegalArgumentException("Batch size must be between 100 and 10,000");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String jdbcUrl;
        private String username;
        private String password;
        private String schema;
        private int batchSize = 1000;
        private int maxPoolSize = 10;
        private int minIdle = 2;
        private long connectionTimeoutMs = 30000;
        private long idleTimeoutMs = 600000;
        private long maxLifetimeMs = 1800000;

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

        public Builder schema(String schema) {
            this.schema = schema;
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

        public Builder idleTimeoutMs(long idleTimeoutMs) {
            this.idleTimeoutMs = idleTimeoutMs;
            return this;
        }

        public Builder maxLifetimeMs(long maxLifetimeMs) {
            this.maxLifetimeMs = maxLifetimeMs;
            return this;
        }

        public JdbcSourceConfig build() {
            return new JdbcSourceConfig(
                jdbcUrl, username, password, schema,
                batchSize, maxPoolSize, minIdle,
                connectionTimeoutMs, idleTimeoutMs, maxLifetimeMs
            );
        }
    }
}

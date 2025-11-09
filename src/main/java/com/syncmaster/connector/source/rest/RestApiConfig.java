package com.syncmaster.connector.source.rest;

import java.util.Map;

/**
 * Configuration for REST API Source Connector
 */
public record RestApiConfig(
    String baseUrl,
    String httpMethod,
    AuthType authType,
    String username,
    String password,
    String bearerToken,
    String apiKey,
    String apiKeyHeader,
    String accessToken,
    Map<String, String> headers,
    PaginationType paginationType,
    int pageSize,
    String offsetParam,
    String limitParam,
    String pageParam,
    String pageSizeParam,
    String cursorParam,
    String cursorPath,
    String dataPath,
    int maxRecords,
    int maxRequestsPerSecond,
    int connectionTimeoutMs,
    int readTimeoutMs,
    int writeTimeoutMs,
    int maxConnections,
    long keepAliveDurationMs,
    int maxRetries,
    long initialBackoffMs,
    long maxBackoffMs
) {
    public RestApiConfig {
        if (baseUrl == null || baseUrl.isBlank()) {
            throw new IllegalArgumentException("Base URL cannot be null or empty");
        }
        if (httpMethod == null || httpMethod.isBlank()) {
            httpMethod = "GET";
        }
        if (pageSize < 1) {
            throw new IllegalArgumentException("Page size must be at least 1");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public enum AuthType {
        NONE,
        BASIC,
        BEARER,
        API_KEY,
        OAUTH2
    }

    public enum PaginationType {
        NONE,
        OFFSET,
        PAGE,
        CURSOR,
        LINK_HEADER
    }

    public static class Builder {
        private String baseUrl;
        private String httpMethod = "GET";
        private AuthType authType = AuthType.NONE;
        private String username;
        private String password;
        private String bearerToken;
        private String apiKey;
        private String apiKeyHeader = "X-API-Key";
        private String accessToken;
        private Map<String, String> headers;
        private PaginationType paginationType = PaginationType.NONE;
        private int pageSize = 100;
        private String offsetParam = "offset";
        private String limitParam = "limit";
        private String pageParam = "page";
        private String pageSizeParam = "pageSize";
        private String cursorParam = "cursor";
        private String cursorPath = "cursor";
        private String dataPath;
        private int maxRecords = 10000;
        private int maxRequestsPerSecond = 10;
        private int connectionTimeoutMs = 30000;
        private int readTimeoutMs = 30000;
        private int writeTimeoutMs = 30000;
        private int maxConnections = 10;
        private long keepAliveDurationMs = 300000;
        private int maxRetries = 3;
        private long initialBackoffMs = 1000;
        private long maxBackoffMs = 60000;

        public Builder baseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
            return this;
        }

        public Builder httpMethod(String httpMethod) {
            this.httpMethod = httpMethod;
            return this;
        }

        public Builder authType(AuthType authType) {
            this.authType = authType;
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

        public Builder bearerToken(String bearerToken) {
            this.bearerToken = bearerToken;
            return this;
        }

        public Builder apiKey(String apiKey) {
            this.apiKey = apiKey;
            return this;
        }

        public Builder apiKeyHeader(String apiKeyHeader) {
            this.apiKeyHeader = apiKeyHeader;
            return this;
        }

        public Builder accessToken(String accessToken) {
            this.accessToken = accessToken;
            return this;
        }

        public Builder headers(Map<String, String> headers) {
            this.headers = headers;
            return this;
        }

        public Builder paginationType(PaginationType paginationType) {
            this.paginationType = paginationType;
            return this;
        }

        public Builder pageSize(int pageSize) {
            this.pageSize = pageSize;
            return this;
        }

        public Builder offsetParam(String offsetParam) {
            this.offsetParam = offsetParam;
            return this;
        }

        public Builder limitParam(String limitParam) {
            this.limitParam = limitParam;
            return this;
        }

        public Builder pageParam(String pageParam) {
            this.pageParam = pageParam;
            return this;
        }

        public Builder pageSizeParam(String pageSizeParam) {
            this.pageSizeParam = pageSizeParam;
            return this;
        }

        public Builder cursorParam(String cursorParam) {
            this.cursorParam = cursorParam;
            return this;
        }

        public Builder cursorPath(String cursorPath) {
            this.cursorPath = cursorPath;
            return this;
        }

        public Builder dataPath(String dataPath) {
            this.dataPath = dataPath;
            return this;
        }

        public Builder maxRecords(int maxRecords) {
            this.maxRecords = maxRecords;
            return this;
        }

        public Builder maxRequestsPerSecond(int maxRequestsPerSecond) {
            this.maxRequestsPerSecond = maxRequestsPerSecond;
            return this;
        }

        public Builder connectionTimeoutMs(int connectionTimeoutMs) {
            this.connectionTimeoutMs = connectionTimeoutMs;
            return this;
        }

        public Builder readTimeoutMs(int readTimeoutMs) {
            this.readTimeoutMs = readTimeoutMs;
            return this;
        }

        public Builder writeTimeoutMs(int writeTimeoutMs) {
            this.writeTimeoutMs = writeTimeoutMs;
            return this;
        }

        public Builder maxConnections(int maxConnections) {
            this.maxConnections = maxConnections;
            return this;
        }

        public Builder keepAliveDurationMs(long keepAliveDurationMs) {
            this.keepAliveDurationMs = keepAliveDurationMs;
            return this;
        }

        public Builder maxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
            return this;
        }

        public Builder initialBackoffMs(long initialBackoffMs) {
            this.initialBackoffMs = initialBackoffMs;
            return this;
        }

        public Builder maxBackoffMs(long maxBackoffMs) {
            this.maxBackoffMs = maxBackoffMs;
            return this;
        }

        public RestApiConfig build() {
            return new RestApiConfig(
                baseUrl, httpMethod, authType, username, password,
                bearerToken, apiKey, apiKeyHeader, accessToken, headers,
                paginationType, pageSize, offsetParam, limitParam,
                pageParam, pageSizeParam, cursorParam, cursorPath,
                dataPath, maxRecords, maxRequestsPerSecond,
                connectionTimeoutMs, readTimeoutMs, writeTimeoutMs,
                maxConnections, keepAliveDurationMs, maxRetries,
                initialBackoffMs, maxBackoffMs
            );
        }
    }
}

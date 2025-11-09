package com.syncmaster.connector.source.rest;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.syncmaster.model.DataRecord;
import com.syncmaster.model.OperationType;
import okhttp3.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * REST API Source Connector with comprehensive features
 *
 * Features:
 * - HTTP methods: GET, POST, PUT, DELETE
 * - Authentication: Basic, Bearer, API Key, OAuth 2.0
 * - Pagination: offset, page, cursor, link header
 * - Rate limiting with exponential backoff
 * - Retry logic
 * - Uses OkHttp for efficient HTTP communication
 */
public class RestApiSourceConnector implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(RestApiSourceConnector.class);

    private final RestApiConfig config;
    private final OkHttpClient client;
    private final ObjectMapper objectMapper;
    private final RateLimiter rateLimiter;

    public RestApiSourceConnector(RestApiConfig config) {
        this.config = config;
        this.objectMapper = new ObjectMapper();
        this.rateLimiter = new RateLimiter(config.maxRequestsPerSecond());
        this.client = buildHttpClient();
        log.info("REST API Source Connector initialized for endpoint: {}", config.baseUrl());
    }

    private OkHttpClient buildHttpClient() {
        OkHttpClient.Builder builder = new OkHttpClient.Builder()
            .connectTimeout(config.connectionTimeoutMs(), TimeUnit.MILLISECONDS)
            .readTimeout(config.readTimeoutMs(), TimeUnit.MILLISECONDS)
            .writeTimeout(config.writeTimeoutMs(), TimeUnit.MILLISECONDS)
            .retryOnConnectionFailure(true);

        // Add connection pool
        builder.connectionPool(new ConnectionPool(
            config.maxConnections(),
            config.keepAliveDurationMs(),
            TimeUnit.MILLISECONDS
        ));

        // Add interceptor for authentication
        builder.addInterceptor(chain -> {
            Request.Builder requestBuilder = chain.request().newBuilder();
            addAuthentication(requestBuilder);
            return chain.proceed(requestBuilder.build());
        });

        // Add interceptor for rate limiting
        builder.addInterceptor(chain -> {
            rateLimiter.acquire();
            return chain.proceed(chain.request());
        });

        return builder.build();
    }

    private void addAuthentication(Request.Builder requestBuilder) {
        if (config.authType() == null) {
            return;
        }

        switch (config.authType()) {
            case BASIC:
                if (config.username() != null && config.password() != null) {
                    String credentials = Credentials.basic(config.username(), config.password());
                    requestBuilder.header("Authorization", credentials);
                }
                break;

            case BEARER:
                if (config.bearerToken() != null) {
                    requestBuilder.header("Authorization", "Bearer " + config.bearerToken());
                }
                break;

            case API_KEY:
                if (config.apiKeyHeader() != null && config.apiKey() != null) {
                    requestBuilder.header(config.apiKeyHeader(), config.apiKey());
                }
                break;

            case OAUTH2:
                if (config.accessToken() != null) {
                    requestBuilder.header("Authorization", "Bearer " + config.accessToken());
                }
                break;
        }
    }

    /**
     * Fetch data from REST API with pagination
     */
    public Stream<DataRecord> fetchAll(String endpoint) throws IOException {
        return fetchAll(endpoint, Map.of());
    }

    /**
     * Fetch data from REST API with custom parameters
     */
    public Stream<DataRecord> fetchAll(String endpoint, Map<String, String> queryParams) throws IOException {
        List<DataRecord> allRecords = new ArrayList<>();
        PaginationState state = new PaginationState();

        while (state.hasMore) {
            List<DataRecord> pageRecords = fetchPage(endpoint, queryParams, state);
            allRecords.addAll(pageRecords);

            if (pageRecords.isEmpty() || allRecords.size() >= config.maxRecords()) {
                break;
            }
        }

        return allRecords.stream();
    }

    private List<DataRecord> fetchPage(
        String endpoint,
        Map<String, String> queryParams,
        PaginationState state
    ) throws IOException {
        String url = buildUrl(endpoint, queryParams, state);
        Request request = buildRequest(url, config.httpMethod());

        Response response = executeWithRetry(request);

        try (ResponseBody body = response.body()) {
            if (!response.isSuccessful()) {
                throw new IOException("HTTP error: " + response.code() + " " + response.message());
            }

            if (body == null) {
                return List.of();
            }

            String jsonBody = body.string();
            List<Map<String, Object>> data = extractData(jsonBody);

            // Update pagination state
            updatePaginationState(state, data, response);

            // Convert to DataRecord
            return data.stream()
                .map(record -> convertToDataRecord(record, endpoint))
                .toList();
        }
    }

    private String buildUrl(String endpoint, Map<String, String> queryParams, PaginationState state) {
        HttpUrl.Builder urlBuilder = HttpUrl.parse(config.baseUrl() + endpoint).newBuilder();

        // Add custom query parameters
        queryParams.forEach(urlBuilder::addQueryParameter);

        // Add pagination parameters
        if (config.paginationType() != null) {
            switch (config.paginationType()) {
                case OFFSET:
                    urlBuilder.addQueryParameter(config.offsetParam(), String.valueOf(state.offset));
                    urlBuilder.addQueryParameter(config.limitParam(), String.valueOf(config.pageSize()));
                    break;

                case PAGE:
                    urlBuilder.addQueryParameter(config.pageParam(), String.valueOf(state.page));
                    urlBuilder.addQueryParameter(config.pageSizeParam(), String.valueOf(config.pageSize()));
                    break;

                case CURSOR:
                    if (state.cursor != null) {
                        urlBuilder.addQueryParameter(config.cursorParam(), state.cursor);
                    }
                    urlBuilder.addQueryParameter(config.pageSizeParam(), String.valueOf(config.pageSize()));
                    break;
            }
        }

        return urlBuilder.build().toString();
    }

    private Request buildRequest(String url, String method) {
        Request.Builder requestBuilder = new Request.Builder()
            .url(url);

        // Add custom headers
        if (config.headers() != null) {
            config.headers().forEach(requestBuilder::header);
        }

        // Set HTTP method
        switch (method.toUpperCase()) {
            case "GET":
                requestBuilder.get();
                break;
            case "POST":
                requestBuilder.post(RequestBody.create(new byte[0]));
                break;
            case "PUT":
                requestBuilder.put(RequestBody.create(new byte[0]));
                break;
            case "DELETE":
                requestBuilder.delete();
                break;
            default:
                requestBuilder.get();
        }

        return requestBuilder.build();
    }

    private Response executeWithRetry(Request request) throws IOException {
        int attempts = 0;
        IOException lastException = null;

        while (attempts < config.maxRetries()) {
            try {
                Response response = client.newCall(request).execute();

                // Check if we should retry
                if (shouldRetry(response)) {
                    response.close();
                    attempts++;
                    backoff(attempts);
                    continue;
                }

                return response;

            } catch (IOException e) {
                lastException = e;
                attempts++;
                if (attempts < config.maxRetries()) {
                    log.warn("Request failed, retrying ({}/{}): {}", attempts, config.maxRetries(), e.getMessage());
                    backoff(attempts);
                } else {
                    break;
                }
            }
        }

        throw lastException != null ? lastException : new IOException("Max retries exceeded");
    }

    private boolean shouldRetry(Response response) {
        int code = response.code();
        // Retry on 429 (Too Many Requests) and 5xx server errors
        return code == 429 || (code >= 500 && code < 600);
    }

    private void backoff(int attempt) {
        long backoffMs = (long) (config.initialBackoffMs() * Math.pow(2, attempt - 1));
        backoffMs = Math.min(backoffMs, config.maxBackoffMs());

        try {
            Thread.sleep(backoffMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Backoff interrupted", e);
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> extractData(String jsonBody) throws IOException {
        Object parsed = objectMapper.readValue(jsonBody, Object.class);

        // If response is already an array
        if (parsed instanceof List) {
            return (List<Map<String, Object>>) parsed;
        }

        // If response is an object, look for data in configured path
        if (parsed instanceof Map) {
            Map<String, Object> map = (Map<String, Object>) parsed;

            if (config.dataPath() != null) {
                Object data = extractByPath(map, config.dataPath());
                if (data instanceof List) {
                    return (List<Map<String, Object>>) data;
                }
            }

            // Try common data field names
            for (String fieldName : List.of("data", "results", "items", "records")) {
                if (map.containsKey(fieldName) && map.get(fieldName) instanceof List) {
                    return (List<Map<String, Object>>) map.get(fieldName);
                }
            }

            // If no array found, wrap the object as a single-element list
            return List.of(map);
        }

        return List.of();
    }

    private Object extractByPath(Map<String, Object> map, String path) {
        String[] parts = path.split("\\.");
        Object current = map;

        for (String part : parts) {
            if (current instanceof Map) {
                current = ((Map<?, ?>) current).get(part);
            } else {
                return null;
            }
        }

        return current;
    }

    private void updatePaginationState(PaginationState state, List<Map<String, Object>> data, Response response) {
        if (data.isEmpty()) {
            state.hasMore = false;
            return;
        }

        if (config.paginationType() == null) {
            state.hasMore = false;
            return;
        }

        switch (config.paginationType()) {
            case OFFSET:
                state.offset += data.size();
                state.hasMore = data.size() >= config.pageSize();
                break;

            case PAGE:
                state.page++;
                state.hasMore = data.size() >= config.pageSize();
                break;

            case CURSOR:
                // Extract cursor from response
                state.cursor = extractCursor(data, response);
                state.hasMore = state.cursor != null;
                break;

            case LINK_HEADER:
                // Extract next link from Link header
                String linkHeader = response.header("Link");
                state.nextUrl = extractNextLink(linkHeader);
                state.hasMore = state.nextUrl != null;
                break;
        }
    }

    private String extractCursor(List<Map<String, Object>> data, Response response) {
        // Try to extract cursor from last record
        if (!data.isEmpty() && config.cursorPath() != null) {
            Map<String, Object> lastRecord = data.get(data.size() - 1);
            Object cursor = extractByPath(lastRecord, config.cursorPath());
            return cursor != null ? cursor.toString() : null;
        }
        return null;
    }

    private String extractNextLink(String linkHeader) {
        if (linkHeader == null) {
            return null;
        }

        // Parse Link header: <url>; rel="next"
        String[] links = linkHeader.split(",");
        for (String link : links) {
            if (link.contains("rel=\"next\"")) {
                int start = link.indexOf('<') + 1;
                int end = link.indexOf('>');
                if (start > 0 && end > start) {
                    return link.substring(start, end);
                }
            }
        }

        return null;
    }

    private DataRecord convertToDataRecord(Map<String, Object> data, String endpoint) {
        return DataRecord.builder()
            .id(UUID.randomUUID().toString())
            .source(config.baseUrl() + endpoint)
            .timestamp(Instant.now())
            .operation(OperationType.READ)
            .data(data)
            .metadata(Map.of(
                "connector", "rest-api",
                "endpoint", endpoint,
                "baseUrl", config.baseUrl()
            ))
            .build();
    }

    @Override
    public void close() {
        if (client != null) {
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdown();
        }
        log.info("REST API Source Connector closed");
    }

    /**
     * Pagination state holder
     */
    private static class PaginationState {
        int offset = 0;
        int page = 1;
        String cursor = null;
        String nextUrl = null;
        boolean hasMore = true;
    }

    /**
     * Simple rate limiter
     */
    private static class RateLimiter {
        private final long minIntervalNanos;
        private long lastRequestTime = 0;

        public RateLimiter(int maxRequestsPerSecond) {
            this.minIntervalNanos = maxRequestsPerSecond > 0
                ? TimeUnit.SECONDS.toNanos(1) / maxRequestsPerSecond
                : 0;
        }

        public synchronized void acquire() {
            if (minIntervalNanos <= 0) {
                return;
            }

            long now = System.nanoTime();
            long timeSinceLastRequest = now - lastRequestTime;

            if (timeSinceLastRequest < minIntervalNanos) {
                long sleepTime = minIntervalNanos - timeSinceLastRequest;
                try {
                    TimeUnit.NANOSECONDS.sleep(sleepTime);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            lastRequestTime = System.nanoTime();
        }
    }
}

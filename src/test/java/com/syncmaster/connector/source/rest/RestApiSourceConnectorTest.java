package com.syncmaster.connector.source.rest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.syncmaster.model.DataRecord;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;
import java.util.stream.Collectors;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.*;

/**
 * Integration test for REST API Source Connector using WireMock
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class RestApiSourceConnectorTest {
    private static final Logger log = LoggerFactory.getLogger(RestApiSourceConnectorTest.class);

    private static WireMockServer wireMockServer;
    private static String baseUrl;
    private ObjectMapper objectMapper;

    @BeforeAll
    static void setupWireMock() {
        wireMockServer = new WireMockServer(options().dynamicPort());
        wireMockServer.start();
        baseUrl = "http://localhost:" + wireMockServer.port();
        WireMock.configureFor("localhost", wireMockServer.port());
        log.info("WireMock server started on port {}", wireMockServer.port());
    }

    @AfterAll
    static void teardownWireMock() {
        if (wireMockServer != null) {
            wireMockServer.stop();
        }
    }

    @BeforeEach
    void setup() {
        objectMapper = new ObjectMapper();
        wireMockServer.resetAll();
    }

    @Test
    @Order(1)
    void testBasicGetRequest() throws IOException {
        // Setup mock response
        List<Map<String, Object>> users = createTestUsers(10);
        stubFor(get(urlEqualTo("/api/users"))
            .willReturn(aResponse()
                .withStatus(200)
                .withHeader("Content-Type", "application/json")
                .withBody(objectMapper.writeValueAsString(users))));

        RestApiConfig config = RestApiConfig.builder()
            .baseUrl(baseUrl)
            .httpMethod("GET")
            .build();

        try (RestApiSourceConnector connector = new RestApiSourceConnector(config)) {
            List<DataRecord> records = connector.fetchAll("/api/users")
                .collect(Collectors.toList());

            assertThat(records).hasSize(10);
            assertThat(records.get(0).data()).containsKeys("id", "name", "email");

            log.info("Basic GET request test passed with {} records", records.size());
        }

        verify(exactly(1), getRequestedFor(urlEqualTo("/api/users")));
    }

    @Test
    @Order(2)
    void testBasicAuthentication() throws IOException {
        stubFor(get(urlEqualTo("/api/secure"))
            .withBasicAuth("user", "pass")
            .willReturn(aResponse()
                .withStatus(200)
                .withBody("[{\"id\": 1, \"data\": \"secure\"}]")));

        RestApiConfig config = RestApiConfig.builder()
            .baseUrl(baseUrl)
            .authType(RestApiConfig.AuthType.BASIC)
            .username("user")
            .password("pass")
            .build();

        try (RestApiSourceConnector connector = new RestApiSourceConnector(config)) {
            List<DataRecord> records = connector.fetchAll("/api/secure")
                .collect(Collectors.toList());

            assertThat(records).hasSize(1);
            log.info("Basic authentication test passed");
        }

        verify(exactly(1), getRequestedFor(urlEqualTo("/api/secure"))
            .withBasicAuth(equalTo("user"), equalTo("pass")));
    }

    @Test
    @Order(3)
    void testBearerTokenAuthentication() throws IOException {
        stubFor(get(urlEqualTo("/api/protected"))
            .withHeader("Authorization", equalTo("Bearer test-token"))
            .willReturn(aResponse()
                .withStatus(200)
                .withBody("[{\"id\": 1, \"data\": \"protected\"}]")));

        RestApiConfig config = RestApiConfig.builder()
            .baseUrl(baseUrl)
            .authType(RestApiConfig.AuthType.BEARER)
            .bearerToken("test-token")
            .build();

        try (RestApiSourceConnector connector = new RestApiSourceConnector(config)) {
            List<DataRecord> records = connector.fetchAll("/api/protected")
                .collect(Collectors.toList());

            assertThat(records).hasSize(1);
            log.info("Bearer token authentication test passed");
        }
    }

    @Test
    @Order(4)
    void testApiKeyAuthentication() throws IOException {
        stubFor(get(urlEqualTo("/api/data"))
            .withHeader("X-API-Key", equalTo("my-api-key"))
            .willReturn(aResponse()
                .withStatus(200)
                .withBody("[{\"id\": 1}]")));

        RestApiConfig config = RestApiConfig.builder()
            .baseUrl(baseUrl)
            .authType(RestApiConfig.AuthType.API_KEY)
            .apiKey("my-api-key")
            .apiKeyHeader("X-API-Key")
            .build();

        try (RestApiSourceConnector connector = new RestApiSourceConnector(config)) {
            List<DataRecord> records = connector.fetchAll("/api/data")
                .collect(Collectors.toList());

            assertThat(records).hasSize(1);
            log.info("API key authentication test passed");
        }
    }

    @Test
    @Order(5)
    void testOffsetPagination() throws IOException {
        // Setup paginated responses
        for (int offset = 0; offset < 300; offset += 100) {
            List<Map<String, Object>> users = createTestUsers(100);
            stubFor(get(urlPathEqualTo("/api/users"))
                .withQueryParam("offset", equalTo(String.valueOf(offset)))
                .withQueryParam("limit", equalTo("100"))
                .willReturn(aResponse()
                    .withStatus(200)
                    .withBody(objectMapper.writeValueAsString(users))));
        }

        RestApiConfig config = RestApiConfig.builder()
            .baseUrl(baseUrl)
            .paginationType(RestApiConfig.PaginationType.OFFSET)
            .pageSize(100)
            .build();

        try (RestApiSourceConnector connector = new RestApiSourceConnector(config)) {
            List<DataRecord> records = connector.fetchAll("/api/users")
                .collect(Collectors.toList());

            assertThat(records).hasSize(300);
            log.info("Offset pagination test passed with {} records", records.size());
        }

        verify(exactly(3), getRequestedFor(urlPathEqualTo("/api/users")));
    }

    @Test
    @Order(6)
    void testPagePagination() throws IOException {
        // Setup paginated responses
        for (int page = 1; page <= 3; page++) {
            List<Map<String, Object>> users = createTestUsers(50);
            stubFor(get(urlPathEqualTo("/api/users"))
                .withQueryParam("page", equalTo(String.valueOf(page)))
                .withQueryParam("pageSize", equalTo("50"))
                .willReturn(aResponse()
                    .withStatus(200)
                    .withBody(objectMapper.writeValueAsString(users))));
        }

        RestApiConfig config = RestApiConfig.builder()
            .baseUrl(baseUrl)
            .paginationType(RestApiConfig.PaginationType.PAGE)
            .pageSize(50)
            .build();

        try (RestApiSourceConnector connector = new RestApiSourceConnector(config)) {
            List<DataRecord> records = connector.fetchAll("/api/users")
                .collect(Collectors.toList());

            assertThat(records).hasSize(150);
            log.info("Page pagination test passed with {} records", records.size());
        }
    }

    @Test
    @Order(7)
    void testNestedDataPath() throws IOException {
        Map<String, Object> response = Map.of(
            "status", "success",
            "data", Map.of(
                "users", createTestUsers(5)
            )
        );

        stubFor(get(urlEqualTo("/api/complex"))
            .willReturn(aResponse()
                .withStatus(200)
                .withBody(objectMapper.writeValueAsString(response))));

        RestApiConfig config = RestApiConfig.builder()
            .baseUrl(baseUrl)
            .dataPath("data.users")
            .build();

        try (RestApiSourceConnector connector = new RestApiSourceConnector(config)) {
            List<DataRecord> records = connector.fetchAll("/api/complex")
                .collect(Collectors.toList());

            assertThat(records).hasSize(5);
            log.info("Nested data path test passed");
        }
    }

    @Test
    @Order(8)
    void testRetryOn5xxError() throws IOException {
        // First two requests fail, third succeeds
        stubFor(get(urlEqualTo("/api/unreliable"))
            .inScenario("Retry")
            .whenScenarioStateIs("Started")
            .willReturn(aResponse().withStatus(503))
            .willSetStateTo("First Retry"));

        stubFor(get(urlEqualTo("/api/unreliable"))
            .inScenario("Retry")
            .whenScenarioStateIs("First Retry")
            .willReturn(aResponse().withStatus(503))
            .willSetStateTo("Second Retry"));

        stubFor(get(urlEqualTo("/api/unreliable"))
            .inScenario("Retry")
            .whenScenarioStateIs("Second Retry")
            .willReturn(aResponse()
                .withStatus(200)
                .withBody("[{\"id\": 1}]")));

        RestApiConfig config = RestApiConfig.builder()
            .baseUrl(baseUrl)
            .maxRetries(3)
            .initialBackoffMs(100)
            .build();

        try (RestApiSourceConnector connector = new RestApiSourceConnector(config)) {
            List<DataRecord> records = connector.fetchAll("/api/unreliable")
                .collect(Collectors.toList());

            assertThat(records).hasSize(1);
            log.info("Retry on 5xx error test passed");
        }

        verify(exactly(3), getRequestedFor(urlEqualTo("/api/unreliable")));
    }

    @Test
    @Order(9)
    void testRateLimiting() throws IOException {
        stubFor(get(urlEqualTo("/api/rate-limited"))
            .willReturn(aResponse()
                .withStatus(200)
                .withBody("[{\"id\": 1}]")));

        RestApiConfig config = RestApiConfig.builder()
            .baseUrl(baseUrl)
            .maxRequestsPerSecond(5) // 5 requests per second
            .build();

        try (RestApiSourceConnector connector = new RestApiSourceConnector(config)) {
            long startTime = System.currentTimeMillis();

            // Make 10 requests
            for (int i = 0; i < 10; i++) {
                connector.fetchAll("/api/rate-limited").collect(Collectors.toList());
            }

            long duration = System.currentTimeMillis() - startTime;

            // Should take at least 2 seconds (10 requests / 5 per second)
            assertThat(duration).isGreaterThanOrEqualTo(1500);

            log.info("Rate limiting test passed, duration: {} ms", duration);
        }
    }

    @Test
    @Order(10)
    void testCustomHeaders() throws IOException {
        stubFor(get(urlEqualTo("/api/custom-headers"))
            .withHeader("X-Custom-Header", equalTo("custom-value"))
            .willReturn(aResponse()
                .withStatus(200)
                .withBody("[{\"id\": 1}]")));

        RestApiConfig config = RestApiConfig.builder()
            .baseUrl(baseUrl)
            .headers(Map.of("X-Custom-Header", "custom-value"))
            .build();

        try (RestApiSourceConnector connector = new RestApiSourceConnector(config)) {
            List<DataRecord> records = connector.fetchAll("/api/custom-headers")
                .collect(Collectors.toList());

            assertThat(records).hasSize(1);
            log.info("Custom headers test passed");
        }
    }

    @Test
    @Order(11)
    void testMaxRecordsLimit() throws IOException {
        // Setup large dataset
        List<Map<String, Object>> largeDataset = createTestUsers(200);
        stubFor(get(urlEqualTo("/api/large"))
            .willReturn(aResponse()
                .withStatus(200)
                .withBody(objectMapper.writeValueAsString(largeDataset))));

        RestApiConfig config = RestApiConfig.builder()
            .baseUrl(baseUrl)
            .maxRecords(100)
            .build();

        try (RestApiSourceConnector connector = new RestApiSourceConnector(config)) {
            List<DataRecord> records = connector.fetchAll("/api/large")
                .collect(Collectors.toList());

            // Should stop at maxRecords
            assertThat(records).hasSizeLessThanOrEqualTo(100);
            log.info("Max records limit test passed");
        }
    }

    @Test
    @Order(12)
    void testQueryParameters() throws IOException {
        stubFor(get(urlPathEqualTo("/api/search"))
            .withQueryParam("query", equalTo("test"))
            .withQueryParam("filter", equalTo("active"))
            .willReturn(aResponse()
                .withStatus(200)
                .withBody("[{\"id\": 1, \"name\": \"test\"}]")));

        RestApiConfig config = RestApiConfig.builder()
            .baseUrl(baseUrl)
            .build();

        try (RestApiSourceConnector connector = new RestApiSourceConnector(config)) {
            Map<String, String> queryParams = Map.of(
                "query", "test",
                "filter", "active"
            );

            List<DataRecord> records = connector.fetchAll("/api/search", queryParams)
                .collect(Collectors.toList());

            assertThat(records).hasSize(1);
            log.info("Query parameters test passed");
        }
    }

    // Helper method
    private List<Map<String, Object>> createTestUsers(int count) {
        List<Map<String, Object>> users = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            Map<String, Object> user = new HashMap<>();
            user.put("id", i);
            user.put("name", "User" + i);
            user.put("email", "user" + i + "@example.com");
            user.put("age", 20 + (i % 50));
            users.add(user);
        }
        return users;
    }
}

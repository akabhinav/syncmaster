package com.syncmaster.connector.source.jdbc;

import com.syncmaster.model.DataRecord;
import com.syncmaster.model.RecordSchema;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.*;

/**
 * Integration test for JDBC Source Connector using H2 in-memory database
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class JdbcSourceConnectorTest {
    private static final Logger log = LoggerFactory.getLogger(JdbcSourceConnectorTest.class);

    private static final String JDBC_URL = "jdbc:h2:mem:testdb;DB_CLOSE_DELAY=-1;MODE=PostgreSQL";
    private static final String USERNAME = "sa";
    private static final String PASSWORD = "";

    private JdbcSourceConnector connector;

    @BeforeAll
    static void setupDatabase() throws SQLException {
        // Create test database and populate with data
        try (Connection conn = DriverManager.getConnection(JDBC_URL, USERNAME, PASSWORD);
             Statement stmt = conn.createStatement()) {

            // Create test table
            stmt.execute("""
                CREATE TABLE users (
                    id BIGINT PRIMARY KEY,
                    username VARCHAR(100) NOT NULL,
                    email VARCHAR(255) NOT NULL,
                    age INTEGER,
                    created_at TIMESTAMP,
                    balance DECIMAL(10, 2),
                    is_active BOOLEAN
                )
                """);

            // Insert test data (100,000 rows for performance testing)
            stmt.execute("CREATE TABLE batch_insert AS SELECT x as id FROM SYSTEM_RANGE(1, 100000)");
            stmt.execute("""
                INSERT INTO users (id, username, email, age, created_at, balance, is_active)
                SELECT
                    id,
                    'user' || id,
                    'user' || id || '@example.com',
                    20 + MOD(id, 50),
                    CURRENT_TIMESTAMP - (id * INTERVAL '1' HOUR),
                    100.00 + (id * 1.5),
                    MOD(id, 2) = 0
                FROM batch_insert
                """);
            stmt.execute("DROP TABLE batch_insert");

            log.info("Test database setup complete with 100,000 records");
        }
    }

    @BeforeEach
    void setup() {
        JdbcSourceConfig config = JdbcSourceConfig.builder()
            .jdbcUrl(JDBC_URL)
            .username(USERNAME)
            .password(PASSWORD)
            .batchSize(1000)
            .maxPoolSize(5)
            .build();

        connector = new JdbcSourceConnector(config);
    }

    @AfterEach
    void teardown() {
        if (connector != null) {
            connector.close();
        }
    }

    @Test
    @Order(1)
    void testConnection() {
        assertThat(connector.testConnection()).isTrue();
        log.info("Connection test passed");
    }

    @Test
    @Order(2)
    void testSchemaDetection() throws SQLException {
        RecordSchema schema = connector.detectSchema("users");

        assertThat(schema).isNotNull();
        assertThat(schema.name()).isEqualTo("users");
        assertThat(schema.fields()).hasSize(7);
        assertThat(schema.primaryKeys()).containsExactly("id");

        // Verify field definitions
        assertThat(schema.getFieldNames()).containsExactlyInAnyOrder(
            "id", "username", "email", "age", "created_at", "balance", "is_active"
        );

        log.info("Schema detection test passed with {} fields", schema.fields().size());
    }

    @Test
    @Order(3)
    void testReadAll() throws SQLException {
        List<DataRecord> records = connector.readAll("users")
            .limit(10)
            .collect(Collectors.toList());

        assertThat(records).hasSize(10);

        DataRecord firstRecord = records.get(0);
        assertThat(firstRecord.id()).isNotNull();
        assertThat(firstRecord.data()).isNotEmpty();
        assertThat(firstRecord.data()).containsKeys("id", "username", "email", "age");
        assertThat(firstRecord.schema()).isNotNull();

        log.info("Read all test passed with {} records", records.size());
    }

    @Test
    @Order(4)
    void testReadAllWithCount() throws SQLException {
        long count = connector.count("users");
        assertThat(count).isEqualTo(100_000);

        List<DataRecord> allRecords = connector.readAll("users")
            .limit(100)
            .collect(Collectors.toList());

        assertThat(allRecords).hasSize(100);

        log.info("Read all with count test passed: {} total records", count);
    }

    @Test
    @Order(5)
    void testIncrementalSync() throws SQLException {
        // First sync: read first 1000 records
        List<DataRecord> firstBatch = connector.readAll("users")
            .limit(1000)
            .collect(Collectors.toList());

        assertThat(firstBatch).hasSize(1000);

        // Get the last ID from first batch
        Object lastId = firstBatch.get(firstBatch.size() - 1).data().get("id");

        // Second sync: read records after last ID
        List<DataRecord> secondBatch = connector.readIncremental("users", "id", lastId)
            .limit(1000)
            .collect(Collectors.toList());

        assertThat(secondBatch).hasSize(1000);

        // Verify no overlap
        Object firstIdInSecondBatch = secondBatch.get(0).data().get("id");
        assertThat(firstIdInSecondBatch).isNotEqualTo(lastId);

        log.info("Incremental sync test passed: first batch size {}, second batch size {}",
            firstBatch.size(), secondBatch.size());
    }

    @Test
    @Order(6)
    void testIncrementalSyncWithTimestamp() throws SQLException {
        // Read records with timestamp filter
        Instant cutoffTime = Instant.now().minusSeconds(3600 * 1000); // 1000 hours ago

        List<DataRecord> recentRecords = connector.readIncremental("users", "created_at", cutoffTime)
            .limit(100)
            .collect(Collectors.toList());

        assertThat(recentRecords).isNotEmpty();
        assertThat(recentRecords).hasSizeLessThanOrEqualTo(100);

        log.info("Incremental sync with timestamp test passed with {} records", recentRecords.size());
    }

    @Test
    @Order(7)
    void testPerformanceRead100kRows() throws SQLException {
        long startTime = System.currentTimeMillis();

        long recordCount = connector.readAll("users")
            .limit(100_000)
            .count();

        long endTime = System.currentTimeMillis();
        long duration = endTime - startTime;

        assertThat(recordCount).isEqualTo(100_000);
        assertThat(duration).isLessThan(30_000); // Must complete in < 30 seconds

        log.info("Performance test passed: Read {} rows in {} ms ({} rows/sec)",
            recordCount, duration, (recordCount * 1000 / duration));
    }

    @Test
    @Order(8)
    void testPaginationWithDifferentBatchSizes() throws SQLException {
        int[] batchSizes = {100, 500, 1000, 5000, 10000};

        for (int batchSize : batchSizes) {
            JdbcSourceConfig config = JdbcSourceConfig.builder()
                .jdbcUrl(JDBC_URL)
                .username(USERNAME)
                .password(PASSWORD)
                .batchSize(batchSize)
                .build();

            try (JdbcSourceConnector testConnector = new JdbcSourceConnector(config)) {
                List<DataRecord> records = testConnector.readAll("users")
                    .limit(batchSize)
                    .collect(Collectors.toList());

                assertThat(records).hasSize(batchSize);
            }
        }

        log.info("Pagination test passed for batch sizes: {}", batchSizes);
    }

    @Test
    @Order(9)
    void testRecordIdGeneration() throws SQLException {
        List<DataRecord> records = connector.readAll("users")
            .limit(10)
            .collect(Collectors.toList());

        assertThat(records).isNotEmpty();

        // Verify that IDs are generated from primary key
        for (DataRecord record : records) {
            assertThat(record.id()).isNotNull();
            assertThat(record.id()).isEqualTo(record.data().get("id").toString());
        }

        log.info("Record ID generation test passed");
    }

    @Test
    @Order(10)
    void testDataTypeMapping() throws SQLException {
        connector.detectSchema("users");

        List<DataRecord> records = connector.readAll("users")
            .limit(1)
            .collect(Collectors.toList());

        assertThat(records).hasSize(1);

        DataRecord record = records.get(0);
        Map<String, Object> data = record.data();

        // Verify data types
        assertThat(data.get("id")).isInstanceOf(Number.class);
        assertThat(data.get("username")).isInstanceOf(String.class);
        assertThat(data.get("email")).isInstanceOf(String.class);
        assertThat(data.get("age")).isInstanceOfAny(Integer.class, Long.class);
        assertThat(data.get("balance")).isInstanceOf(Number.class);
        assertThat(data.get("is_active")).isInstanceOf(Boolean.class);

        log.info("Data type mapping test passed");
    }

    @Test
    @Order(11)
    void testConnectionPooling() throws SQLException {
        // Execute multiple concurrent reads to test connection pooling
        List<DataRecord> records1 = connector.readAll("users").limit(100).collect(Collectors.toList());
        List<DataRecord> records2 = connector.readAll("users").limit(100).collect(Collectors.toList());
        List<DataRecord> records3 = connector.readAll("users").limit(100).collect(Collectors.toList());

        assertThat(records1).hasSize(100);
        assertThat(records2).hasSize(100);
        assertThat(records3).hasSize(100);

        log.info("Connection pooling test passed");
    }

    @Test
    @Order(12)
    void testEmptyTable() throws SQLException {
        // Create empty table
        try (Connection conn = DriverManager.getConnection(JDBC_URL, USERNAME, PASSWORD);
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE empty_table (id INT PRIMARY KEY, name VARCHAR(100))");
        }

        RecordSchema schema = connector.detectSchema("empty_table");
        assertThat(schema).isNotNull();
        assertThat(schema.fields()).hasSize(2);

        List<DataRecord> records = connector.readAll("empty_table")
            .collect(Collectors.toList());

        assertThat(records).isEmpty();

        log.info("Empty table test passed");
    }
}

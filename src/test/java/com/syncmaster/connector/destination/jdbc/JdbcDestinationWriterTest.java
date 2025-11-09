package com.syncmaster.connector.destination.jdbc;

import com.syncmaster.model.*;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.*;

/**
 * Integration test for JDBC Destination Writer using H2
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class JdbcDestinationWriterTest {
    private static final Logger log = LoggerFactory.getLogger(JdbcDestinationWriterTest.class);

    private static final String JDBC_URL = "jdbc:h2:mem:testdb;DB_CLOSE_DELAY=-1";
    private static final String USERNAME = "sa";
    private static final String PASSWORD = "";

    private JdbcDestinationWriter writer;

    @BeforeAll
    static void setupDatabase() throws SQLException {
        try (Connection conn = DriverManager.getConnection(JDBC_URL, USERNAME, PASSWORD);
             Statement stmt = conn.createStatement()) {

            stmt.execute("""
                CREATE TABLE users (
                    id BIGINT PRIMARY KEY,
                    username VARCHAR(100),
                    email VARCHAR(255),
                    age INTEGER,
                    balance DECIMAL(10, 2),
                    created_at TIMESTAMP
                )
                """);

            log.info("Test database setup complete");
        }
    }

    @BeforeEach
    void setup() {
        JdbcDestinationConfig config = JdbcDestinationConfig.builder()
            .jdbcUrl(JDBC_URL)
            .username(USERNAME)
            .password(PASSWORD)
            .tableName("users")
            .primaryKeys("id")
            .batchSize(1000)
            .build();

        writer = new JdbcDestinationWriter(config);
    }

    @AfterEach
    void teardown() throws SQLException {
        if (writer != null) {
            writer.close();
        }

        // Clean up data
        try (Connection conn = DriverManager.getConnection(JDBC_URL, USERNAME, PASSWORD);
             Statement stmt = conn.createStatement()) {
            stmt.execute("DELETE FROM users");
        }
    }

    @Test
    @Order(1)
    void testConnection() {
        assertThat(writer.testConnection()).isTrue();
        log.info("Connection test passed");
    }

    @Test
    @Order(2)
    void testInsertSingleRecord() throws SQLException {
        DataRecord record = createTestRecord(1, "user1", "user1@example.com", 25);

        writer.write(record);

        // Verify
        assertThat(countRecords()).isEqualTo(1);
        assertThat(getUser(1)).isNotNull();

        log.info("Insert single record test passed");
    }

    @Test
    @Order(3)
    void testInsertMultipleRecords() throws SQLException {
        List<DataRecord> records = IntStream.range(1, 101)
            .mapToObj(i -> createTestRecord(i, "user" + i, "user" + i + "@example.com", 20 + i))
            .collect(Collectors.toList());

        writer.write(records);

        assertThat(countRecords()).isEqualTo(100);
        log.info("Insert multiple records test passed");
    }

    @Test
    @Order(4)
    void testUpdateRecord() throws SQLException {
        // Insert first
        DataRecord insertRecord = createTestRecord(1, "user1", "user1@example.com", 25);
        writer.write(insertRecord);

        // Update
        DataRecord updateRecord = DataRecord.builder()
            .id("1")
            .source("test")
            .timestamp(Instant.now())
            .operation(OperationType.UPDATE)
            .data(Map.of(
                "id", 1L,
                "username", "updated_user",
                "email", "updated@example.com",
                "age", 30
            ))
            .build();

        writer.write(updateRecord);

        // Verify
        Map<String, Object> user = getUser(1);
        assertThat(user.get("USERNAME")).isEqualTo("updated_user");
        assertThat(user.get("EMAIL")).isEqualTo("updated@example.com");
        assertThat(user.get("AGE")).isEqualTo(30);

        log.info("Update record test passed");
    }

    @Test
    @Order(5)
    void testDeleteRecord() throws SQLException {
        // Insert first
        List<DataRecord> records = IntStream.range(1, 11)
            .mapToObj(i -> createTestRecord(i, "user" + i, "user" + i + "@example.com", 25))
            .collect(Collectors.toList());
        writer.write(records);

        assertThat(countRecords()).isEqualTo(10);

        // Delete
        DataRecord deleteRecord = DataRecord.builder()
            .id("1")
            .source("test")
            .timestamp(Instant.now())
            .operation(OperationType.DELETE)
            .data(Map.of("id", 1L))
            .build();

        writer.write(deleteRecord);

        assertThat(countRecords()).isEqualTo(9);
        assertThat(getUser(1)).isNull();

        log.info("Delete record test passed");
    }

    @Test
    @Order(6)
    void testUpsertInsert() throws SQLException {
        // Upsert non-existing record (should insert)
        DataRecord upsertRecord = DataRecord.builder()
            .id("1")
            .source("test")
            .timestamp(Instant.now())
            .operation(OperationType.UPSERT)
            .data(Map.of(
                "id", 1L,
                "username", "user1",
                "email", "user1@example.com",
                "age", 25
            ))
            .build();

        writer.write(upsertRecord);

        assertThat(countRecords()).isEqualTo(1);
        log.info("Upsert insert test passed");
    }

    @Test
    @Order(7)
    void testUpsertUpdate() throws SQLException {
        // Insert first
        writer.write(createTestRecord(1, "user1", "user1@example.com", 25));

        // Upsert existing record (should update)
        DataRecord upsertRecord = DataRecord.builder()
            .id("1")
            .source("test")
            .timestamp(Instant.now())
            .operation(OperationType.UPSERT)
            .data(Map.of(
                "id", 1L,
                "username", "updated_user",
                "email", "updated@example.com",
                "age", 30
            ))
            .build();

        writer.write(upsertRecord);

        // Should still be 1 record
        assertThat(countRecords()).isEqualTo(1);

        Map<String, Object> user = getUser(1);
        assertThat(user.get("USERNAME")).isEqualTo("updated_user");

        log.info("Upsert update test passed");
    }

    @Test
    @Order(8)
    void testBulkInsert() throws SQLException {
        List<DataRecord> records = IntStream.range(1, 1001)
            .mapToObj(i -> createTestRecord(i, "user" + i, "user" + i + "@example.com", 20 + (i % 50)))
            .collect(Collectors.toList());

        writer.write(records);

        assertThat(countRecords()).isEqualTo(1000);
        log.info("Bulk insert test passed with 1000 records");
    }

    @Test
    @Order(9)
    void testPerformanceInsert100kRecords() throws SQLException {
        List<DataRecord> records = IntStream.range(1, 100_001)
            .mapToObj(i -> createTestRecord(i, "user" + i, "user" + i + "@example.com", 20 + (i % 50)))
            .collect(Collectors.toList());

        long startTime = System.currentTimeMillis();
        writer.write(records);
        long duration = System.currentTimeMillis() - startTime;

        assertThat(countRecords()).isEqualTo(100_000);
        assertThat(duration).isLessThan(10_000); // Must complete in < 10 seconds

        log.info("Performance test passed: Inserted 100,000 records in {} ms ({} records/sec)",
            duration, (100_000 * 1000 / duration));
    }

    @Test
    @Order(10)
    void testMixedOperations() throws SQLException {
        List<DataRecord> records = new ArrayList<>();

        // Inserts
        records.addAll(IntStream.range(1, 51)
            .mapToObj(i -> createTestRecord(i, "user" + i, "user" + i + "@example.com", 25))
            .toList());

        writer.write(records);
        assertThat(countRecords()).isEqualTo(50);

        records.clear();

        // Updates
        records.addAll(IntStream.range(1, 26)
            .mapToObj(i -> DataRecord.builder()
                .id(String.valueOf(i))
                .source("test")
                .timestamp(Instant.now())
                .operation(OperationType.UPDATE)
                .data(Map.of(
                    "id", (long) i,
                    "username", "updated" + i,
                    "email", "updated" + i + "@example.com",
                    "age", 30
                ))
                .build())
            .toList());

        // Deletes
        records.addAll(IntStream.range(26, 51)
            .mapToObj(i -> DataRecord.builder()
                .id(String.valueOf(i))
                .source("test")
                .timestamp(Instant.now())
                .operation(OperationType.DELETE)
                .data(Map.of("id", (long) i))
                .build())
            .toList());

        writer.write(records);

        // Should have 25 records (50 - 25 deleted)
        assertThat(countRecords()).isEqualTo(25);

        // Verify updates
        Map<String, Object> user = getUser(1);
        assertThat(user.get("USERNAME")).isEqualTo("updated1");

        log.info("Mixed operations test passed");
    }

    // Helper methods

    private DataRecord createTestRecord(int id, String username, String email, int age) {
        return DataRecord.builder()
            .id(String.valueOf(id))
            .source("test")
            .timestamp(Instant.now())
            .operation(OperationType.INSERT)
            .data(Map.of(
                "id", (long) id,
                "username", username,
                "email", email,
                "age", age,
                "balance", 100.0 + id,
                "created_at", Timestamp.from(Instant.now())
            ))
            .build();
    }

    private long countRecords() throws SQLException {
        try (Connection conn = DriverManager.getConnection(JDBC_URL, USERNAME, PASSWORD);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM users")) {

            if (rs.next()) {
                return rs.getLong(1);
            }
            return 0;
        }
    }

    private Map<String, Object> getUser(int id) throws SQLException {
        try (Connection conn = DriverManager.getConnection(JDBC_URL, USERNAME, PASSWORD);
             PreparedStatement stmt = conn.prepareStatement("SELECT * FROM users WHERE id = ?")) {

            stmt.setInt(1, id);
            ResultSet rs = stmt.executeQuery();

            if (rs.next()) {
                Map<String, Object> user = new HashMap<>();
                ResultSetMetaData metaData = rs.getMetaData();
                for (int i = 1; i <= metaData.getColumnCount(); i++) {
                    user.put(metaData.getColumnName(i), rs.getObject(i));
                }
                return user;
            }
            return null;
        }
    }
}

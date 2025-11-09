package com.syncmaster.quality;

import com.syncmaster.model.DataRecord;
import com.syncmaster.model.OperationType;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;

class DataQualityValidatorTest {

    private DataQualityValidator validator;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        validator = new DataQualityValidator(meterRegistry);
    }

    // ==================== VALIDATION RULES TESTS ====================

    @Test
    void testNotNullRule() {
        DataRecord validRecord = createTestRecord(Map.of("name", "John"));
        DataRecord invalidRecord = createTestRecord(Map.of("other", "value"));

        var ruleSet = DataQualityValidator.builder()
            .notNull("name")
            .build();

        validator.registerRuleSet("not-null-test", ruleSet);

        var validResult = validator.validate(validRecord, "not-null-test");
        var invalidResult = validator.validate(invalidRecord, "not-null-test");

        assertThat(validResult.passed()).isTrue();
        assertThat(invalidResult.passed()).isFalse();
        assertThat(invalidResult.errors()).hasSize(1);
        assertThat(invalidResult.errors().get(0).ruleName()).isEqualTo("NOT_NULL");
    }

    @Test
    void testRangeRule() {
        DataRecord validRecord = createTestRecord(Map.of("age", 25));
        DataRecord invalidRecord = createTestRecord(Map.of("age", 150));

        var ruleSet = DataQualityValidator.builder()
            .range("age", 0, 120)
            .build();

        validator.registerRuleSet("range-test", ruleSet);

        var validResult = validator.validate(validRecord, "range-test");
        var invalidResult = validator.validate(invalidRecord, "range-test");

        assertThat(validResult.passed()).isTrue();
        assertThat(invalidResult.passed()).isFalse();
        assertThat(invalidResult.errors().get(0).ruleName()).isEqualTo("RANGE");
    }

    @Test
    void testLengthRule() {
        DataRecord validRecord = createTestRecord(Map.of("username", "john_doe"));
        DataRecord tooShort = createTestRecord(Map.of("username", "ab"));
        DataRecord tooLong = createTestRecord(Map.of("username", "a".repeat(100)));

        var ruleSet = DataQualityValidator.builder()
            .length("username", 3, 50)
            .build();

        validator.registerRuleSet("length-test", ruleSet);

        assertThat(validator.validate(validRecord, "length-test").passed()).isTrue();
        assertThat(validator.validate(tooShort, "length-test").passed()).isFalse();
        assertThat(validator.validate(tooLong, "length-test").passed()).isFalse();
    }

    @Test
    void testExactLengthRule() {
        DataRecord validRecord = createTestRecord(Map.of("code", "ABC12"));
        DataRecord invalidRecord = createTestRecord(Map.of("code", "AB12"));

        var ruleSet = DataQualityValidator.builder()
            .addRule(DataQualityValidator.exactLength("code", 5))
            .build();

        validator.registerRuleSet("exact-length-test", ruleSet);

        assertThat(validator.validate(validRecord, "exact-length-test").passed()).isTrue();
        assertThat(validator.validate(invalidRecord, "exact-length-test").passed()).isFalse();
    }

    @Test
    void testRegexRule() {
        DataRecord validRecord = createTestRecord(Map.of("phone", "555-1234"));
        DataRecord invalidRecord = createTestRecord(Map.of("phone", "abc-defg"));

        var ruleSet = DataQualityValidator.builder()
            .regex("phone", "\\d{3}-\\d{4}")
            .build();

        validator.registerRuleSet("regex-test", ruleSet);

        assertThat(validator.validate(validRecord, "regex-test").passed()).isTrue();
        assertThat(validator.validate(invalidRecord, "regex-test").passed()).isFalse();
    }

    @Test
    void testEmailRule() {
        DataRecord validRecord = createTestRecord(Map.of("email", "user@example.com"));
        DataRecord invalidRecord = createTestRecord(Map.of("email", "not-an-email"));

        var ruleSet = DataQualityValidator.builder()
            .email("email")
            .build();

        validator.registerRuleSet("email-test", ruleSet);

        assertThat(validator.validate(validRecord, "email-test").passed()).isTrue();
        assertThat(validator.validate(invalidRecord, "email-test").passed()).isFalse();
    }

    @Test
    void testEnumRule() {
        Set<Object> allowedStatuses = Set.of("active", "inactive", "pending");

        DataRecord validRecord = createTestRecord(Map.of("status", "active"));
        DataRecord invalidRecord = createTestRecord(Map.of("status", "unknown"));

        var ruleSet = DataQualityValidator.builder()
            .enumValues("status", allowedStatuses)
            .build();

        validator.registerRuleSet("enum-test", ruleSet);

        assertThat(validator.validate(validRecord, "enum-test").passed()).isTrue();
        assertThat(validator.validate(invalidRecord, "enum-test").passed()).isFalse();
    }

    @Test
    void testPositiveRule() {
        DataRecord validRecord = createTestRecord(Map.of("amount", 100.5));
        DataRecord invalidRecord = createTestRecord(Map.of("amount", -50.0));

        var ruleSet = DataQualityValidator.builder()
            .addRule(DataQualityValidator.positive("amount"))
            .build();

        validator.registerRuleSet("positive-test", ruleSet);

        assertThat(validator.validate(validRecord, "positive-test").passed()).isTrue();
        assertThat(validator.validate(invalidRecord, "positive-test").passed()).isFalse();
    }

    @Test
    void testGreaterThanRule() {
        DataRecord validRecord = createTestRecord(Map.of("score", 85));
        DataRecord invalidRecord = createTestRecord(Map.of("score", 40));

        var ruleSet = DataQualityValidator.builder()
            .addRule(DataQualityValidator.greaterThan("score", 50))
            .build();

        validator.registerRuleSet("gt-test", ruleSet);

        assertThat(validator.validate(validRecord, "gt-test").passed()).isTrue();
        assertThat(validator.validate(invalidRecord, "gt-test").passed()).isFalse();
    }

    @Test
    void testLessThanRule() {
        DataRecord validRecord = createTestRecord(Map.of("temperature", 25));
        DataRecord invalidRecord = createTestRecord(Map.of("temperature", 150));

        var ruleSet = DataQualityValidator.builder()
            .addRule(DataQualityValidator.lessThan("temperature", 100))
            .build();

        validator.registerRuleSet("lt-test", ruleSet);

        assertThat(validator.validate(validRecord, "lt-test").passed()).isTrue();
        assertThat(validator.validate(invalidRecord, "lt-test").passed()).isFalse();
    }

    @Test
    void testCustomRule() {
        DataRecord validRecord = createTestRecord(Map.of("password", "Secure123!"));
        DataRecord invalidRecord = createTestRecord(Map.of("password", "weak"));

        var ruleSet = DataQualityValidator.builder()
            .addRule(DataQualityValidator.custom(
                "password",
                "PASSWORD_STRENGTH",
                record -> {
                    String pwd = (String) record.getField("password");
                    return pwd != null && pwd.length() >= 8 &&
                           pwd.matches(".*[A-Z].*") &&
                           pwd.matches(".*[0-9].*");
                },
                "Password must be at least 8 characters with uppercase and numbers"
            ))
            .build();

        validator.registerRuleSet("custom-test", ruleSet);

        assertThat(validator.validate(validRecord, "custom-test").passed()).isTrue();
        assertThat(validator.validate(invalidRecord, "custom-test").passed()).isFalse();
    }

    @Test
    void testMultipleRules() {
        DataRecord validRecord = createTestRecord(Map.of(
            "email", "user@example.com",
            "age", 25,
            "username", "john_doe"
        ));

        DataRecord invalidRecord = createTestRecord(Map.of(
            "email", "invalid",
            "age", 200,
            "username", "ab"
        ));

        var ruleSet = DataQualityValidator.builder()
            .email("email")
            .range("age", 0, 120)
            .length("username", 3, 50)
            .build();

        validator.registerRuleSet("multi-test", ruleSet);

        var validResult = validator.validate(validRecord, "multi-test");
        var invalidResult = validator.validate(invalidRecord, "multi-test");

        assertThat(validResult.passed()).isTrue();
        assertThat(invalidResult.passed()).isFalse();
        assertThat(invalidResult.errors()).hasSize(3);
    }

    // ==================== BATCH VALIDATION TESTS ====================

    @Test
    void testValidateBatch() {
        List<DataRecord> records = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            records.add(createTestRecord(Map.of(
                "email", i % 2 == 0 ? "user" + i + "@example.com" : "invalid",
                "age", i
            )));
        }

        var ruleSet = DataQualityValidator.builder()
            .email("email")
            .range("age", 0, 120)
            .build();

        validator.registerRuleSet("batch-test", ruleSet);

        List<DataQualityValidator.ValidationResult> results = validator.validateBatch(records, "batch-test");

        assertThat(results).hasSize(100);
        long passed = results.stream().filter(DataQualityValidator.ValidationResult::passed).count();
        assertThat(passed).isEqualTo(50); // Only even indices pass email validation
    }

    // ==================== DATA PROFILING TESTS ====================

    @Test
    void testProfileField() {
        List<DataRecord> records = Arrays.asList(
            createTestRecord(Map.of("age", 25)),
            createTestRecord(Map.of("age", 30)),
            createTestRecord(Map.of("age", 35)),
            createTestRecord(Map.of("age", 40)),
            createTestRecord(Map.of("other", "value")) // null age
        );

        var profile = validator.profileField(records, "age");

        assertThat(profile.fieldName()).isEqualTo("age");
        assertThat(profile.totalCount()).isEqualTo(5);
        assertThat(profile.nullCount()).isEqualTo(1);
        assertThat(profile.min()).isEqualTo(25.0);
        assertThat(profile.max()).isEqualTo(40.0);
        assertThat(profile.avg()).isEqualTo(32.5);
        assertThat(profile.uniqueCount()).isEqualTo(4);
        assertThat(profile.nullPercentage()).isEqualTo(20.0);
    }

    @Test
    void testProfileFields() {
        List<DataRecord> records = Arrays.asList(
            createTestRecord(Map.of("age", 25, "score", 85.5)),
            createTestRecord(Map.of("age", 30, "score", 90.0)),
            createTestRecord(Map.of("age", 35, "score", 75.5))
        );

        Map<String, DataQualityValidator.FieldProfile> profiles =
            validator.profileFields(records, "age", "score");

        assertThat(profiles).hasSize(2);
        assertThat(profiles.get("age").min()).isEqualTo(25.0);
        assertThat(profiles.get("score").max()).isEqualTo(90.0);
    }

    @Test
    void testProfileAllFields() {
        List<DataRecord> records = Arrays.asList(
            createTestRecord(Map.of("field1", 10, "field2", "A", "field3", 100.5)),
            createTestRecord(Map.of("field1", 20, "field2", "B", "field3", 200.5))
        );

        Map<String, DataQualityValidator.FieldProfile> profiles = validator.profileAllFields(records);

        assertThat(profiles).hasSize(3);
        assertThat(profiles).containsKeys("field1", "field2", "field3");
    }

    @Test
    void testProfileFieldWithNonNumericData() {
        List<DataRecord> records = Arrays.asList(
            createTestRecord(Map.of("name", "Alice")),
            createTestRecord(Map.of("name", "Bob")),
            createTestRecord(Map.of("name", "Alice"))
        );

        var profile = validator.profileField(records, "name");

        assertThat(profile.min()).isNull();
        assertThat(profile.max()).isNull();
        assertThat(profile.avg()).isNull();
        assertThat(profile.uniqueCount()).isEqualTo(2);
    }

    // ==================== ROW COUNT RECONCILIATION TESTS ====================

    @Test
    void testReconcileRowCountMatched() {
        var result = validator.reconcileRowCount(1000, 1000);

        assertThat(result.matched()).isTrue();
        assertThat(result.difference()).isEqualTo(0);
        assertThat(result.matchPercentage()).isEqualTo(100.0);
    }

    @Test
    void testReconcileRowCountMismatch() {
        var result = validator.reconcileRowCount(1000, 950);

        assertThat(result.matched()).isFalse();
        assertThat(result.sourceCount()).isEqualTo(1000);
        assertThat(result.destinationCount()).isEqualTo(950);
        assertThat(result.difference()).isEqualTo(50);
        assertThat(result.matchPercentage()).isEqualTo(95.0);
    }

    // ==================== STATISTICS COMPARISON TESTS ====================

    @Test
    void testCompareStatisticsMatched() {
        var sourceProfile = new DataQualityValidator.FieldProfile(
            "age", 100, 5, 18.0, 65.0, 35.5, 47, 5.0
        );

        var destProfile = new DataQualityValidator.FieldProfile(
            "age", 100, 5, 18.0, 65.0, 35.5, 47, 5.0
        );

        var comparison = validator.compareStatistics(sourceProfile, destProfile);

        assertThat(comparison.matched()).isTrue();
        assertThat(comparison.differences()).isEmpty();
    }

    @Test
    void testCompareStatisticsMismatch() {
        var sourceProfile = new DataQualityValidator.FieldProfile(
            "age", 100, 5, 18.0, 65.0, 35.5, 47, 5.0
        );

        var destProfile = new DataQualityValidator.FieldProfile(
            "age", 95, 3, 18.0, 60.0, 34.0, 45, 3.2
        );

        var comparison = validator.compareStatistics(sourceProfile, destProfile);

        assertThat(comparison.matched()).isFalse();
        assertThat(comparison.differences()).isNotEmpty();
        assertThat(comparison.differences()).contains(
            "Total count mismatch",
            "Null count mismatch",
            "Unique count mismatch",
            "Max value mismatch",
            "Average value mismatch"
        );
    }

    // ==================== CHECKSUM VALIDATION TESTS ====================

    @Test
    void testCalculateChecksum() {
        List<DataRecord> records = Arrays.asList(
            createTestRecord(Map.of("id", 1, "name", "Alice")),
            createTestRecord(Map.of("id", 2, "name", "Bob"))
        );

        String checksum = validator.calculateChecksum(records);

        assertThat(checksum).isNotNull();
        assertThat(checksum).isNotEmpty();
        assertThat(checksum).hasSize(64); // SHA-256 produces 64 hex characters
    }

    @Test
    void testCalculateChecksumConsistency() {
        List<DataRecord> records1 = Arrays.asList(
            createTestRecord(Map.of("id", 1, "name", "Alice")),
            createTestRecord(Map.of("id", 2, "name", "Bob"))
        );

        List<DataRecord> records2 = Arrays.asList(
            createTestRecord(Map.of("id", 1, "name", "Alice")),
            createTestRecord(Map.of("id", 2, "name", "Bob"))
        );

        String checksum1 = validator.calculateChecksum(records1);
        String checksum2 = validator.calculateChecksum(records2);

        assertThat(checksum1).isEqualTo(checksum2);
    }

    @Test
    void testCalculateChecksumDifferent() {
        List<DataRecord> records1 = Arrays.asList(
            createTestRecord(Map.of("id", 1, "name", "Alice"))
        );

        List<DataRecord> records2 = Arrays.asList(
            createTestRecord(Map.of("id", 1, "name", "Bob"))
        );

        String checksum1 = validator.calculateChecksum(records1);
        String checksum2 = validator.calculateChecksum(records2);

        assertThat(checksum1).isNotEqualTo(checksum2);
    }

    @Test
    void testValidateChecksumMatched() {
        String checksum1 = "abc123";
        String checksum2 = "abc123";

        var result = validator.validateChecksum(checksum1, checksum2);

        assertThat(result.matched()).isTrue();
    }

    @Test
    void testValidateChecksumMismatch() {
        String checksum1 = "abc123";
        String checksum2 = "def456";

        var result = validator.validateChecksum(checksum1, checksum2);

        assertThat(result.matched()).isFalse();
    }

    // ==================== QUALITY SCORING TESTS ====================

    @Test
    void testCalculateQualityScorePerfect() {
        List<DataQualityValidator.ValidationResult> results = Arrays.asList(
            new DataQualityValidator.ValidationResult("1", true, List.of()),
            new DataQualityValidator.ValidationResult("2", true, List.of()),
            new DataQualityValidator.ValidationResult("3", true, List.of())
        );

        var score = validator.calculateQualityScore(results);

        assertThat(score.score()).isEqualTo(100.0);
        assertThat(score.passedRecords()).isEqualTo(3);
        assertThat(score.failedRecords()).isEqualTo(0);
    }

    @Test
    void testCalculateQualityScorePartial() {
        List<DataQualityValidator.ValidationResult> results = Arrays.asList(
            new DataQualityValidator.ValidationResult("1", true, List.of()),
            new DataQualityValidator.ValidationResult("2", false,
                List.of(new DataQualityValidator.ValidationError("field", "RULE", "error"))),
            new DataQualityValidator.ValidationResult("3", true, List.of()),
            new DataQualityValidator.ValidationResult("4", false,
                List.of(new DataQualityValidator.ValidationError("field", "RULE", "error")))
        );

        var score = validator.calculateQualityScore(results);

        assertThat(score.score()).isEqualTo(50.0);
        assertThat(score.passedRecords()).isEqualTo(2);
        assertThat(score.failedRecords()).isEqualTo(2);
    }

    @Test
    void testGenerateQualityReport() {
        List<DataRecord> records = Arrays.asList(
            createTestRecord(Map.of("email", "user1@example.com", "age", 25)),
            createTestRecord(Map.of("email", "user2@example.com", "age", 30)),
            createTestRecord(Map.of("email", "invalid", "age", 35))
        );

        var ruleSet = DataQualityValidator.builder()
            .email("email")
            .range("age", 0, 120)
            .build();

        validator.registerRuleSet("report-test", ruleSet);

        var report = validator.generateQualityReport(records, "report-test");

        assertThat(report.totalRecords()).isEqualTo(3);
        assertThat(report.qualityScore().failedRecords()).isEqualTo(1);
        assertThat(report.fieldProfiles()).hasSize(2);
    }

    // ==================== PERFORMANCE TESTS ====================

    @Test
    void testPerformance100KRecordsPerSecond() throws Exception {
        int recordCount = 100_000;
        List<DataRecord> records = new ArrayList<>();

        for (int i = 0; i < recordCount; i++) {
            records.add(createTestRecord(Map.of(
                "email", "user" + i + "@example.com",
                "age", 20 + (i % 50),
                "username", "user_" + i
            )));
        }

        var ruleSet = DataQualityValidator.builder()
            .email("email")
            .range("age", 0, 120)
            .length("username", 3, 50)
            .build();

        validator.registerRuleSet("performance-test", ruleSet);

        long startTime = System.currentTimeMillis();
        List<DataQualityValidator.ValidationResult> results = validator.validateBatch(records, "performance-test");
        long endTime = System.currentTimeMillis();

        long duration = endTime - startTime;
        double recordsPerSecond = (recordCount / (duration / 1000.0));

        System.out.println("Validated " + recordCount + " records in " + duration + "ms");
        System.out.println("Throughput: " + String.format("%.0f", recordsPerSecond) + " records/second");

        assertThat(results).hasSize(recordCount);
        assertThat(recordsPerSecond).isGreaterThan(100_000); // Must exceed 100K records/second
    }

    @Test
    void testConcurrentValidations() throws Exception {
        int threads = 10;
        int recordsPerThread = 10_000;
        CountDownLatch latch = new CountDownLatch(threads);

        var ruleSet = DataQualityValidator.builder()
            .email("email")
            .range("age", 0, 120)
            .build();

        validator.registerRuleSet("concurrent-test", ruleSet);

        ExecutorService executor = Executors.newFixedThreadPool(threads);

        for (int t = 0; t < threads; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    for (int i = 0; i < recordsPerThread; i++) {
                        DataRecord record = createTestRecord(Map.of(
                            "email", "user" + threadId + "_" + i + "@example.com",
                            "age", 25
                        ));
                        validator.validate(record, "concurrent-test");
                    }
                } finally {
                    latch.countDown();
                }
            });
        }

        assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
        executor.shutdown();

        DataQualityValidator.ValidationStats stats = validator.getStats();
        assertThat(stats.recordsValidated()).isGreaterThanOrEqualTo(threads * recordsPerThread);
    }

    // ==================== ERROR HANDLING TESTS ====================

    @Test
    void testRuleSetNotFound() {
        DataRecord record = createTestRecord(Map.of("field", "value"));

        assertThatThrownBy(() -> validator.validate(record, "non-existent"))
            .isInstanceOf(ValidationException.class)
            .hasMessageContaining("Rule set not found");
    }

    @Test
    void testInvalidDataTypeHandling() {
        DataRecord record = createTestRecord(Map.of("age", "not-a-number"));

        var ruleSet = DataQualityValidator.builder()
            .range("age", 0, 120)
            .build();

        validator.registerRuleSet("invalid-type-test", ruleSet);

        var result = validator.validate(record, "invalid-type-test");

        // Should fail validation gracefully
        assertThat(result.passed()).isFalse();
    }

    // ==================== HELPER METHODS ====================

    private DataRecord createTestRecord(Map<String, Object> data) {
        return DataRecord.builder()
            .id(UUID.randomUUID().toString())
            .source("test")
            .operation(OperationType.READ)
            .data(data)
            .build();
    }
}

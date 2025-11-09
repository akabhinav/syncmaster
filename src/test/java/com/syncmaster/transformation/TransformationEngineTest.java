package com.syncmaster.transformation;

import com.syncmaster.model.DataRecord;
import com.syncmaster.model.OperationType;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;

class TransformationEngineTest {

    private TransformationEngine engine;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        engine = new TransformationEngine(meterRegistry);
    }

    // ==================== FIELD OPERATIONS TESTS ====================

    @Test
    void testSelect() {
        DataRecord record = createTestRecord(Map.of(
            "field1", "value1",
            "field2", "value2",
            "field3", "value3"
        ));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.select("field1", "field3"))
            .build();

        engine.registerPipeline("select-test", pipeline);
        DataRecord result = engine.transform(record, "select-test");

        assertThat(result.hasField("field1")).isTrue();
        assertThat(result.hasField("field2")).isFalse();
        assertThat(result.hasField("field3")).isTrue();
        assertThat(result.data()).hasSize(2);
    }

    @Test
    void testRename() {
        DataRecord record = createTestRecord(Map.of("oldName", "value"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.rename("oldName", "newName"))
            .build();

        engine.registerPipeline("rename-test", pipeline);
        DataRecord result = engine.transform(record, "rename-test");

        assertThat(result.hasField("oldName")).isFalse();
        assertThat(result.hasField("newName")).isTrue();
        assertThat(result.getField("newName")).isEqualTo("value");
    }

    @Test
    void testRemove() {
        DataRecord record = createTestRecord(Map.of(
            "keep", "value1",
            "remove1", "value2",
            "remove2", "value3"
        ));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.remove("remove1", "remove2"))
            .build();

        engine.registerPipeline("remove-test", pipeline);
        DataRecord result = engine.transform(record, "remove-test");

        assertThat(result.hasField("keep")).isTrue();
        assertThat(result.hasField("remove1")).isFalse();
        assertThat(result.hasField("remove2")).isFalse();
        assertThat(result.data()).hasSize(1);
    }

    @Test
    void testAdd() {
        DataRecord record = createTestRecord(Map.of("firstName", "John", "lastName", "Doe"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.add("fullName", r ->
                r.getField("firstName") + " " + r.getField("lastName")))
            .build();

        engine.registerPipeline("add-test", pipeline);
        DataRecord result = engine.transform(record, "add-test");

        assertThat(result.getField("fullName")).isEqualTo("John Doe");
    }

    @Test
    void testSplit() {
        DataRecord record = createTestRecord(Map.of("fullName", "John,Doe,Smith"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.split("fullName", ",", "firstName", "lastName", "middleName"))
            .build();

        engine.registerPipeline("split-test", pipeline);
        DataRecord result = engine.transform(record, "split-test");

        assertThat(result.getField("firstName")).isEqualTo("John");
        assertThat(result.getField("lastName")).isEqualTo("Doe");
        assertThat(result.getField("middleName")).isEqualTo("Smith");
    }

    @Test
    void testMerge() {
        DataRecord record = createTestRecord(Map.of(
            "field1", "value1",
            "field2", "value2",
            "field3", "value3"
        ));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.merge("merged", "-", "field1", "field2", "field3"))
            .build();

        engine.registerPipeline("merge-test", pipeline);
        DataRecord result = engine.transform(record, "merge-test");

        assertThat(result.getField("merged")).isEqualTo("value1-value2-value3");
    }

    // ==================== STRING FUNCTIONS TESTS ====================

    @Test
    void testUpper() {
        DataRecord record = createTestRecord(Map.of("text", "hello world"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.upper("text"))
            .build();

        engine.registerPipeline("upper-test", pipeline);
        DataRecord result = engine.transform(record, "upper-test");

        assertThat(result.getField("text")).isEqualTo("HELLO WORLD");
    }

    @Test
    void testLower() {
        DataRecord record = createTestRecord(Map.of("text", "HELLO WORLD"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.lower("text"))
            .build();

        engine.registerPipeline("lower-test", pipeline);
        DataRecord result = engine.transform(record, "lower-test");

        assertThat(result.getField("text")).isEqualTo("hello world");
    }

    @Test
    void testTrim() {
        DataRecord record = createTestRecord(Map.of("text", "  hello  "));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.trim("text"))
            .build();

        engine.registerPipeline("trim-test", pipeline);
        DataRecord result = engine.transform(record, "trim-test");

        assertThat(result.getField("text")).isEqualTo("hello");
    }

    @Test
    void testSubstring() {
        DataRecord record = createTestRecord(Map.of("text", "Hello World"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.substring("text", 0, 5))
            .build();

        engine.registerPipeline("substring-test", pipeline);
        DataRecord result = engine.transform(record, "substring-test");

        assertThat(result.getField("text")).isEqualTo("Hello");
    }

    @Test
    void testConcat() {
        DataRecord record = createTestRecord(Map.of("text", "Hello"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.concat("text", " World"))
            .build();

        engine.registerPipeline("concat-test", pipeline);
        DataRecord result = engine.transform(record, "concat-test");

        assertThat(result.getField("text")).isEqualTo("Hello World");
    }

    @Test
    void testReplace() {
        DataRecord record = createTestRecord(Map.of("text", "Hello World"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.replace("text", "World", "Universe"))
            .build();

        engine.registerPipeline("replace-test", pipeline);
        DataRecord result = engine.transform(record, "replace-test");

        assertThat(result.getField("text")).isEqualTo("Hello Universe");
    }

    @Test
    void testRegex() {
        DataRecord record = createTestRecord(Map.of("text", "Hello123World456"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.regex("text", "\\d+", "X"))
            .build();

        engine.registerPipeline("regex-test", pipeline);
        DataRecord result = engine.transform(record, "regex-test");

        assertThat(result.getField("text")).isEqualTo("HelloXWorldX");
    }

    @Test
    void testRegexExtract() {
        DataRecord record = createTestRecord(Map.of("email", "user@example.com"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.regexExtract("email", "(.+)@(.+)", 1))
            .build();

        engine.registerPipeline("regex-extract-test", pipeline);
        DataRecord result = engine.transform(record, "regex-extract-test");

        assertThat(result.getField("email")).isEqualTo("user");
    }

    // ==================== NUMERIC FUNCTIONS TESTS ====================

    @Test
    void testRound() {
        DataRecord record = createTestRecord(Map.of("number", 3.14159));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.round("number", 2))
            .build();

        engine.registerPipeline("round-test", pipeline);
        DataRecord result = engine.transform(record, "round-test");

        assertThat(result.getField("number")).isEqualTo(3.14);
    }

    @Test
    void testFloor() {
        DataRecord record = createTestRecord(Map.of("number", 3.7));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.floor("number"))
            .build();

        engine.registerPipeline("floor-test", pipeline);
        DataRecord result = engine.transform(record, "floor-test");

        assertThat(result.getField("number")).isEqualTo(3.0);
    }

    @Test
    void testCeil() {
        DataRecord record = createTestRecord(Map.of("number", 3.2));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.ceil("number"))
            .build();

        engine.registerPipeline("ceil-test", pipeline);
        DataRecord result = engine.transform(record, "ceil-test");

        assertThat(result.getField("number")).isEqualTo(4.0);
    }

    @Test
    void testAbs() {
        DataRecord record = createTestRecord(Map.of("number", -42.5));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.abs("number"))
            .build();

        engine.registerPipeline("abs-test", pipeline);
        DataRecord result = engine.transform(record, "abs-test");

        assertThat(result.getField("number")).isEqualTo(42.5);
    }

    @Test
    void testAddNumeric() {
        DataRecord record = createTestRecord(Map.of("number", 10.0));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.add("number", 5.0))
            .build();

        engine.registerPipeline("add-numeric-test", pipeline);
        DataRecord result = engine.transform(record, "add-numeric-test");

        assertThat(result.getField("number")).isEqualTo(15.0);
    }

    @Test
    void testMultiply() {
        DataRecord record = createTestRecord(Map.of("number", 10.0));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.multiply("number", 2.0))
            .build();

        engine.registerPipeline("multiply-test", pipeline);
        DataRecord result = engine.transform(record, "multiply-test");

        assertThat(result.getField("number")).isEqualTo(20.0);
    }

    @Test
    void testMathOp() {
        DataRecord record = createTestRecord(Map.of("field1", 10.0, "field2", 3.0));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.mathOp("result", "field1", "field2", (a, b) -> a / b))
            .build();

        engine.registerPipeline("mathop-test", pipeline);
        DataRecord result = engine.transform(record, "mathop-test");

        assertThat(result.getField("result")).isEqualTo(10.0 / 3.0);
    }

    // ==================== DATE FUNCTIONS TESTS ====================

    @Test
    void testFormatDate() {
        Instant instant = Instant.parse("2024-01-15T10:30:00Z");
        DataRecord record = createTestRecord(Map.of("date", instant));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.formatDate("date", "yyyy-MM-dd"))
            .build();

        engine.registerPipeline("format-date-test", pipeline);
        DataRecord result = engine.transform(record, "format-date-test");

        assertThat(result.getField("date").toString()).startsWith("2024-01-15");
    }

    @Test
    void testExtractDate() {
        Instant instant = Instant.parse("2024-01-15T10:30:45Z");
        DataRecord record = createTestRecord(Map.of("date", instant));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.extractDate("date", "year", TransformationEngine.DateComponent.YEAR))
            .addTransformation(TransformationEngine.extractDate("date", "month", TransformationEngine.DateComponent.MONTH))
            .addTransformation(TransformationEngine.extractDate("date", "day", TransformationEngine.DateComponent.DAY))
            .build();

        engine.registerPipeline("extract-date-test", pipeline);
        DataRecord result = engine.transform(record, "extract-date-test");

        assertThat(result.getField("year")).isEqualTo(2024);
        assertThat(result.getField("month")).isEqualTo(1);
        assertThat(result.getField("day")).isEqualTo(15);
    }

    @Test
    void testAddDate() {
        Instant instant = Instant.parse("2024-01-15T10:30:00Z");
        DataRecord record = createTestRecord(Map.of("date", instant));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.addDate("date", 5, ChronoUnit.DAYS))
            .build();

        engine.registerPipeline("add-date-test", pipeline);
        DataRecord result = engine.transform(record, "add-date-test");

        Instant expected = instant.plus(5, ChronoUnit.DAYS);
        assertThat(result.getField("date")).isEqualTo(expected);
    }

    @Test
    void testSubtractDate() {
        Instant instant = Instant.parse("2024-01-15T10:30:00Z");
        DataRecord record = createTestRecord(Map.of("date", instant));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.subtractDate("date", 3, ChronoUnit.HOURS))
            .build();

        engine.registerPipeline("subtract-date-test", pipeline);
        DataRecord result = engine.transform(record, "subtract-date-test");

        Instant expected = instant.minus(3, ChronoUnit.HOURS);
        assertThat(result.getField("date")).isEqualTo(expected);
    }

    @Test
    void testConvertTimezone() {
        Instant instant = Instant.parse("2024-01-15T10:30:00Z");
        DataRecord record = createTestRecord(Map.of("date", instant));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.convertTimezone("date", "UTC", "America/New_York"))
            .build();

        engine.registerPipeline("convert-timezone-test", pipeline);
        DataRecord result = engine.transform(record, "convert-timezone-test");

        assertThat(result.getField("date")).isInstanceOf(Instant.class);
    }

    // ==================== CONDITIONAL LOGIC TESTS ====================

    @Test
    void testIfThenElse() {
        DataRecord record = createTestRecord(Map.of("score", 85));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.ifThenElse(
                "grade",
                r -> ((Number) r.getField("score")).intValue() >= 80,
                r -> "A",
                r -> "B"
            ))
            .build();

        engine.registerPipeline("if-then-else-test", pipeline);
        DataRecord result = engine.transform(record, "if-then-else-test");

        assertThat(result.getField("grade")).isEqualTo("A");
    }

    @Test
    void testCaseWhen() {
        DataRecord record = createTestRecord(Map.of("score", 75));

        var conditions = List.of(
            new TransformationEngine.CaseCondition(
                r -> ((Number) r.getField("score")).intValue() >= 90,
                r -> "A"
            ),
            new TransformationEngine.CaseCondition(
                r -> ((Number) r.getField("score")).intValue() >= 80,
                r -> "B"
            ),
            new TransformationEngine.CaseCondition(
                r -> ((Number) r.getField("score")).intValue() >= 70,
                r -> "C"
            )
        );

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.caseWhen("grade", conditions, r -> "F"))
            .build();

        engine.registerPipeline("case-when-test", pipeline);
        DataRecord result = engine.transform(record, "case-when-test");

        assertThat(result.getField("grade")).isEqualTo("C");
    }

    @Test
    void testCoalesce() {
        DataRecord record = createTestRecord(Map.of("field2", null, "field3", "value3"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.coalesce("result", "field1", "field2", "field3"))
            .build();

        engine.registerPipeline("coalesce-test", pipeline);
        DataRecord result = engine.transform(record, "coalesce-test");

        assertThat(result.getField("result")).isEqualTo("value3");
    }

    // ==================== TYPE CONVERSION TESTS ====================

    @Test
    void testCastToInteger() {
        DataRecord record = createTestRecord(Map.of("number", "42"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.cast("number", Integer.class))
            .build();

        engine.registerPipeline("cast-int-test", pipeline);
        DataRecord result = engine.transform(record, "cast-int-test");

        assertThat(result.getField("number")).isEqualTo(42);
    }

    @Test
    void testCastToDouble() {
        DataRecord record = createTestRecord(Map.of("number", "3.14"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.cast("number", Double.class))
            .build();

        engine.registerPipeline("cast-double-test", pipeline);
        DataRecord result = engine.transform(record, "cast-double-test");

        assertThat(result.getField("number")).isEqualTo(3.14);
    }

    @Test
    void testCastToBoolean() {
        DataRecord record = createTestRecord(Map.of("flag", "true"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.cast("flag", Boolean.class))
            .build();

        engine.registerPipeline("cast-boolean-test", pipeline);
        DataRecord result = engine.transform(record, "cast-boolean-test");

        assertThat(result.getField("flag")).isEqualTo(true);
    }

    // ==================== FILTERING TESTS ====================

    @Test
    void testFilterFieldEquals() {
        DataRecord record = createTestRecord(Map.of("status", "active"));

        var pipeline = TransformationEngine.builder()
            .filter(TransformationEngine.fieldEquals("status", "active"))
            .build();

        engine.registerPipeline("filter-equals-test", pipeline);
        DataRecord result = engine.transform(record, "filter-equals-test");

        assertThat(result).isNotNull();
    }

    @Test
    void testFilterFieldGreaterThan() {
        DataRecord record = createTestRecord(Map.of("value", 100));

        var pipeline = TransformationEngine.builder()
            .filter(TransformationEngine.fieldGreaterThan("value", 50))
            .build();

        engine.registerPipeline("filter-gt-test", pipeline);
        DataRecord result = engine.transform(record, "filter-gt-test");

        assertThat(result).isNotNull();
    }

    @Test
    void testFilterFieldLessThan() {
        DataRecord record = createTestRecord(Map.of("value", 30));

        var pipeline = TransformationEngine.builder()
            .filter(TransformationEngine.fieldLessThan("value", 50))
            .build();

        engine.registerPipeline("filter-lt-test", pipeline);
        DataRecord result = engine.transform(record, "filter-lt-test");

        assertThat(result).isNotNull();
    }

    @Test
    void testFilterFieldIsNull() {
        DataRecord record = createTestRecord(Map.of("other", "value"));

        var pipeline = TransformationEngine.builder()
            .filter(TransformationEngine.fieldIsNull("missing"))
            .build();

        engine.registerPipeline("filter-null-test", pipeline);
        DataRecord result = engine.transform(record, "filter-null-test");

        assertThat(result).isNotNull();
    }

    @Test
    void testFilterFieldIsNotNull() {
        DataRecord record = createTestRecord(Map.of("field", "value"));

        var pipeline = TransformationEngine.builder()
            .filter(TransformationEngine.fieldIsNotNull("field"))
            .build();

        engine.registerPipeline("filter-not-null-test", pipeline);
        DataRecord result = engine.transform(record, "filter-not-null-test");

        assertThat(result).isNotNull();
    }

    @Test
    void testFilterFiltersOutRecord() {
        DataRecord record = createTestRecord(Map.of("status", "inactive"));

        var pipeline = TransformationEngine.builder()
            .filter(TransformationEngine.fieldEquals("status", "active"))
            .build();

        engine.registerPipeline("filter-out-test", pipeline);
        DataRecord result = engine.transform(record, "filter-out-test");

        assertThat(result).isNull();
    }

    // ==================== COMPLEX PIPELINE TESTS ====================

    @Test
    void testComplexPipeline() {
        DataRecord record = createTestRecord(Map.of(
            "firstName", "  john  ",
            "lastName", "  DOE  ",
            "email", "JOHN.DOE@EXAMPLE.COM",
            "age", "30",
            "score", 85.567
        ));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.trim("firstName"))
            .addTransformation(TransformationEngine.trim("lastName"))
            .addTransformation(TransformationEngine.lower("firstName"))
            .addTransformation(TransformationEngine.lower("lastName"))
            .addTransformation(TransformationEngine.lower("email"))
            .addTransformation(TransformationEngine.cast("age", Integer.class))
            .addTransformation(TransformationEngine.round("score", 2))
            .addTransformation(TransformationEngine.add("fullName", r ->
                r.getField("firstName") + " " + r.getField("lastName")))
            .filter(TransformationEngine.fieldGreaterThan("score", 80.0))
            .build();

        engine.registerPipeline("complex-test", pipeline);
        DataRecord result = engine.transform(record, "complex-test");

        assertThat(result).isNotNull();
        assertThat(result.getField("firstName")).isEqualTo("john");
        assertThat(result.getField("lastName")).isEqualTo("doe");
        assertThat(result.getField("email")).isEqualTo("john.doe@example.com");
        assertThat(result.getField("age")).isEqualTo(30);
        assertThat(result.getField("score")).isEqualTo(85.57);
        assertThat(result.getField("fullName")).isEqualTo("john doe");
    }

    // ==================== BATCH TRANSFORMATION TESTS ====================

    @Test
    void testTransformBatch() {
        List<DataRecord> records = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            records.add(createTestRecord(Map.of("value", i)));
        }

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.multiply("value", 2.0))
            .build();

        engine.registerPipeline("batch-test", pipeline);
        List<DataRecord> results = engine.transformBatch(records, "batch-test");

        assertThat(results).hasSize(100);
        for (int i = 0; i < 100; i++) {
            assertThat(results.get(i).getField("value")).isEqualTo(i * 2.0);
        }
    }

    // ==================== PERFORMANCE TESTS ====================

    @Test
    void testPerformance100KRecordsPerSecond() throws Exception {
        int recordCount = 100_000;
        List<DataRecord> records = new ArrayList<>();
        for (int i = 0; i < recordCount; i++) {
            records.add(createTestRecord(Map.of(
                "name", "User" + i,
                "value", i * 1.5,
                "status", i % 2 == 0 ? "active" : "inactive"
            )));
        }

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.upper("name"))
            .addTransformation(TransformationEngine.round("value", 2))
            .filter(TransformationEngine.fieldEquals("status", "active"))
            .build();

        engine.registerPipeline("performance-test", pipeline);

        long startTime = System.currentTimeMillis();
        List<DataRecord> results = engine.transformBatch(records, "performance-test");
        long endTime = System.currentTimeMillis();

        long duration = endTime - startTime;
        double recordsPerSecond = (recordCount / (duration / 1000.0));

        System.out.println("Transformed " + recordCount + " records in " + duration + "ms");
        System.out.println("Throughput: " + String.format("%.0f", recordsPerSecond) + " records/second");

        assertThat(results).hasSizeLessThanOrEqualTo(recordCount);
        assertThat(recordsPerSecond).isGreaterThan(100_000); // Must exceed 100K records/second
    }

    @Test
    void testConcurrentTransformations() throws Exception {
        int threads = 10;
        int recordsPerThread = 10_000;
        CountDownLatch latch = new CountDownLatch(threads);

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.upper("name"))
            .addTransformation(TransformationEngine.multiply("value", 2.0))
            .build();

        engine.registerPipeline("concurrent-test", pipeline);

        ExecutorService executor = Executors.newFixedThreadPool(threads);

        for (int t = 0; t < threads; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    for (int i = 0; i < recordsPerThread; i++) {
                        DataRecord record = createTestRecord(Map.of(
                            "name", "Thread" + threadId + "Record" + i,
                            "value", i
                        ));
                        engine.transform(record, "concurrent-test");
                    }
                } finally {
                    latch.countDown();
                }
            });
        }

        assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
        executor.shutdown();

        TransformationEngine.TransformationStats stats = engine.getStats();
        assertThat(stats.recordsTransformed()).isGreaterThanOrEqualTo(threads * recordsPerThread);
    }

    // ==================== ERROR HANDLING TESTS ====================

    @Test
    void testTransformationErrorHandling() {
        DataRecord record = createTestRecord(Map.of("number", "not-a-number"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.cast("number", Integer.class))
            .build();

        engine.registerPipeline("error-test", pipeline);

        assertThatThrownBy(() -> engine.transform(record, "error-test"))
            .isInstanceOf(TransformationException.class);
    }

    @Test
    void testPipelineNotFound() {
        DataRecord record = createTestRecord(Map.of("field", "value"));

        assertThatThrownBy(() -> engine.transform(record, "non-existent"))
            .isInstanceOf(TransformationException.class)
            .hasMessageContaining("Pipeline not found");
    }

    @Test
    void testNullFieldHandling() {
        DataRecord record = createTestRecord(Map.of("field1", "value"));

        var pipeline = TransformationEngine.builder()
            .addTransformation(TransformationEngine.upper("field2")) // field2 doesn't exist
            .build();

        engine.registerPipeline("null-field-test", pipeline);
        DataRecord result = engine.transform(record, "null-field-test");

        assertThat(result).isNotNull();
        assertThat(result.hasField("field2")).isFalse();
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

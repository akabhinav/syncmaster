package com.syncmaster.connector.source.file;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.syncmaster.model.DataRecord;
import com.syncmaster.model.RecordSchema;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.Files;
import java.util.*;
import java.util.stream.Collectors;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.*;

/**
 * Comprehensive tests for File Source Connectors (CSV, JSON, Parquet)
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class FileSourceConnectorTest {
    private static final Logger log = LoggerFactory.getLogger(FileSourceConnectorTest.class);

    @TempDir
    java.nio.file.Path tempDir;

    private String csvFile;
    private String csvGzipFile;
    private String jsonArrayFile;
    private String jsonLinesFile;
    private String parquetFile;

    @BeforeEach
    void setup() throws IOException {
        csvFile = createTestCsvFile();
        csvGzipFile = createTestCsvGzipFile();
        jsonArrayFile = createTestJsonArrayFile();
        jsonLinesFile = createTestJsonLinesFile();
        parquetFile = createTestParquetFile();
    }

    // ===== CSV Tests =====

    @Test
    @Order(1)
    void testCsvSchemaDetection() throws IOException {
        CsvFileConfig config = CsvFileConfig.builder()
            .filePath(csvFile)
            .build();

        try (CsvFileSource source = new CsvFileSource(config)) {
            RecordSchema schema = source.detectSchema();

            assertThat(schema).isNotNull();
            assertThat(schema.fields()).hasSize(5);
            assertThat(schema.getFieldNames()).containsExactlyInAnyOrder(
                "id", "name", "email", "age", "active"
            );

            log.info("CSV schema detection test passed with {} fields", schema.fields().size());
        }
    }

    @Test
    @Order(2)
    void testCsvReadAll() throws IOException {
        CsvFileConfig config = CsvFileConfig.builder()
            .filePath(csvFile)
            .build();

        try (CsvFileSource source = new CsvFileSource(config)) {
            List<DataRecord> records = source.readAll()
                .collect(Collectors.toList());

            assertThat(records).hasSize(1000);

            DataRecord firstRecord = records.get(0);
            assertThat(firstRecord.data()).containsKeys("id", "name", "email", "age", "active");
            assertThat(firstRecord.data().get("id")).isEqualTo(1L);
            assertThat(firstRecord.data().get("name")).isEqualTo("User1");

            log.info("CSV read all test passed with {} records", records.size());
        }
    }

    @Test
    @Order(3)
    void testCsvGzipCompression() throws IOException {
        CsvFileConfig config = CsvFileConfig.builder()
            .filePath(csvGzipFile)
            .build();

        try (CsvFileSource source = new CsvFileSource(config)) {
            List<DataRecord> records = source.readAll()
                .limit(10)
                .collect(Collectors.toList());

            assertThat(records).hasSize(10);
            assertThat(records.get(0).data()).containsKey("name");

            log.info("CSV gzip compression test passed with {} records", records.size());
        }
    }

    @Test
    @Order(4)
    void testCsvMemoryEfficiency() throws IOException {
        CsvFileConfig config = CsvFileConfig.builder()
            .filePath(csvFile)
            .build();

        Runtime runtime = Runtime.getRuntime();
        runtime.gc();
        long memoryBefore = runtime.totalMemory() - runtime.freeMemory();

        try (CsvFileSource source = new CsvFileSource(config)) {
            long count = source.readAll().count();
            assertThat(count).isEqualTo(1000);
        }

        runtime.gc();
        long memoryAfter = runtime.totalMemory() - runtime.freeMemory();
        long memoryUsed = memoryAfter - memoryBefore;

        log.info("CSV memory test: used {} MB for 1000 records", memoryUsed / 1024 / 1024);
        assertThat(memoryUsed).isLessThan(100 * 1024 * 1024); // Less than 100MB
    }

    @Test
    @Order(5)
    void testCsvCustomDelimiter() throws IOException {
        // Create TSV file (tab-separated)
        String tsvFile = tempDir.resolve("test.tsv").toString();
        try (PrintWriter writer = new PrintWriter(tsvFile)) {
            writer.println("id\tname\tvalue");
            writer.println("1\tTest\t100");
            writer.println("2\tDemo\t200");
        }

        CsvFileConfig config = CsvFileConfig.builder()
            .filePath(tsvFile)
            .delimiter('\t')
            .build();

        try (CsvFileSource source = new CsvFileSource(config)) {
            List<DataRecord> records = source.readAll()
                .collect(Collectors.toList());

            assertThat(records).hasSize(2);
            assertThat(records.get(0).data().get("name")).isEqualTo("Test");

            log.info("CSV custom delimiter test passed");
        }
    }

    // ===== JSON Tests =====

    @Test
    @Order(6)
    void testJsonArraySchemaDetection() throws IOException {
        JsonFileConfig config = JsonFileConfig.builder()
            .filePath(jsonArrayFile)
            .build();

        try (JsonFileSource source = new JsonFileSource(config)) {
            RecordSchema schema = source.detectSchema();

            assertThat(schema).isNotNull();
            assertThat(schema.fields()).hasSizeGreaterThanOrEqualTo(4);
            assertThat(schema.getFieldNames()).contains("id", "name", "email", "age");

            log.info("JSON array schema detection test passed");
        }
    }

    @Test
    @Order(7)
    void testJsonArrayReadAll() throws IOException {
        JsonFileConfig config = JsonFileConfig.builder()
            .filePath(jsonArrayFile)
            .build();

        try (JsonFileSource source = new JsonFileSource(config)) {
            List<DataRecord> records = source.readAll()
                .collect(Collectors.toList());

            assertThat(records).hasSize(500);

            DataRecord firstRecord = records.get(0);
            assertThat(firstRecord.data()).containsKeys("id", "name", "email");

            log.info("JSON array read all test passed with {} records", records.size());
        }
    }

    @Test
    @Order(8)
    void testJsonLinesReadAll() throws IOException {
        JsonFileConfig config = JsonFileConfig.builder()
            .filePath(jsonLinesFile)
            .isJsonLines(true)
            .build();

        try (JsonFileSource source = new JsonFileSource(config)) {
            List<DataRecord> records = source.readAll()
                .collect(Collectors.toList());

            assertThat(records).hasSize(500);

            log.info("JSON lines read all test passed with {} records", records.size());
        }
    }

    @Test
    @Order(9)
    void testJsonComplexTypes() throws IOException {
        // Create JSON with complex types
        String complexJsonFile = tempDir.resolve("complex.json").toString();
        try (PrintWriter writer = new PrintWriter(complexJsonFile)) {
            writer.println("[");
            writer.println("{\"id\": 1, \"tags\": [\"a\", \"b\"], \"metadata\": {\"key\": \"value\"}},");
            writer.println("{\"id\": 2, \"tags\": [\"c\", \"d\"], \"metadata\": {\"key2\": \"value2\"}}");
            writer.println("]");
        }

        JsonFileConfig config = JsonFileConfig.builder()
            .filePath(complexJsonFile)
            .build();

        try (JsonFileSource source = new JsonFileSource(config)) {
            List<DataRecord> records = source.readAll()
                .collect(Collectors.toList());

            assertThat(records).hasSize(2);
            assertThat(records.get(0).data().get("tags")).isInstanceOf(List.class);
            assertThat(records.get(0).data().get("metadata")).isInstanceOf(Map.class);

            log.info("JSON complex types test passed");
        }
    }

    // ===== Parquet Tests =====

    @Test
    @Order(10)
    void testParquetSchemaDetection() throws IOException {
        ParquetFileConfig config = ParquetFileConfig.builder()
            .filePath(parquetFile)
            .build();

        try (ParquetFileSource source = new ParquetFileSource(config)) {
            RecordSchema schema = source.detectSchema();

            assertThat(schema).isNotNull();
            assertThat(schema.fields()).hasSizeGreaterThanOrEqualTo(4);
            assertThat(schema.getFieldNames()).contains("id", "name", "age");

            log.info("Parquet schema detection test passed");
        }
    }

    @Test
    @Order(11)
    void testParquetReadAll() throws IOException {
        ParquetFileConfig config = ParquetFileConfig.builder()
            .filePath(parquetFile)
            .build();

        try (ParquetFileSource source = new ParquetFileSource(config)) {
            List<DataRecord> records = source.readAll()
                .collect(Collectors.toList());

            assertThat(records).hasSize(1000);

            DataRecord firstRecord = records.get(0);
            assertThat(firstRecord.data()).containsKeys("id", "name", "age");

            log.info("Parquet read all test passed with {} records", records.size());
        }
    }

    @Test
    @Order(12)
    void testParquetMemoryEfficiency() throws IOException {
        ParquetFileConfig config = ParquetFileConfig.builder()
            .filePath(parquetFile)
            .build();

        Runtime runtime = Runtime.getRuntime();
        runtime.gc();
        long memoryBefore = runtime.totalMemory() - runtime.freeMemory();

        try (ParquetFileSource source = new ParquetFileSource(config)) {
            long count = source.readAll().count();
            assertThat(count).isEqualTo(1000);
        }

        runtime.gc();
        long memoryAfter = runtime.totalMemory() - runtime.freeMemory();
        long memoryUsed = memoryAfter - memoryBefore;

        log.info("Parquet memory test: used {} MB for 1000 records", memoryUsed / 1024 / 1024);
        assertThat(memoryUsed).isLessThan(100 * 1024 * 1024); // Less than 100MB
    }

    // ===== Helper Methods =====

    private String createTestCsvFile() throws IOException {
        String filePath = tempDir.resolve("test.csv").toString();
        try (PrintWriter writer = new PrintWriter(filePath)) {
            writer.println("id,name,email,age,active");
            for (int i = 1; i <= 1000; i++) {
                writer.printf("%d,User%d,user%d@example.com,%d,%s%n",
                    i, i, i, 20 + (i % 50), i % 2 == 0);
            }
        }
        return filePath;
    }

    private String createTestCsvGzipFile() throws IOException {
        String filePath = tempDir.resolve("test.csv.gz").toString();
        try (GZIPOutputStream gzip = new GZIPOutputStream(new FileOutputStream(filePath));
             PrintWriter writer = new PrintWriter(gzip)) {
            writer.println("id,name,email,age,active");
            for (int i = 1; i <= 100; i++) {
                writer.printf("%d,User%d,user%d@example.com,%d,%s%n",
                    i, i, i, 20 + (i % 50), i % 2 == 0);
            }
        }
        return filePath;
    }

    private String createTestJsonArrayFile() throws IOException {
        String filePath = tempDir.resolve("test.json").toString();
        ObjectMapper mapper = new ObjectMapper();
        List<Map<String, Object>> records = new ArrayList<>();

        for (int i = 1; i <= 500; i++) {
            Map<String, Object> record = new HashMap<>();
            record.put("id", i);
            record.put("name", "User" + i);
            record.put("email", "user" + i + "@example.com");
            record.put("age", 20 + (i % 50));
            records.add(record);
        }

        mapper.writeValue(new File(filePath), records);
        return filePath;
    }

    private String createTestJsonLinesFile() throws IOException {
        String filePath = tempDir.resolve("test.jsonl").toString();
        ObjectMapper mapper = new ObjectMapper();

        try (PrintWriter writer = new PrintWriter(filePath)) {
            for (int i = 1; i <= 500; i++) {
                Map<String, Object> record = new HashMap<>();
                record.put("id", i);
                record.put("name", "User" + i);
                record.put("email", "user" + i + "@example.com");
                record.put("age", 20 + (i % 50));
                writer.println(mapper.writeValueAsString(record));
            }
        }

        return filePath;
    }

    private String createTestParquetFile() throws IOException {
        String filePath = tempDir.resolve("test.parquet").toString();

        String schemaString = """
            {
              "type": "record",
              "name": "User",
              "fields": [
                {"name": "id", "type": "long"},
                {"name": "name", "type": "string"},
                {"name": "email", "type": "string"},
                {"name": "age", "type": "int"}
              ]
            }
            """;

        Schema schema = new Schema.Parser().parse(schemaString);
        Path path = new Path(filePath);

        try (ParquetWriter<GenericRecord> writer = AvroParquetWriter
            .<GenericRecord>builder(path)
            .withSchema(schema)
            .withConf(new Configuration())
            .withCompressionCodec(CompressionCodecName.SNAPPY)
            .build()) {

            for (int i = 1; i <= 1000; i++) {
                GenericRecord record = new GenericData.Record(schema);
                record.put("id", (long) i);
                record.put("name", "User" + i);
                record.put("email", "user" + i + "@example.com");
                record.put("age", 20 + (i % 50));
                writer.write(record);
            }
        }

        return filePath;
    }
}

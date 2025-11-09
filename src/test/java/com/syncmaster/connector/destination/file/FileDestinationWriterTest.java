package com.syncmaster.connector.destination.file;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.syncmaster.model.DataRecord;
import com.syncmaster.model.OperationType;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.*;

/**
 * Tests for File Destination Writers
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class FileDestinationWriterTest {
    private static final Logger log = LoggerFactory.getLogger(FileDestinationWriterTest.class);

    @TempDir
    Path tempDir;

    @Test
    @Order(1)
    void testCsvWriter() throws IOException {
        String filePath = tempDir.resolve("output.csv").toString();

        CsvFileWriterConfig config = CsvFileWriterConfig.builder()
            .filePath(filePath)
            .build();

        List<DataRecord> records = createTestRecords(100);

        try (CsvFileWriter writer = new CsvFileWriter(config)) {
            writer.write(records);
        }

        // Verify file exists and has content
        assertThat(Files.exists(Path.of(filePath))).isTrue();

        // Count lines (header + records)
        long lineCount = Files.lines(Path.of(filePath)).count();
        assertThat(lineCount).isEqualTo(101); // Header + 100 records

        log.info("CSV writer test passed");
    }

    @Test
    @Order(2)
    void testCsvWriterWithRotation() throws IOException {
        String filePath = tempDir.resolve("rotated.csv").toString();

        CsvFileWriterConfig config = CsvFileWriterConfig.builder()
            .filePath(filePath)
            .maxRecordsPerFile(50)
            .build();

        List<DataRecord> records = createTestRecords(150);

        try (CsvFileWriter writer = new CsvFileWriter(config)) {
            writer.write(records);
        }

        // Should create 3 files
        assertThat(Files.exists(Path.of(filePath))).isTrue();
        assertThat(Files.exists(Path.of(tempDir.resolve("rotated_1.csv").toString()))).isTrue();
        assertThat(Files.exists(Path.of(tempDir.resolve("rotated_2.csv").toString()))).isTrue();

        log.info("CSV writer rotation test passed");
    }

    @Test
    @Order(3)
    void testJsonArrayWriter() throws IOException {
        String filePath = tempDir.resolve("output.json").toString();

        JsonFileWriterConfig config = JsonFileWriterConfig.builder()
            .filePath(filePath)
            .isJsonLines(false)
            .build();

        List<DataRecord> records = createTestRecords(10);

        try (JsonFileWriter writer = new JsonFileWriter(config)) {
            writer.write(records);
        }

        assertThat(Files.exists(Path.of(filePath))).isTrue();

        // Parse and verify JSON
        ObjectMapper mapper = new ObjectMapper();
        List<?> data = mapper.readValue(Path.of(filePath).toFile(), List.class);
        assertThat(data).hasSize(10);

        log.info("JSON array writer test passed");
    }

    @Test
    @Order(4)
    void testJsonLinesWriter() throws IOException {
        String filePath = tempDir.resolve("output.jsonl").toString();

        JsonFileWriterConfig config = JsonFileWriterConfig.builder()
            .filePath(filePath)
            .isJsonLines(true)
            .build();

        List<DataRecord> records = createTestRecords(10);

        try (JsonFileWriter writer = new JsonFileWriter(config)) {
            writer.write(records);
        }

        assertThat(Files.exists(Path.of(filePath))).isTrue();

        // Count lines
        long lineCount = Files.lines(Path.of(filePath)).count();
        assertThat(lineCount).isEqualTo(10);

        log.info("JSON lines writer test passed");
    }

    @Test
    @Order(5)
    void testParquetWriter() throws IOException {
        String filePath = tempDir.resolve("output.parquet").toString();

        ParquetFileWriterConfig config = ParquetFileWriterConfig.builder()
            .filePath(filePath)
            .build();

        List<DataRecord> records = createTestRecords(100);

        try (ParquetFileWriter writer = new ParquetFileWriter(config)) {
            writer.write(records);
        }

        assertThat(Files.exists(Path.of(filePath))).isTrue();
        assertThat(Files.size(Path.of(filePath))).isGreaterThan(0);

        log.info("Parquet writer test passed");
    }

    @Test
    @Order(6)
    void testCsvWriterGzipCompression() throws IOException {
        String filePath = tempDir.resolve("compressed.csv.gz").toString();

        CsvFileWriterConfig config = CsvFileWriterConfig.builder()
            .filePath(filePath)
            .compression(FileCompression.GZIP)
            .build();

        List<DataRecord> records = createTestRecords(100);

        try (CsvFileWriter writer = new CsvFileWriter(config)) {
            writer.write(records);
        }

        assertThat(Files.exists(Path.of(filePath))).isTrue();

        log.info("CSV writer GZIP compression test passed");
    }

    @Test
    @Order(7)
    void testAtomicWrites() throws IOException {
        String filePath = tempDir.resolve("atomic.csv").toString();

        CsvFileWriterConfig config = CsvFileWriterConfig.builder()
            .filePath(filePath)
            .atomicWrites(true)
            .build();

        List<DataRecord> records = createTestRecords(10);

        try (CsvFileWriter writer = new CsvFileWriter(config)) {
            writer.write(records);
        }

        // File should exist after close
        assertThat(Files.exists(Path.of(filePath))).isTrue();

        // Temp file should not exist
        assertThat(Files.exists(Path.of(filePath + ".tmp"))).isFalse();

        log.info("Atomic writes test passed");
    }

    // Helper method
    private List<DataRecord> createTestRecords(int count) {
        return IntStream.range(1, count + 1)
            .mapToObj(i -> DataRecord.builder()
                .id(String.valueOf(i))
                .source("test")
                .timestamp(Instant.now())
                .operation(OperationType.INSERT)
                .data(Map.of(
                    "id", i,
                    "name", "User" + i,
                    "email", "user" + i + "@example.com",
                    "age", 20 + (i % 50)
                ))
                .build())
            .toList();
    }
}

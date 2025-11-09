package com.syncmaster.connector.source.file;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.syncmaster.model.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipInputStream;

/**
 * JSON File Source Connector with streaming support
 *
 * Features:
 * - Stream-based reading (no full file load)
 * - Supports JSON array and JSON lines formats
 * - Compression support (gzip, zip)
 * - Jackson streaming API for memory efficiency
 */
public class JsonFileSource implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(JsonFileSource.class);

    private final JsonFileConfig config;
    private final ObjectMapper objectMapper;
    private RecordSchema detectedSchema;
    private JsonParser jsonParser;

    public JsonFileSource(JsonFileConfig config) {
        this.config = config;
        this.objectMapper = new ObjectMapper();
        log.info("JSON File Source initialized for file: {}", config.filePath());
    }

    /**
     * Read all records as a stream
     */
    public Stream<DataRecord> readAll() throws IOException {
        InputStream inputStream = openInputStream();
        JsonFactory factory = new JsonFactory();
        jsonParser = factory.createParser(inputStream);

        if (config.isJsonLines()) {
            return readJsonLines();
        } else {
            return readJsonArray();
        }
    }

    /**
     * Read JSON Lines format (one JSON object per line)
     */
    private Stream<DataRecord> readJsonLines() throws IOException {
        BufferedReader reader = new BufferedReader(new InputStreamReader(
            jsonParser.getInputSource(),
            config.charset()
        ));

        return reader.lines()
            .filter(line -> !line.isBlank())
            .map(this::parseJsonLine)
            .filter(Objects::nonNull)
            .onClose(() -> closeQuietly(reader, jsonParser));
    }

    /**
     * Read JSON Array format
     */
    private Stream<DataRecord> readJsonArray() throws IOException {
        // Expect array start
        JsonToken token = jsonParser.nextToken();
        if (token != JsonToken.START_ARRAY) {
            throw new IOException("Expected JSON array, found: " + token);
        }

        Iterator<DataRecord> iterator = new Iterator<>() {
            private DataRecord next;
            private boolean hasChecked = false;

            @Override
            public boolean hasNext() {
                if (!hasChecked) {
                    try {
                        next = readNextRecord();
                        hasChecked = true;
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }
                return next != null;
            }

            @Override
            public DataRecord next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                hasChecked = false;
                return next;
            }

            private DataRecord readNextRecord() throws IOException {
                JsonToken token = jsonParser.nextToken();
                if (token == null || token == JsonToken.END_ARRAY) {
                    closeQuietly(jsonParser);
                    return null;
                }

                if (token == JsonToken.START_OBJECT) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> data = objectMapper.readValue(jsonParser, Map.class);
                    return convertToDataRecord(data);
                }

                return null;
            }
        };

        return StreamSupport.stream(
            Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED),
            false
        ).onClose(() -> closeQuietly(jsonParser));
    }

    /**
     * Detect schema from JSON structure
     */
    public RecordSchema detectSchema() throws IOException {
        if (detectedSchema != null) {
            return detectedSchema;
        }

        List<Map<String, Object>> sampleRecords = new ArrayList<>();

        try (InputStream inputStream = openInputStream();
             JsonParser parser = new JsonFactory().createParser(inputStream)) {

            if (config.isJsonLines()) {
                BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream));
                String line;
                int count = 0;
                while ((line = reader.readLine()) != null && count < config.sampleSize()) {
                    if (!line.isBlank()) {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> record = objectMapper.readValue(line, Map.class);
                        sampleRecords.add(record);
                        count++;
                    }
                }
            } else {
                JsonToken token = parser.nextToken();
                if (token == JsonToken.START_ARRAY) {
                    int count = 0;
                    while (parser.nextToken() != null && count < config.sampleSize()) {
                        if (parser.currentToken() == JsonToken.START_OBJECT) {
                            @SuppressWarnings("unchecked")
                            Map<String, Object> record = objectMapper.readValue(parser, Map.class);
                            sampleRecords.add(record);
                            count++;
                        }
                    }
                }
            }
        }

        if (sampleRecords.isEmpty()) {
            throw new IOException("No records found in JSON file");
        }

        // Collect all field names from sample records
        Set<String> allFieldNames = new LinkedHashSet<>();
        for (Map<String, Object> record : sampleRecords) {
            allFieldNames.addAll(record.keySet());
        }

        // Build field definitions
        List<FieldDefinition> fields = new ArrayList<>();
        for (String fieldName : allFieldNames) {
            DataType inferredType = inferDataType(sampleRecords, fieldName);
            fields.add(FieldDefinition.builder()
                .name(fieldName)
                .type(inferredType)
                .nullable(true)
                .build());
        }

        detectedSchema = RecordSchema.builder()
            .name(getFileNameWithoutExtension())
            .version(1L)
            .fields(fields)
            .metadata(Map.of(
                "source", "json",
                "filePath", config.filePath(),
                "format", config.isJsonLines() ? "jsonlines" : "array",
                "detectedAt", Instant.now().toString()
            ))
            .build();

        log.info("Detected schema with {} fields from JSON file", fields.size());
        return detectedSchema;
    }

    private DataType inferDataType(List<Map<String, Object>> sampleRecords, String fieldName) {
        Map<Class<?>, Integer> typeCounts = new HashMap<>();

        for (Map<String, Object> record : sampleRecords) {
            Object value = record.get(fieldName);
            if (value != null) {
                Class<?> clazz = value.getClass();
                typeCounts.merge(clazz, 1, Integer::sum);
            }
        }

        if (typeCounts.isEmpty()) {
            return DataType.STRING;
        }

        // Find most common type
        Class<?> dominantType = typeCounts.entrySet().stream()
            .max(Map.Entry.comparingByValue())
            .map(Map.Entry::getKey)
            .orElse(String.class);

        return mapJavaTypeToDataType(dominantType);
    }

    private DataType mapJavaTypeToDataType(Class<?> clazz) {
        if (clazz == Integer.class || clazz == Long.class) {
            return DataType.LONG;
        } else if (clazz == Float.class || clazz == Double.class) {
            return DataType.DOUBLE;
        } else if (clazz == Boolean.class) {
            return DataType.BOOLEAN;
        } else if (clazz == String.class) {
            return DataType.STRING;
        } else if (List.class.isAssignableFrom(clazz)) {
            return DataType.ARRAY;
        } else if (Map.class.isAssignableFrom(clazz)) {
            return DataType.MAP;
        }
        return DataType.STRING;
    }

    private DataRecord parseJsonLine(String line) {
        try {
            @SuppressWarnings("unchecked")
            Map<String, Object> data = objectMapper.readValue(line, Map.class);
            return convertToDataRecord(data);
        } catch (IOException e) {
            log.warn("Failed to parse JSON line: {}", line, e);
            return null;
        }
    }

    private DataRecord convertToDataRecord(Map<String, Object> data) {
        return DataRecord.builder()
            .id(UUID.randomUUID().toString())
            .source(config.filePath())
            .timestamp(Instant.now())
            .operation(OperationType.READ)
            .data(data)
            .schema(detectedSchema)
            .metadata(Map.of(
                "connector", "json",
                "format", config.isJsonLines() ? "jsonlines" : "array"
            ))
            .build();
    }

    private InputStream openInputStream() throws IOException {
        Path path = Path.of(config.filePath());

        if (!Files.exists(path)) {
            throw new FileNotFoundException("File not found: " + config.filePath());
        }

        InputStream fileInputStream = new BufferedInputStream(Files.newInputStream(path));

        // Handle compression
        String fileName = path.getFileName().toString().toLowerCase();
        if (fileName.endsWith(".gz") || fileName.endsWith(".gzip")) {
            return new GZIPInputStream(fileInputStream);
        } else if (fileName.endsWith(".zip")) {
            ZipInputStream zipInputStream = new ZipInputStream(fileInputStream);
            zipInputStream.getNextEntry();
            return zipInputStream;
        }

        return fileInputStream;
    }

    private String getFileNameWithoutExtension() {
        String fileName = Path.of(config.filePath()).getFileName().toString();
        // Remove compression extensions
        fileName = fileName.replaceAll("\\.(gz|gzip|zip)$", "");
        int dotIndex = fileName.lastIndexOf('.');
        return dotIndex > 0 ? fileName.substring(0, dotIndex) : fileName;
    }

    private void closeQuietly(AutoCloseable... closeables) {
        for (AutoCloseable closeable : closeables) {
            if (closeable != null) {
                try {
                    closeable.close();
                } catch (Exception e) {
                    log.warn("Error closing resource", e);
                }
            }
        }
    }

    public RecordSchema getDetectedSchema() {
        return detectedSchema;
    }

    @Override
    public void close() {
        closeQuietly(jsonParser);
        log.info("JSON File Source closed");
    }
}

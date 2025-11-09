package com.syncmaster.connector.source.file;

import com.syncmaster.model.*;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.time.Instant;
import java.util.*;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Parquet File Source Connector with streaming support
 *
 * Features:
 * - Stream-based reading using Apache Parquet
 * - Memory efficient columnar reading
 * - Auto schema detection from Parquet metadata
 * - Supports all Parquet data types
 */
public class ParquetFileSource implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(ParquetFileSource.class);

    private final ParquetFileConfig config;
    private final Configuration hadoopConfig;
    private RecordSchema detectedSchema;
    private ParquetReader<GenericRecord> reader;

    public ParquetFileSource(ParquetFileConfig config) {
        this.config = config;
        this.hadoopConfig = new Configuration();

        // Disable Hadoop's native library warnings
        hadoopConfig.set("io.native.lib.available", "false");

        log.info("Parquet File Source initialized for file: {}", config.filePath());
    }

    /**
     * Read all records as a stream
     */
    public Stream<DataRecord> readAll() throws IOException {
        if (detectedSchema == null) {
            detectSchema();
        }

        Path path = new Path(config.filePath());
        HadoopInputFile inputFile = HadoopInputFile.fromPath(path, hadoopConfig);

        reader = AvroParquetReader.<GenericRecord>builder(inputFile)
            .withConf(hadoopConfig)
            .build();

        Iterator<DataRecord> iterator = new Iterator<>() {
            private GenericRecord next;
            private boolean hasChecked = false;

            @Override
            public boolean hasNext() {
                if (!hasChecked) {
                    try {
                        next = reader.read();
                        hasChecked = true;
                        if (next == null) {
                            closeQuietly(reader);
                        }
                    } catch (IOException e) {
                        closeQuietly(reader);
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
                return convertToDataRecord(next);
            }
        };

        return StreamSupport.stream(
            Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED),
            false
        ).onClose(() -> closeQuietly(reader));
    }

    /**
     * Detect schema from Parquet file metadata
     */
    public RecordSchema detectSchema() throws IOException {
        if (detectedSchema != null) {
            return detectedSchema;
        }

        Path path = new Path(config.filePath());
        HadoopInputFile inputFile = HadoopInputFile.fromPath(path, hadoopConfig);

        try (ParquetReader<GenericRecord> tempReader = AvroParquetReader.<GenericRecord>builder(inputFile)
            .withConf(hadoopConfig)
            .build()) {

            // Read one record to get schema
            GenericRecord record = tempReader.read();
            if (record == null) {
                throw new IOException("Parquet file is empty");
            }

            org.apache.avro.Schema avroSchema = record.getSchema();
            List<FieldDefinition> fields = new ArrayList<>();

            for (org.apache.avro.Schema.Field field : avroSchema.getFields()) {
                DataType dataType = mapAvroTypeToDataType(field.schema());

                fields.add(FieldDefinition.builder()
                    .name(field.name())
                    .type(dataType)
                    .nullable(isNullable(field.schema()))
                    .description(field.doc())
                    .build());
            }

            detectedSchema = RecordSchema.builder()
                .name(getFileNameWithoutExtension())
                .version(1L)
                .fields(fields)
                .metadata(Map.of(
                    "source", "parquet",
                    "filePath", config.filePath(),
                    "detectedAt", Instant.now().toString()
                ))
                .build();

            log.info("Detected schema with {} fields from Parquet file", fields.size());
            return detectedSchema;
        }
    }

    private DataRecord convertToDataRecord(GenericRecord avroRecord) {
        Map<String, Object> data = new HashMap<>();

        org.apache.avro.Schema schema = avroRecord.getSchema();
        for (org.apache.avro.Schema.Field field : schema.getFields()) {
            Object value = avroRecord.get(field.name());
            data.put(field.name(), convertAvroValue(value));
        }

        return DataRecord.builder()
            .id(UUID.randomUUID().toString())
            .source(config.filePath())
            .timestamp(Instant.now())
            .operation(OperationType.READ)
            .data(data)
            .schema(detectedSchema)
            .metadata(Map.of(
                "connector", "parquet"
            ))
            .build();
    }

    private Object convertAvroValue(Object value) {
        if (value == null) {
            return null;
        }

        // Convert Avro UTF8 strings to Java strings
        if (value instanceof org.apache.avro.util.Utf8) {
            return value.toString();
        }

        // Convert Avro arrays to Java lists
        if (value instanceof org.apache.avro.generic.GenericArray) {
            org.apache.avro.generic.GenericArray<?> array = (org.apache.avro.generic.GenericArray<?>) value;
            List<Object> list = new ArrayList<>();
            for (Object item : array) {
                list.add(convertAvroValue(item));
            }
            return list;
        }

        // Convert Avro records to maps
        if (value instanceof GenericRecord) {
            GenericRecord record = (GenericRecord) value;
            Map<String, Object> map = new HashMap<>();
            for (org.apache.avro.Schema.Field field : record.getSchema().getFields()) {
                map.put(field.name(), convertAvroValue(record.get(field.name())));
            }
            return map;
        }

        // Convert Avro maps
        if (value instanceof Map) {
            Map<?, ?> avroMap = (Map<?, ?>) value;
            Map<String, Object> map = new HashMap<>();
            for (Map.Entry<?, ?> entry : avroMap.entrySet()) {
                map.put(entry.getKey().toString(), convertAvroValue(entry.getValue()));
            }
            return map;
        }

        return value;
    }

    private DataType mapAvroTypeToDataType(org.apache.avro.Schema schema) {
        org.apache.avro.Schema.Type type = schema.getType();

        // Handle union types (typically used for nullable fields)
        if (type == org.apache.avro.Schema.Type.UNION) {
            for (org.apache.avro.Schema unionType : schema.getTypes()) {
                if (unionType.getType() != org.apache.avro.Schema.Type.NULL) {
                    return mapAvroTypeToDataType(unionType);
                }
            }
        }

        return switch (type) {
            case BOOLEAN -> DataType.BOOLEAN;
            case INT -> DataType.INTEGER;
            case LONG -> DataType.LONG;
            case FLOAT -> DataType.FLOAT;
            case DOUBLE -> DataType.DOUBLE;
            case STRING -> DataType.STRING;
            case BYTES -> DataType.BINARY;
            case ARRAY -> DataType.ARRAY;
            case MAP -> DataType.MAP;
            case RECORD -> DataType.STRUCT;
            case ENUM -> DataType.ENUM;
            case FIXED -> DataType.BINARY;
            case NULL -> DataType.NULL;
            default -> DataType.STRING;
        };
    }

    private boolean isNullable(org.apache.avro.Schema schema) {
        if (schema.getType() == org.apache.avro.Schema.Type.UNION) {
            return schema.getTypes().stream()
                .anyMatch(s -> s.getType() == org.apache.avro.Schema.Type.NULL);
        }
        return false;
    }

    private String getFileNameWithoutExtension() {
        File file = new File(config.filePath());
        String fileName = file.getName();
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
        closeQuietly(reader);
        log.info("Parquet File Source closed");
    }
}

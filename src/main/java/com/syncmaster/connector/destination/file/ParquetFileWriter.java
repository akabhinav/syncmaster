package com.syncmaster.connector.destination.file;

import com.syncmaster.model.DataRecord;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;

/**
 * Parquet File Destination Writer
 */
public class ParquetFileWriter implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(ParquetFileWriter.class);

    private final ParquetFileWriterConfig config;
    private ParquetWriter<GenericRecord> writer;
    private Schema avroSchema;
    private int recordCount = 0;

    public ParquetFileWriter(ParquetFileWriterConfig config) throws IOException {
        this.config = config;
        log.info("Parquet File Writer initialized for path: {}", config.filePath());
    }

    public synchronized void write(DataRecord record) throws IOException {
        write(List.of(record));
    }

    public synchronized void write(List<DataRecord> records) throws IOException {
        for (DataRecord record : records) {
            if (avroSchema == null) {
                avroSchema = inferAvroSchema(record);
                openWriter();
            }

            GenericRecord genericRecord = convertToGenericRecord(record);
            writer.write(genericRecord);
            recordCount++;
        }
    }

    private void openWriter() throws IOException {
        Configuration conf = new Configuration();
        Path path = new Path(config.filePath());

        CompressionCodecName codec = switch (config.compression()) {
            case SNAPPY -> CompressionCodecName.SNAPPY;
            case GZIP -> CompressionCodecName.GZIP;
            case ZSTD -> CompressionCodecName.ZSTD;
            default -> CompressionCodecName.UNCOMPRESSED;
        };

        writer = AvroParquetWriter.<GenericRecord>builder(path)
            .withSchema(avroSchema)
            .withConf(conf)
            .withCompressionCodec(codec)
            .build();
    }

    private Schema inferAvroSchema(DataRecord record) {
        List<Schema.Field> fields = new ArrayList<>();

        for (Map.Entry<String, Object> entry : record.data().entrySet()) {
            String fieldName = entry.getKey();
            Object value = entry.getValue();

            Schema fieldSchema = inferAvroType(value);
            fields.add(new Schema.Field(fieldName, Schema.createUnion(
                Schema.create(Schema.Type.NULL), fieldSchema
            )));
        }

        return Schema.createRecord("Record", null, null, false, fields);
    }

    private Schema inferAvroType(Object value) {
        if (value == null) {
            return Schema.create(Schema.Type.STRING);
        }

        if (value instanceof String) {
            return Schema.create(Schema.Type.STRING);
        } else if (value instanceof Integer) {
            return Schema.create(Schema.Type.INT);
        } else if (value instanceof Long) {
            return Schema.create(Schema.Type.LONG);
        } else if (value instanceof Float) {
            return Schema.create(Schema.Type.FLOAT);
        } else if (value instanceof Double) {
            return Schema.create(Schema.Type.DOUBLE);
        } else if (value instanceof Boolean) {
            return Schema.create(Schema.Type.BOOLEAN);
        } else if (value instanceof byte[]) {
            return Schema.create(Schema.Type.BYTES);
        }

        return Schema.create(Schema.Type.STRING);
    }

    private GenericRecord convertToGenericRecord(DataRecord record) {
        GenericRecord genericRecord = new GenericData.Record(avroSchema);

        for (Schema.Field field : avroSchema.getFields()) {
            String fieldName = field.name();
            Object value = record.data().get(fieldName);
            genericRecord.put(fieldName, value);
        }

        return genericRecord;
    }

    @Override
    public void close() throws IOException {
        if (writer != null) {
            writer.close();
        }
        log.info("Parquet File Writer closed, wrote {} records", recordCount);
    }
}
